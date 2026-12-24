// Package server serves the policy port: it reads requests, asks the
// handler, and writes the action back.
package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/yarilomail/policyd/internal/config"
	"github.com/yarilomail/policyd/internal/policy"
)

// Server is the policy listener.
type Server struct {
	cfg     config.Config
	handler *Handler
	metrics *Metrics
	log     *slog.Logger
	warnLog *rateLog

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
}

// New makes a Server.
func New(cfg config.Config, h *Handler, m *Metrics, log *slog.Logger) *Server {
	return &Server{cfg: cfg, handler: h, metrics: m, log: log,
		warnLog: newRateLog(cfg.ErrorLogInterval.D()), conns: map[net.Conn]struct{}{}}
}

// Serve accepts on ln until ctx ends. Then it stops accepting, gives open
// connections shutdown_drain to finish their request, and closes the rest.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	slots := make(chan struct{}, s.cfg.ConnMax)
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
		case <-stop:
		}
		_ = ln.Close()
	}()
	defer close(stop)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				s.drain()
				return nil
			}
			return err
		}
		select {
		case slots <- struct{}{}:
		default:
			s.metrics.ConnRefused.Inc()
			if s.warnLog.allow("conn_max") {
				s.log.Warn("policyd: conn_max connections are open; a new one is closed", "conn_max", s.cfg.ConnMax, "remote", conn.RemoteAddr().String())
			}
			_ = conn.Close()
			continue
		}
		s.track(conn, true)
		s.wg.Add(1)
		go func() {
			defer func() { <-slots; s.track(conn, false); s.wg.Done() }()
			s.serveConn(ctx, conn)
		}()
	}
}

func (s *Server) track(c net.Conn, open bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if open {
		s.conns[c] = struct{}{}
		s.metrics.ConnOpen.Inc()
		return
	}
	delete(s.conns, c)
	s.metrics.ConnOpen.Dec()
}

// drain waits shutdown_drain for open connections, then closes them.
func (s *Server) drain() {
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return
	case <-time.After(s.cfg.ShutdownDrain.D()):
	}
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	<-done
}

func (s *Server) serveConn(ctx context.Context, conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	lim := policy.Limits{MaxBytes: s.cfg.RequestMaxBytes, MaxAttributes: s.cfg.RequestMaxAttributes}
	var cs connState
	for {
		if ctx.Err() != nil {
			return
		}
		if err := conn.SetDeadline(time.Now().Add(s.cfg.ConnIdleTimeout.D())); err != nil {
			return
		}
		req, err := policy.ReadRequest(r, lim)
		if err != nil {
			s.readFailed(conn, err)
			return
		}
		// The shutdown does not cancel a request that is being answered:
		// shutdown_drain gives it time; sql_timeout and redis_op_timeout
		// bound its two backends.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.requestTimeout())
		action := s.handler.Handle(rctx, req, &cs)
		cancel()
		if err := policy.WriteAction(w, action); err != nil {
			s.log.Warn("policyd: cannot write the reply", "err", err, "remote", conn.RemoteAddr().String())
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

// readFailed logs why a connection ends. The client closing between
// requests, an idle timeout and a shutdown are normal; a bad request is a
// warning, and the connection closes without a reply.
func (s *Server) readFailed(conn net.Conn, err error) {
	var ne net.Error
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, net.ErrClosed):
	case errors.As(err, &ne) && ne.Timeout():
		s.log.Debug("policyd: idle connection closed", "remote", conn.RemoteAddr().String())
	case errors.Is(err, policy.ErrTooLarge), errors.Is(err, policy.ErrTooManyAttrs),
		errors.Is(err, policy.ErrMalformedLine), errors.Is(err, policy.ErrTruncated):
		s.log.Warn("policyd: bad request; connection closed without a reply", "err", err, "remote", conn.RemoteAddr().String())
	default:
		s.log.Debug("policyd: connection ended", "err", err, "remote", conn.RemoteAddr().String())
	}
}

// requestTimeout is the longest a request may take: the Redis commands, the
// limits query and, with aliases, one alias query for each hop, the @domain
// row and the last mailbox.
func (s *Server) requestTimeout() time.Duration {
	t := s.cfg.RedisOpTimeout.D()
	if s.cfg.SQLDriver != "" {
		t += s.cfg.SQLTimeout.D()
		if s.cfg.AliasSQLQuery != "" {
			t += time.Duration(s.cfg.AliasMaxHops+2) * s.cfg.SQLTimeout.D()
		}
	}
	return t
}
