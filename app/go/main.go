// yarilo-policyd is a Postfix policy service that limits the mail a mailbox
// sends and receives in one window of limit_window.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/yarilomail/policyd/internal/admin"
	"github.com/yarilomail/policyd/internal/config"
	"github.com/yarilomail/policyd/internal/counter"
	"github.com/yarilomail/policyd/internal/limits"
	"github.com/yarilomail/policyd/internal/server"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "yarilo-policyd:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("yarilo-policyd", flag.ContinueOnError)
	fs.SetOutput(out)
	path := fs.String("config", envOr("POLICYD_CONFIG", "/etc/policyd/policyd.yaml"), "configuration file")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *showVersion {
		_, err := fmt.Fprintf(out, "yarilo-policyd %s\n", version)
		return err
	}

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: cfg.SlogLevel()}))
	counter.SetLibraryLog(log)

	rdb, err := counter.NewClient(counter.ClientOptions{
		Addr: cfg.RedisAddr, Password: cfg.RedisPassword,
		SentinelAddrs: cfg.SentinelAddrs, SentinelMaster: cfg.SentinelMaster,
		SentinelUser: cfg.SentinelUser, SentinelPassword: cfg.SentinelPassword,
		OpTimeout: cfg.RedisOpTimeout.D(), PoolSize: cfg.ConnMax,
	})
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()

	// The database is opened, not connected: policyd is Ready without it, and
	// a mailbox gets the global limit while it does not answer.
	var src limits.Source
	var aliasSrc limits.AliasSource
	if cfg.SQLDriver != "" {
		q, err := limits.ParseQuery(cfg.SQLDriver, cfg.LimitsSQLQuery)
		if err != nil {
			return fmt.Errorf("limits_sql_query: %w", err)
		}
		db, err := limits.Open(cfg.SQLDriver, cfg.SQLDSN, cfg.SQLMaxConns)
		if err != nil {
			return err
		}
		defer func() { _ = db.Close() }()
		s := limits.NewSQL(db, q, cfg.SQLTimeout.D())
		src = s
		if cfg.AliasSQLQuery != "" {
			aq, err := limits.ParseQuery(cfg.SQLDriver, cfg.AliasSQLQuery)
			if err != nil {
				return fmt.Errorf("alias_sql_query: %w", err)
			}
			aliasSrc = limits.NewAliasSQL(s, aq)
		}
	}

	m := server.NewMetrics()
	var h *server.Handler
	var aliases *limits.Aliases
	if aliasSrc != nil {
		aliases = limits.NewAliases(aliasSrc, cfg.AliasMaxHops, cfg.SQLCacheTTL.D(), func(err error) { h.SQLError("alias_sql_query", err) })
	}
	h = server.NewHandler(cfg, counter.New(rdb, cfg.KeyPrefix, "send", cfg.LimitWindow.D(), cfg.RedisOpTimeout.D()),
		counter.New(rdb, cfg.KeyPrefix, "receive", cfg.LimitWindow.D(), cfg.RedisOpTimeout.D()),
		limits.NewResolver(src, cfg.SendLimit, cfg.ReceiveLimit, cfg.SQLCacheTTL.D()), aliases, m, log)
	srv := server.New(cfg, h, m, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var ready atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if ready.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	hs := &http.Server{Addr: cfg.MetricsListen, Handler: mux, ReadHeaderTimeout: cfg.MetricsReadHeaderTimeout.D()}
	mln, err := net.Listen("tcp", cfg.MetricsListen)
	if err != nil {
		return fmt.Errorf("metrics_listen: %w", err)
	}
	go func() {
		if err := hs.Serve(mln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("policyd: metrics server stopped", "err", err)
		}
	}()

	// The admin port: TLS with a client certificate and a bearer token, or
	// off with an empty admin_listen. No message shows the token or a path.
	var as *http.Server
	if cfg.AdminListen != "" {
		tc, err := admin.TLSConfig(cfg.AdminTLSCert, cfg.AdminTLSKey, cfg.AdminTLSCA, cfg.AdminTLSRoles, log, cfg.ErrorLogInterval.D())
		if err != nil {
			return err
		}
		as = &http.Server{Addr: cfg.AdminListen, Handler: admin.Handler(h, cfg.AdminToken, time.Now().UTC(), cfg.RequestMaxBytes),
			TLSConfig: tc, ReadHeaderTimeout: cfg.AdminReadHeaderTimeout.D(),
			ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelDebug)}
		aln, err := net.Listen("tcp", cfg.AdminListen)
		if err != nil {
			return fmt.Errorf("admin_listen: %w", err)
		}
		go func() {
			if err := as.ServeTLS(aln, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("policyd: admin server stopped", "err", err)
			}
		}()
	}

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	log.Info("policyd: started", "version", version, "listen", cfg.Listen, "metrics_listen", cfg.MetricsListen, "admin_listen", cfg.AdminListen,
		"send_limit", cfg.SendLimit, "receive_limit", cfg.ReceiveLimit, "aliases", cfg.AliasSQLQuery != "", "sql_driver", cfg.SQLDriver, "on_redis_error", cfg.OnRedisError, "redis_retry_after", cfg.RedisRetryAfter.D().String(), "log_level", cfg.LogLevel, "sentinel", len(cfg.SentinelAddrs) > 0)
	// Ready once the policy port is bound. Redis is not needed for that: a
	// request without Redis gets the on_redis_error action.
	ready.Store(true)

	err = srv.Serve(ctx, ln)
	ready.Store(false)
	sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownDrain.D())
	defer cancel()
	_ = hs.Shutdown(sctx)
	if as != nil {
		_ = as.Shutdown(sctx)
	}
	log.Info("policyd: stopped")
	return err
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
