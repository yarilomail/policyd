package server

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yarilomail/policyd/internal/config"
	"github.com/yarilomail/policyd/internal/counter"
	"github.com/yarilomail/policyd/internal/policy"
)

// Counter is the part of counter.Counter the handler uses.
type Counter interface {
	Check(ctx context.Context, mailbox string, limit int64) (counter.Result, error)
	Add(ctx context.Context, mailbox string, delta, limit int64) (counter.Result, error)
}

// Results, the "result" label of yarilo_policyd_requests_total.
const (
	resultAllowed         = "allowed"
	resultRefused         = "refused"
	resultUnauthenticated = "unauthenticated"
	resultError           = "error"
	resultMisconfigured   = "misconfigured"
)

const dunno = "DUNNO"

// maxAddressBytes is the longest address RFC 5321 allows: 64 for the local
// part, 1 for "@" and 255 for the domain. A protocol fact, not a setting.
const maxAddressBytes = 64 + 1 + 255

// Handler answers one request.
type Handler struct {
	cfg     config.Config
	send    Counter
	metrics *Metrics
	errLog  *rateLog
	log     *slog.Logger
}

// NewHandler makes a Handler.
func NewHandler(cfg config.Config, send Counter, m *Metrics, log *slog.Logger) *Handler {
	return &Handler{cfg: cfg, send: send, metrics: m, errLog: newRateLog(cfg.ErrorLogInterval.D()), log: log}
}

// connState is what one connection remembers between its requests.
type connState struct {
	misconfigLogged bool
}

// failureAction is the answer when policyd cannot decide: on_redis_error.
func (h *Handler) failureAction() string {
	if h.cfg.OnRedisError == "defer" {
		return h.cfg.DeferAction
	}
	return dunno
}

// Handle answers req and returns the action.
func (h *Handler) Handle(ctx context.Context, req policy.Request, cs *connState) string {
	start := time.Now()
	direction := req["policy_context"]
	state := req["protocol_state"]
	action, result := h.handle(ctx, req, direction, state, cs)
	label := direction
	if label != "send" {
		label = "unknown"
	}
	h.metrics.Requests.WithLabelValues(label, stateLabel(state), result).Inc()
	h.metrics.Duration.WithLabelValues(label).Observe(time.Since(start).Seconds())
	return action
}

func (h *Handler) handle(ctx context.Context, req policy.Request, direction, state string, cs *connState) (string, string) {
	if req["request"] != "smtpd_access_policy" || direction != "send" || (state != "RCPT" && state != "END-OF-MESSAGE") {
		if !cs.misconfigLogged {
			cs.misconfigLogged = true
			h.log.Error("policyd: request from a hook policyd does not serve; check policy_context and the restriction list",
				"request", req["request"], "policy_context", direction, "protocol_state", state, "instance", req["instance"])
		}
		return h.failureAction(), resultMisconfigured
	}
	raw := req["sasl_username"]
	if raw == "" {
		return dunno, resultUnauthenticated
	}
	mailbox, ok := normalizeLogin(raw)
	if !ok {
		h.log.Debug("policyd: sasl_username is too long or has a control byte", "sasl_username", raw, "instance", req["instance"])
		return dunno, resultError
	}
	limit := h.cfg.SendLimit
	if limit == 0 {
		return dunno, resultAllowed
	}

	var res counter.Result
	var err error
	if state == "RCPT" {
		res, err = h.send.Check(ctx, mailbox, limit)
	} else {
		n, perr := strconv.ParseInt(req["recipient_count"], 10, 64)
		if perr != nil || n <= 0 {
			h.log.Debug("policyd: no recipient_count at the end of the message", "mailbox", mailbox, "recipient_count", req["recipient_count"], "instance", req["instance"])
			return dunno, resultError
		}
		res, err = h.send.Add(ctx, mailbox, n, limit)
	}
	if err != nil {
		h.metrics.BackendErrors.WithLabelValues("redis").Inc()
		if h.errLog.allow("redis") {
			h.log.Error("policyd: redis failed; on_redis_error applies", "err", err, "mailbox", mailbox,
				"on_redis_error", h.cfg.OnRedisError, "instance", req["instance"])
		} else {
			h.log.Debug("policyd: redis failed", "err", err, "mailbox", mailbox, "instance", req["instance"])
		}
		return h.failureAction(), resultError
	}
	if res.Allowed {
		return dunno, resultAllowed
	}
	h.metrics.Refusals.WithLabelValues("send", "global").Inc()
	level := slog.LevelDebug
	if res.FirstRefusal {
		level = slog.LevelInfo
	}
	h.log.Log(ctx, level, "policyd: sending limit reached", "direction", "send", "mailbox", mailbox,
		"limit", limit, "level", "global", "used", res.Used, "free_at", res.HourEnd.UTC().Format(time.RFC3339),
		"protocol_state", state, "instance", req["instance"])
	return h.cfg.SendRefusedAction, resultRefused
}

// stateLabel keeps the state label to the states Postfix has.
func stateLabel(s string) string {
	switch s {
	case "CONNECT", "EHLO", "HELO", "MAIL", "RCPT", "DATA", "END-OF-MESSAGE", "VRFY", "ETRN":
		return s
	}
	return "unknown"
}

// normalizeLogin makes the counter key of a SASL login: lower case, without
// angle brackets, at most maxAddressBytes and with no control byte or space.
// The login is the identity of the sender, so a login without "@" is counted
// too.
func normalizeLogin(s string) (string, bool) {
	s = strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(s), "<"), ">")
	if s == "" || len(s) > maxAddressBytes {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] == 0x7f {
			return "", false
		}
	}
	return strings.ToLower(s), true
}

// rateLog lets one line of a kind through in each interval.
type rateLog struct {
	interval time.Duration
	now      func() time.Time
	mu       sync.Mutex
	last     map[string]time.Time
}

func newRateLog(interval time.Duration) *rateLog {
	return &rateLog{interval: interval, now: time.Now, last: map[string]time.Time{}}
}

func (r *rateLog) allow(kind string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.now()
	if last, ok := r.last[kind]; ok && t.Sub(last) < r.interval {
		return false
	}
	r.last[kind] = t
	return true
}
