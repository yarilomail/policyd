package server

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yarilomail/policyd/internal/config"
	"github.com/yarilomail/policyd/internal/counter"
	"github.com/yarilomail/policyd/internal/limits"
	"github.com/yarilomail/policyd/internal/policy"
)

// Counter is the part of counter.Counter the handler and the admin port use.
type Counter interface {
	Check(ctx context.Context, mailbox string, limit int64) (counter.Result, error)
	Add(ctx context.Context, mailbox string, delta, limit int64) (counter.Result, error)
	Peek(ctx context.Context, mailbox string) (counter.Usage, error)
	Reset(ctx context.Context, mailbox string) (counter.Usage, bool, error)
}

// Results, the "result" label of yarilo_policyd_requests_total.
const (
	resultAllowed         = "allowed"
	resultRefused         = "refused"
	resultUnauthenticated = "unauthenticated"
	resultError           = "error"
	resultMisconfigured   = "misconfigured"
	// resultExempt: the mailbox is outside the limits (limits_enabled = 0).
	resultExempt = "exempt"
	// resultUnlimited: the limit that applies is 0, no limit; not counted.
	resultUnlimited = "unlimited"
	// resultBlocked: the mailbox may not send (policyd_send_blocked).
	resultBlocked = "blocked"
)

// decision is what one request found, for its log line.
type decision struct {
	mailbox   string // the counter key
	recipient string // the recipient as counted, when there is one
	limited   bool   // limit and level are known
	limit     int64
	level     string
	counted   bool // Redis answered: used and windowEnd are known
	used      int64
	end       time.Time
}

const dunno = "DUNNO"

// maxAddressBytes is the longest address RFC 5321 allows: 64 for the local
// part, 1 for "@" and 255 for the domain. A protocol fact, not a setting.
const maxAddressBytes = 64 + 1 + 255

// Handler answers one request.
type Handler struct {
	cfg     config.Config
	send    Counter
	receive Counter
	limits  *limits.Resolver
	aliases *limits.Aliases // nil: a recipient counts on its own address
	metrics *Metrics
	errLog  *rateLog
	gate    *redisGate
	log     *slog.Logger
}

// NewHandler makes a Handler. lim gives the limits of each mailbox; with no
// database it gives send_limit and receive_limit. aliases resolves a
// recipient to its mailbox; nil counts each recipient on its own address.
func NewHandler(cfg config.Config, send, receive Counter, lim *limits.Resolver, aliases *limits.Aliases, m *Metrics, log *slog.Logger) *Handler {
	return &Handler{cfg: cfg, send: send, receive: receive, limits: lim, aliases: aliases, metrics: m,
		errLog: newRateLog(cfg.ErrorLogInterval.D()), gate: newRedisGate(cfg.RedisRetryAfter.D()), log: log}
}

// SQLError counts a failed query and logs it at most once in
// error_log_interval. query names the key of the query.
func (h *Handler) SQLError(query string, err error) {
	h.metrics.BackendErrors.WithLabelValues("sql").Inc()
	if h.errLog.allow(query) {
		h.log.Error("policyd: "+query+" failed; the global limit applies where no earlier answer is known", "err", err)
	} else {
		h.log.Debug("policyd: "+query+" failed", "err", err)
	}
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
	var rec decision
	action, result := h.handle(ctx, req, direction, state, cs, &rec)
	h.logDecision(ctx, req, direction, state, result, &rec)
	label := direction
	if label != "send" && label != "receive" {
		label = "unknown"
	}
	h.metrics.Requests.WithLabelValues(label, stateLabel(state), result).Inc()
	h.metrics.Duration.WithLabelValues(label).Observe(time.Since(start).Seconds())
	return action
}

// logDecision writes one line for the request: INFO when a limit refused
// it, Debug for every other result.
func (h *Handler) logDecision(ctx context.Context, req policy.Request, direction, state, result string, rec *decision) {
	level := slog.LevelDebug
	if result == resultRefused || result == resultBlocked {
		level = slog.LevelInfo
	}
	if !h.log.Enabled(ctx, level) {
		return
	}
	attrs := []any{"direction", direction, "protocol_state", state, "result", result, "mailbox", rec.mailbox,
		"recipient", rec.recipient, "sasl_username", req["sasl_username"], "client_address", req["client_address"],
		"queue_id", req["queue_id"], "instance", req["instance"]}
	if rec.limited {
		attrs = append(attrs, "limit", rec.limit, "level", rec.level)
	}
	if rec.counted {
		left := rec.limit - rec.used
		if left < 0 {
			left = 0
		}
		end := ""
		if !rec.end.IsZero() {
			end = rec.end.UTC().Format(time.RFC3339)
		}
		attrs = append(attrs, "used", rec.used, "left", left, "window_end", end)
	}
	h.log.Log(ctx, level, "policyd: decision", attrs...)
}

func (h *Handler) handle(ctx context.Context, req policy.Request, direction, state string, cs *connState, rec *decision) (string, string) {
	served := req["request"] == "smtpd_access_policy" &&
		((direction == "send" && (state == "RCPT" || state == "END-OF-MESSAGE")) || (direction == "receive" && state == "RCPT"))
	if !served {
		if !cs.misconfigLogged {
			cs.misconfigLogged = true
			h.log.Error("policyd: request from a hook policyd does not serve; check policy_context and the restriction list",
				"request", req["request"], "policy_context", direction, "protocol_state", state, "instance", req["instance"])
		}
		return h.failureAction(), resultMisconfigured
	}
	if direction == "receive" {
		return h.handleReceive(ctx, req, rec)
	}
	if r, ok := normalizeLogin(req["recipient"]); ok {
		rec.recipient = r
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
	rec.mailbox = mailbox
	// The block comes from the cached row before anything else: no Redis call,
	// and it wins over policyd_enabled = 0.
	d := h.sendLimit(ctx, mailbox, req["instance"])
	if d.Blocked {
		return h.cfg.SendBlockedAction, resultBlocked
	}
	var n int64
	if state == "END-OF-MESSAGE" {
		var perr error
		n, perr = strconv.ParseInt(req["recipient_count"], 10, 64)
		if perr != nil || n <= 0 {
			h.log.Debug("policyd: no recipient_count at the end of the message", "mailbox", mailbox, "recipient_count", req["recipient_count"], "instance", req["instance"])
			return dunno, resultError
		}
	}
	if !d.Enabled {
		return dunno, resultExempt
	}
	limit := d.Limit
	rec.limited, rec.limit, rec.level = true, limit, d.Level
	if limit == 0 {
		return dunno, resultUnlimited
	}

	res, ok := h.withRedis(ctx, mailbox, req["instance"], func(rctx context.Context) (counter.Result, error) {
		if state == "RCPT" {
			return h.send.Check(rctx, mailbox, limit)
		}
		return h.send.Add(rctx, mailbox, n, limit)
	})
	if !ok {
		return h.failureAction(), resultError
	}
	rec.counted, rec.used, rec.end = true, res.Used, res.WindowEnd
	if res.Allowed {
		return dunno, resultAllowed
	}
	h.metrics.Refusals.WithLabelValues("send", d.Level).Inc()
	return h.cfg.SendRefusedAction, resultRefused
}

// withRedis runs one counter call under redis_op_timeout, behind the gate.
// ok is false when Redis gave no answer: the call failed, or the gate kept
// the request away from Redis after a failure. The caller then answers with
// on_redis_error. One ERROR line opens the gate and one INFO line closes it.
// While Redis still fails, a failed call logs ERROR at most once in
// error_log_interval, the line that opened the gate first; the other
// requests log at Debug.
func (h *Handler) withRedis(ctx context.Context, mailbox, instance string, call func(context.Context) (counter.Result, error)) (counter.Result, bool) {
	pass, probe := h.gate.enter()
	if !pass {
		h.metrics.RedisSkipped.Inc()
		h.log.Debug("policyd: redis skipped after a failure", "mailbox", mailbox, "instance", instance)
		return counter.Result{}, false
	}
	rctx, cancel := context.WithTimeout(ctx, h.cfg.RedisOpTimeout.D())
	res, err := call(rctx)
	cancel()
	// A request that its own connection or the shutdown cut says nothing
	// about Redis: it does not open the gate.
	aborted := err != nil && ctx.Err() != nil
	opened, closed := h.gate.done(probe, err, aborted)
	if closed {
		h.log.Info("policyd: redis answers again; requests call it again", "mailbox", mailbox, "instance", instance)
	}
	if err == nil {
		return res, true
	}
	h.metrics.BackendErrors.WithLabelValues("redis").Inc()
	if opened {
		h.errLog.mark("redis")
		h.log.Error("policyd: redis failed; on_redis_error applies without a call to redis for redis_retry_after",
			"err", err, "mailbox", mailbox, "on_redis_error", h.cfg.OnRedisError,
			"redis_retry_after", h.cfg.RedisRetryAfter.D().String(), "instance", instance)
	} else if !aborted && h.errLog.allow("redis") {
		h.log.Error("policyd: redis still fails; on_redis_error applies", "err", err, "mailbox", mailbox,
			"on_redis_error", h.cfg.OnRedisError, "redis_retry_after", h.cfg.RedisRetryAfter.D().String(), "instance", instance)
	} else {
		h.log.Debug("policyd: redis failed", "err", err, "mailbox", mailbox, "aborted", aborted, "instance", instance)
	}
	return counter.Result{}, false
}

// sendLimit is the sending limit of mailbox: from the database when it
// answers, else send_limit.
func (h *Handler) sendLimit(ctx context.Context, mailbox, instance string) limits.Decision {
	return h.counted(h.limits.Send(ctx, mailbox))
}

// counted counts the cache result and a failed query of d.
func (h *Handler) counted(d limits.Decision) limits.Decision {
	if h.cfg.SQLDriver != "" {
		res := "miss"
		if d.Cached {
			res = "hit"
		}
		h.metrics.SQLCache.WithLabelValues(res).Inc()
	}
	if d.Err != nil && !d.Cached {
		h.SQLError("limits_sql_query", d.Err)
	}
	return d
}

// handleReceive counts one recipient at RCPT on the mailbox it goes to.
func (h *Handler) handleReceive(ctx context.Context, req policy.Request, rec *decision) (string, string) {
	rcpt, ok := normalizeLogin(req["recipient"])
	if !ok || strings.IndexByte(rcpt, '@') <= 0 {
		h.log.Debug("policyd: recipient is not an address", "recipient", req["recipient"], "instance", req["instance"])
		return dunno, resultError
	}
	rcpt = stripDelimiter(rcpt, h.cfg.RecipientDelimiter)
	rec.recipient = rcpt

	t := limits.Target{Key: rcpt}
	var aerr error
	if h.aliases != nil {
		t, aerr = h.aliases.Resolve(ctx, rcpt)
	}
	rec.mailbox = t.Key
	var d limits.Decision
	switch {
	case errors.Is(aerr, limits.ErrAliasUnknown):
		// The counter key must come from the alias table; without its
		// answer the recipient is not counted, as when Redis fails. The
		// failed query is counted and logged where it ran.
		h.log.Debug("policyd: alias answer not known; the recipient is not counted", "err", aerr, "recipient", rcpt, "instance", req["instance"])
		return dunno, resultError
	case aerr != nil:
		// A loop or too many hops: an error of the alias table. t.Key is the
		// alias row it starts from.
		if h.errLog.allow("alias") {
			h.log.Warn("policyd: the alias table does not resolve; the global limit applies", "err", aerr,
				"recipient", rcpt, "key", t.Key, "instance", req["instance"])
		}
		d = limits.Decision{Enabled: true, Limit: h.cfg.ReceiveLimit, Level: limits.LevelGlobal}
	case t.Several:
		d = limits.Decision{Enabled: true, Limit: h.cfg.ReceiveLimit, Level: limits.LevelGlobal}
	default:
		d = h.counted(h.limits.Receive(ctx, t.Key))
	}
	if !d.Enabled {
		return dunno, resultExempt
	}
	rec.limited, rec.limit, rec.level = true, d.Limit, d.Level
	if d.Limit == 0 {
		return dunno, resultUnlimited
	}
	res, ok := h.withRedis(ctx, t.Key, req["instance"], func(rctx context.Context) (counter.Result, error) {
		return h.receive.Add(rctx, t.Key, 1, d.Limit)
	})
	if !ok {
		return h.failureAction(), resultError
	}
	rec.counted, rec.used, rec.end = true, res.Used, res.WindowEnd
	if res.Allowed {
		return dunno, resultAllowed
	}
	h.metrics.Refusals.WithLabelValues("receive", d.Level).Inc()
	return h.cfg.ReceiveRefusedAction, resultRefused
}

// stripDelimiter removes the extension of the local part: with "+",
// "a+tag@d" is "a@d", as the relay delivers it.
func stripDelimiter(addr, delim string) string {
	if delim == "" {
		return addr
	}
	at := strings.LastIndexByte(addr, '@')
	if i := strings.Index(addr[:at], delim); i > 0 {
		return addr[:i] + addr[at:]
	}
	return addr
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

// mark starts the interval of kind now: the next allow of kind is false
// until error_log_interval has passed.
func (r *rateLog) mark(kind string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.last[kind] = r.now()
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
