package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/yarilomail/policyd/internal/limits"
)

// Status is the answer of GET /api/policyd/status.
type Status struct {
	User    string          `json:"user"`
	Send    DirectionStatus `json:"send"`
	Receive DirectionStatus `json:"receive"`
}

// DirectionStatus is one direction of a Status.
type DirectionStatus struct {
	// Key is where the direction counts: the login for send, the mailbox
	// (or alias row) the user resolves to for receive.
	Key     string `json:"key"`
	Mailbox *int64 `json:"mailbox"` // null: not set
	Domain  *int64 `json:"domain"`  // null: not set
	Global  int64  `json:"global"`
	// Applies is the level that applied: mailbox, domain or global.
	Applies string `json:"applies"`
	Limit   int64  `json:"limit"` // 0: no limit
	Used    int64  `json:"used"`
	Left    *int64 `json:"left"` // null: no limit
	// State is ok, limited, exempt (limits_enabled = 0), unlimited, blocked
	// (send only: policyd_send_blocked), or unknown (the alias answer is not
	// known: the recipient is not counted).
	State string `json:"state"`
	// WindowEnd is the end of the current window of this direction: now plus
	// the remaining lifetime of its counter. null: no window is open.
	WindowEnd *time.Time `json:"window_end"`
	FreeAt    *time.Time `json:"free_at"` // the end of the window when limited
	// Error is the failure that made the answer partial.
	Error string `json:"error,omitempty"`
}

// Status reports both directions of user for their current windows. It
// reads only: no counter changes, no refusal is logged.
func (h *Handler) Status(ctx context.Context, user string) (Status, error) {
	login, ok := normalizeLogin(user)
	if !ok {
		return Status{}, ErrBadUser
	}
	st := Status{User: login}
	send, err := h.directionStatus(ctx, h.send, login, h.limits.Send(ctx, login))
	if err != nil {
		return Status{}, err
	}
	st.Send = send

	rcpt := stripDelimiter(login, h.cfg.RecipientDelimiter)
	t := limits.Target{Key: rcpt}
	var aerr error
	if h.aliases != nil {
		t, aerr = h.aliases.Resolve(ctx, rcpt)
	}
	switch {
	case errors.Is(aerr, limits.ErrAliasUnknown):
		st.Receive = DirectionStatus{Global: h.cfg.ReceiveLimit, Applies: limits.LevelGlobal, Limit: h.cfg.ReceiveLimit,
			State: "unknown", Error: aerr.Error()}
		return st, nil
	case aerr != nil || t.Several:
		d := limits.Decision{Enabled: true, Limit: h.cfg.ReceiveLimit, Level: limits.LevelGlobal, Global: h.cfg.ReceiveLimit}
		st.Receive, err = h.directionStatus(ctx, h.receive, t.Key, d)
		if aerr != nil {
			st.Receive.Error = aerr.Error()
		}
	default:
		st.Receive, err = h.directionStatus(ctx, h.receive, t.Key, h.limits.Receive(ctx, t.Key))
	}
	return st, err
}

func (h *Handler) directionStatus(ctx context.Context, c Counter, key string, d limits.Decision) (DirectionStatus, error) {
	usage, err := c.Peek(ctx, key)
	if err != nil {
		return DirectionStatus{}, err
	}
	s := DirectionStatus{Key: key, Global: d.Global, Applies: d.Level, Limit: d.Limit, Used: usage.Used}
	if !usage.WindowEnd.IsZero() {
		end := usage.WindowEnd
		s.WindowEnd = &end
	}
	if d.Mailbox.Set {
		s.Mailbox = &d.Mailbox.N
	}
	if d.Domain.Set {
		s.Domain = &d.Domain.N
	}
	if d.Err != nil {
		s.Error = d.Err.Error()
	}
	switch {
	case d.Blocked:
		s.State = "blocked"
	case !d.Enabled:
		s.State = "exempt"
	case d.Limit == 0:
		s.State = "unlimited"
	default:
		left := max(d.Limit-usage.Used, 0)
		s.Left = &left
		s.State = "ok"
		if left == 0 {
			s.State = "limited"
			s.FreeAt = s.WindowEnd
		}
	}
	return s, nil
}

// ResetResult is the answer of POST /api/policyd/reset.
type ResetResult struct {
	User string `json:"user"`
	// Deleted holds, for each direction asked, the key of the current window
	// and whether it existed.
	Deleted []ResetKey `json:"deleted"`
}

// ResetKey is one deleted key.
type ResetKey struct {
	Direction string `json:"direction"`
	Key       string `json:"key"`
	Existed   bool   `json:"existed"`
}

// Errors of the request itself.
var (
	ErrBadUser     = errors.New("user is not a valid address or login")
	ErrNoDirection = errors.New("name send, receive or both")
)

// Reset deletes the counter of the current window of user, only for the
// directions asked: send counts on the login, receive on the mailbox the
// user resolves to. The flag of the first refusal of that direction goes
// with the count; the other direction stays. The next message opens a new
// window.
func (h *Handler) Reset(ctx context.Context, user string, send, receive bool) (ResetResult, error) {
	login, ok := normalizeLogin(user)
	if !ok {
		return ResetResult{}, ErrBadUser
	}
	if !send && !receive {
		return ResetResult{}, ErrNoDirection
	}
	res := ResetResult{User: login}
	do := func(dir string, c Counter, key string) error {
		usage, existed, err := c.Reset(ctx, key)
		if err != nil {
			return err
		}
		res.Deleted = append(res.Deleted, ResetKey{Direction: dir, Key: usage.Key, Existed: existed})
		return nil
	}
	if send {
		if err := do("send", h.send, login); err != nil {
			return ResetResult{}, err
		}
	}
	if receive {
		rcpt := stripDelimiter(login, h.cfg.RecipientDelimiter)
		key := rcpt
		if h.aliases != nil {
			t, err := h.aliases.Resolve(ctx, rcpt)
			if errors.Is(err, limits.ErrAliasUnknown) {
				return ResetResult{}, fmt.Errorf("the alias answer of %s is not known: %w", rcpt, err)
			}
			key = t.Key
		}
		if err := do("receive", h.receive, key); err != nil {
			return ResetResult{}, err
		}
	}
	return res, nil
}

// Stats is the answer of GET /api/policyd/stats: the counters of this pod
// since its start, by series and labels.
type Stats struct {
	Since  time.Time        `json:"since"`
	Series map[string][]Row `json:"series"`
}

// Row is one labelled value of a series.
type Row struct {
	Labels map[string]string `json:"labels,omitempty"`
	Value  float64           `json:"value"`
}

// Stats reads the yarilo_policyd_ series of this process.
func (h *Handler) Stats(since time.Time) (Stats, error) {
	fams, err := h.metrics.Registry.Gather()
	if err != nil {
		return Stats{}, err
	}
	out := Stats{Since: since, Series: map[string][]Row{}}
	for _, f := range fams {
		name := f.GetName()
		if !strings.HasPrefix(name, "yarilo_policyd_") || f.GetType() == dto.MetricType_HISTOGRAM {
			continue
		}
		for _, m := range f.GetMetric() {
			r := Row{}
			if len(m.GetLabel()) > 0 {
				r.Labels = map[string]string{}
				for _, l := range m.GetLabel() {
					r.Labels[l.GetName()] = l.GetValue()
				}
			}
			switch {
			case m.GetCounter() != nil:
				r.Value = m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				r.Value = m.GetGauge().GetValue()
			}
			out.Series[strings.TrimPrefix(name, "yarilo_policyd_")] = append(out.Series[strings.TrimPrefix(name, "yarilo_policyd_")], r)
		}
	}
	return out, nil
}

// IsBadRequest reports an error of the request itself: a user that is not
// an address or login, or a reset without a direction.
func IsBadRequest(err error) bool {
	return errors.Is(err, ErrBadUser) || errors.Is(err, ErrNoDirection)
}
