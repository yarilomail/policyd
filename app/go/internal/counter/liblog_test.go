package counter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) lines(t *testing.T) []map[string]any {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	sc := bufio.NewScanner(bytes.NewReader(s.b.Bytes()))
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("a line is not one JSON object: %q: %v", sc.Text(), err)
		}
		for _, k := range []string{"time", "level", "msg"} {
			if _, ok := m[k]; !ok {
				t.Fatalf("line without %s: %q", k, sc.Text())
			}
		}
		out = append(out, m)
	}
	return out
}

// The levels of the library lines: a new master is INFO, the rest Debug.
func TestLibraryLogLevels(t *testing.T) {
	b := &syncBuf{}
	l := libLog{log: slog.New(slog.NewJSONHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	l.Printf(context.Background(), "sentinel: new master=%q addr=%q", "mymaster", "10.0.0.5:6379")
	l.Printf(context.Background(), "sentinel: discovered new sentinel=%q for master=%q", "10.0.0.6:26379", "mymaster")
	l.Printf(nil, "sentinel: GetMasterAddrByName name=%q failed: %s", "mymaster", "refused") //nolint:staticcheck // the library may pass no context
	got := b.lines(t)
	want := []struct{ level, msg string }{
		{"INFO", `redis client: sentinel: new master="mymaster" addr="10.0.0.5:6379"`},
		{"DEBUG", `redis client: sentinel: discovered new sentinel="10.0.0.6:26379" for master="mymaster"`},
		{"DEBUG", `redis client: sentinel: GetMasterAddrByName name="mymaster" failed: refused`},
	}
	if len(got) != len(want) {
		t.Fatalf("lines = %d, want %d", len(got), len(want))
	}
	for i, w := range want {
		if got[i]["level"] != w.level || got[i]["msg"] != w.msg {
			t.Errorf("line %d = %v %q, want %s %q", i, got[i]["level"], got[i]["msg"], w.level, w.msg)
		}
	}
	// At info the Debug lines are not written.
	b2 := &syncBuf{}
	l2 := libLog{log: slog.New(slog.NewJSONHandler(b2, &slog.HandlerOptions{Level: slog.LevelInfo}))}
	l2.Printf(context.Background(), "sentinel: discovered new sentinel=%q for master=%q", "x", "m")
	l2.Printf(context.Background(), "sentinel: new master=%q addr=%q", "m", "a")
	if g := b2.lines(t); len(g) != 1 || g[0]["level"] != "INFO" {
		t.Fatalf("at info: %v, want the master line only", g)
	}
}

// A real line of the library goes through SetLibraryLog: a Sentinel that
// refuses the connection makes the client log its failed query.
func TestLibraryLogFromTheClient(t *testing.T) {
	b := &syncBuf{}
	SetLibraryLog(slog.New(slog.NewJSONHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer redis.SetLogger(libLog{log: slog.New(slog.DiscardHandler)})
	c := redis.NewFailoverClient(&redis.FailoverOptions{MasterName: "mymaster", SentinelAddrs: []string{"127.0.0.1:1"},
		DialTimeout: time.Second, MaxRetries: -1})
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = c.Ping(ctx).Err()
	for _, l := range b.lines(t) {
		if msg, _ := l["msg"].(string); strings.HasPrefix(msg, "redis client: sentinel: ") && l["level"] == "DEBUG" {
			return
		}
	}
	t.Fatalf("no Debug line of the library in the slog handler:\n%s", b.b.String())
}
