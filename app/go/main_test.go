package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestVersionFlag(t *testing.T) {
	var buf bytes.Buffer
	if err := run([]string{"-version"}, &buf); err != nil {
		t.Fatalf("run(-version) = %v", err)
	}
	if got, want := buf.String(), "yarilo-policyd "+version+"\n"; got != want {
		t.Fatalf("run(-version) wrote %q, want %q", got, want)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("closed") }

func TestVersionFlagReportsWriteError(t *testing.T) {
	if err := run([]string{"-version"}, failingWriter{}); err == nil {
		t.Fatal("run(-version) on a failing writer = nil, want the write error")
	}
}

func TestBadConfigStopsTheStart(t *testing.T) {
	p := filepath.Join(t.TempDir(), "policyd.yaml")
	if err := os.WriteFile(p, []byte("send_limit: -1\nredis_addr: redis://127.0.0.1:1/0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := run([]string{"-config", p}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "send_limit") {
		t.Fatalf("run with send_limit -1 = %v, want an error that names send_limit", err)
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

// The whole service: config file, policy port, metrics port, SIGTERM. Redis
// is not reachable, so the request gets the on_redis_error action.
// The service is Ready with neither Redis nor the database: a request gets
// the global limit and the on_redis_error action, and both errors are counted.
func TestServiceAnswersAndStops(t *testing.T) {
	policyAddr, metricsAddr := freePort(t), freePort(t)
	p := filepath.Join(t.TempDir(), "policyd.yaml")
	t.Setenv("POLICYD_E2E_DSN", "file:"+filepath.Join(t.TempDir(), "missing", "users.db")+"?mode=ro")
	cfg := "listen: " + policyAddr + "\nmetrics_listen: " + metricsAddr +
		"\nadmin_listen: \"\"\nredis_addr: redis://127.0.0.1:1/0\nredis_op_timeout: 200ms\non_redis_error: defer\nshutdown_drain: 1s\n" +
		"sql_driver: sqlite\nsql_dsn: ${POLICYD_E2E_DSN}\nsql_timeout: 500ms\nlimits_sql_query: SELECT %s AS policyd_enabled\n" +
		"alias_sql_query: SELECT goto FROM alias WHERE address = %s\n"
	if err := os.WriteFile(p, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- run([]string{"-config", p}, &out) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get("http://" + metricsAddr + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("not ready in 5 s: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if resp, err := http.Get("http://" + metricsAddr + "/healthz"); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz = %v, %v", resp, err)
	}

	c, err := net.Dial("tcp", policyAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = io.WriteString(c, "request=smtpd_access_policy\npolicy_context=send\nprotocol_state=RCPT\nsasl_username=a@b.cd\n\n")
	br := bufio.NewReader(c)
	line, err := br.ReadString('\n')
	if err != nil || line != "action=451 4.3.0 Rate limit service unavailable\n" {
		t.Fatalf("reply = %q, %v; want the defer_action", line, err)
	}
	_, _ = br.ReadString('\n')
	_, _ = io.WriteString(c, "request=smtpd_access_policy\npolicy_context=receive\nprotocol_state=RCPT\nrecipient=x@b.cd\n\n")
	// The alias answer is not known: the recipient is not counted.
	if line, err := br.ReadString('\n'); err != nil || line != "action=DUNNO\n" {
		t.Fatalf("receive reply = %q, %v; want DUNNO", line, err)
	}

	resp, err := http.Get("http://" + metricsAddr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	for _, m := range []string{`yarilo_policyd_backend_errors_total{backend="redis"} 1`, `yarilo_policyd_backend_errors_total{backend="sql"} 2`,
		`yarilo_policyd_sql_cache_total{result="miss"} 1`} {
		if !strings.Contains(string(body), m) {
			t.Fatalf("metrics lack %s:\n%s", m, body)
		}
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run after SIGTERM = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop after SIGTERM")
	}
	if !strings.Contains(out.String(), "policyd: stopped") {
		t.Fatalf("log lacks the stop line:\n%s", out.String())
	}
}

func TestPortInUseStopsTheStart(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	p := filepath.Join(t.TempDir(), "policyd.yaml")
	cfg := "listen: " + freePort(t) + "\nmetrics_listen: " + ln.Addr().String() + "\nadmin_listen: \"\"\nredis_addr: redis://127.0.0.1:1/0\n"
	if err := os.WriteFile(p, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"-config", p}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "metrics_listen") {
		t.Fatalf("run with metrics_listen in use = %v", err)
	}
}

func TestEnvOr(t *testing.T) {
	t.Setenv("POLICYD_TEST_ENV_OR", "x")
	if envOr("POLICYD_TEST_ENV_OR", "d") != "x" || envOr("POLICYD_TEST_ENV_OR_UNSET", "d") != "d" {
		t.Fatal("envOr")
	}
}
