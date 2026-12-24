package config

import (
	"strings"
	"testing"
	"time"
)

const minimal = "redis_addr: redis://127.0.0.1:6379/0\n"

func TestDefaultsAreTheDecidedValues(t *testing.T) {
	c, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	want := Defaults()
	want.RedisAddr = "redis://127.0.0.1:6379/0"
	if c.Listen != ":12341" || c.MetricsListen != ":8081" || c.MetricsReadHeaderTimeout.D() != 10*time.Second ||
		c.SendLimit != 300 || c.KeyPrefix != "yarilo:policyd:" || c.RedisOpTimeout.D() != 2*time.Second ||
		c.OnRedisError != "dunno" || c.RequestMaxBytes != 65536 || c.RequestMaxAttributes != 100 ||
		c.ConnIdleTimeout.D() != 330*time.Second || c.ConnMax != 1024 || c.ShutdownDrain.D() != 10*time.Second ||
		c.ErrorLogInterval.D() != 60*time.Second ||
		c.SendRefusedAction != "450 4.7.1 Sending limit reached, try again later" ||
		c.DeferAction != "451 4.3.0 Rate limit service unavailable" {
		t.Fatalf("defaults = %+v", c)
	}
}

func TestFileOverridesDefaults(t *testing.T) {
	c, err := Parse([]byte(minimal + "send_limit: 0\nredis_op_timeout: 500ms\non_redis_error: defer\n"))
	if err != nil {
		t.Fatal(err)
	}
	if c.SendLimit != 0 || c.RedisOpTimeout.D() != 500*time.Millisecond || c.OnRedisError != "defer" {
		t.Fatalf("got %+v", c)
	}
}

func TestUnknownKeyIsRefused(t *testing.T) {
	if _, err := Parse([]byte(minimal + "send_limt: 5\n")); err == nil || !strings.Contains(err.Error(), "send_limt") {
		t.Fatalf("Parse with a misspelt key = %v, want an error naming it", err)
	}
}

func TestBadDurationIsRefused(t *testing.T) {
	if _, err := Parse([]byte(minimal + "conn_idle_timeout: soon\n")); err == nil {
		t.Fatal("Parse with conn_idle_timeout: soon = nil")
	}
}

func TestChecksNameTheirKey(t *testing.T) {
	for _, tc := range []struct{ yaml, key string }{
		{"listen: \"\"\n", "listen"},
		{"listen: nohost\n", "listen"},
		{"metrics_listen: \":12341\"\n", "metrics_listen"},
		{"metrics_read_header_timeout: 0s\n", "metrics_read_header_timeout"},
		{"send_limit: -1\n", "send_limit"},
		{"key_prefix: yarilo\n", "key_prefix"},
		{"key_prefix: \"\"\n", "key_prefix"},
		{"sentinel_addrs: [\"a:26379\"]\n", "sentinel_master"},
		{"redis_op_timeout: 0s\n", "redis_op_timeout"},
		{"on_redis_error: drop\n", "on_redis_error"},
		{"defer_action: \"DEFER later\"\n", "defer_action"},
		{"send_refused_action: \"550 5.7.1 no\"\n", "send_refused_action"},
		{"send_refused_action: \"450 4.7.1 a\\nb\"\n", "send_refused_action"},
		{"request_max_bytes: 4095\n", "request_max_bytes"},
		{"request_max_attributes: 39\n", "request_max_attributes"},
		{"conn_idle_timeout: 0s\n", "conn_idle_timeout"},
		{"conn_max: 0\n", "conn_max"},
		{"shutdown_drain: -1s\n", "shutdown_drain"},
		{"error_log_interval: 0s\n", "error_log_interval"},
	} {
		_, err := Parse([]byte(minimal + tc.yaml))
		if err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("Parse(%q) = %v, want an error naming %s", tc.yaml, err, tc.key)
		}
	}
	if _, err := Parse([]byte("send_limit: 5\n")); err == nil || !strings.Contains(err.Error(), "redis_addr") {
		t.Errorf("Parse without redis_addr = %v, want an error naming redis_addr", err)
	}
}

func TestBoundaryValuesPass(t *testing.T) {
	c, err := Parse([]byte(minimal + "request_max_bytes: 4096\nrequest_max_attributes: 40\nconn_max: 1\nsend_limit: 0\n"))
	if err != nil {
		t.Fatalf("boundary values refused: %v", err)
	}
	if c.RequestMaxBytes != 4096 || c.ConnMax != 1 {
		t.Fatalf("got %+v", c)
	}
}

func TestSecretsOnlyFromEnvironment(t *testing.T) {
	t.Setenv("POLICYD_TEST_REDIS_PW", "s3cret")
	c, err := Parse([]byte(minimal + "redis_password: ${POLICYD_TEST_REDIS_PW}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if c.RedisPassword != "s3cret" {
		t.Fatalf("redis_password = %q, want the environment value", c.RedisPassword)
	}
	for _, key := range []string{"redis_password", "sentinel_password"} {
		_, err := Parse([]byte(minimal + key + ": plaintext-value\n"))
		if err == nil || !strings.Contains(err.Error(), key) || strings.Contains(err.Error(), "plaintext-value") {
			t.Errorf("%s as plain text = %v, want an error naming the key and not the value", key, err)
		}
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load("/nonexistent/policyd.yaml"); err == nil {
		t.Fatal("Load of a missing file = nil")
	}
}

// A password in redis_addr would sit in the file and the ConfigMap; it is
// refused, and the message never repeats it.
func TestRedisAddrWithAPasswordIsRefused(t *testing.T) {
	for _, addr := range []string{
		"redis://s3cret@redis:6379/0",
		"redis://:s3cret@redis:6379/0",
		"redis://user:s3cret@redis:6379/0",
		"redis://:s3cret@redis:bad/0",
	} {
		_, err := Parse([]byte("redis_addr: " + addr + "\n"))
		if err == nil {
			t.Errorf("%s accepted", addr)
			continue
		}
		if !strings.Contains(err.Error(), "redis_addr") || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s: error %q must name redis_addr and not the password", addr, err)
		}
	}
	if _, err := Parse([]byte("redis_addr: redis://redis:6379/0\nredis_password: ${POLICYD_TEST_PW}\n")); err != nil && !strings.Contains(err.Error(), "POLICYD_TEST_PW") {
		t.Errorf("redis_addr without user info: %v", err)
	}
}
