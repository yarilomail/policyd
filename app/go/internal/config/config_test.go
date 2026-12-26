package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

const minimal = "redis_addr: redis://127.0.0.1:6379/0\nadmin_listen: \"\"\n"

func TestDefaultsAreTheDecidedValues(t *testing.T) {
	c, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	want := Defaults()
	want.RedisAddr = "redis://127.0.0.1:6379/0"
	if c.Listen != ":12341" || c.MetricsListen != ":8081" || c.MetricsReadHeaderTimeout.D() != 10*time.Second ||
		c.SendLimit != 300 || c.LimitWindow.D() != 60*time.Minute || c.KeyPrefix != "yarilo:policyd:" || c.RedisOpTimeout.D() != 2*time.Second || c.RedisRetryAfter.D() != 10*time.Second || c.LogLevel != "info" || c.SlogLevel() != slog.LevelInfo ||
		c.OnRedisError != "dunno" || c.RequestMaxBytes != 65536 || c.RequestMaxAttributes != 100 ||
		c.ConnIdleTimeout.D() != 330*time.Second || c.ConnMax != 1024 || c.ShutdownDrain.D() != 10*time.Second ||
		c.ErrorLogInterval.D() != 60*time.Second ||
		c.SQLDriver != "" || c.SQLTimeout.D() != 2*time.Second || c.SQLCacheTTL.D() != 60*time.Second || c.SQLMaxConns != 10 ||
		c.ReceiveLimit != 1000 || c.AliasMaxHops != 5 || c.RecipientDelimiter != "" || c.AliasSQLQuery != "" ||
		c.ReceiveRefusedAction != "450 4.7.1 Receiving limit reached, try again later" ||
		c.SendRefusedAction != "450 4.7.1 Sending limit reached, try again later" ||
		c.SendBlockedAction != "554 5.7.1 Sending is disabled for this mailbox, contact the administrator" ||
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
		{"redis_retry_after: 0s\n", "redis_retry_after"},
		{"log_level: verbose\n", "log_level"},
		{"log_level: INFO\n", "log_level"},
		{"log_level: \"\"\n", "log_level"},
		{"redis_retry_after: -1s\n", "redis_retry_after"},
		{"limit_window: 0s\n", "limit_window"},
		{"limit_window: -1m\n", "limit_window"},
		{"on_redis_error: drop\n", "on_redis_error"},
		{"defer_action: \"DEFER later\"\n", "defer_action"},
		{"send_refused_action: \"550 5.7.1 no\"\n", "send_refused_action"},
		{"send_refused_action: \"450 4.7.1 a\\nb\"\n", "send_refused_action"},
		{"send_blocked_action: \"250 2.0.0 ok\"\n", "send_blocked_action"},
		{"send_blocked_action: \"554\"\n", "send_blocked_action"},
		{"send_blocked_action: \"\"\n", "send_blocked_action"},
		{"send_blocked_action: \"554 5.7.1 a\\nb\"\n", "send_blocked_action"},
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
	if _, err := Parse([]byte("redis_addr: redis://redis:6379/0\nadmin_listen: \"\"\nredis_password: ${POLICYD_TEST_PW}\n")); err != nil && !strings.Contains(err.Error(), "POLICYD_TEST_PW") {
		t.Errorf("redis_addr without user info: %v", err)
	}
}

// The database keys (owner, 2026-12-24): each check names its key, and the
// DSN is never in a message.
func TestDatabaseKeys(t *testing.T) {
	t.Setenv("POLICYD_TEST_DSN", "user:s3cret@tcp(db:3306)/mail")
	db := minimal + "sql_driver: mysql\nsql_dsn: ${POLICYD_TEST_DSN}\nlimits_sql_query: \"SELECT 1 WHERE %s = %d\"\n"
	c, err := Parse([]byte(db))
	if err != nil {
		t.Fatal(err)
	}
	if c.SQLDSN != "user:s3cret@tcp(db:3306)/mail" {
		t.Fatalf("sql_dsn = %q, want the value of the variable", c.SQLDSN)
	}
	for _, tc := range []struct{ name, extra, key string }{
		{"unknown driver", minimal + "sql_driver: oracle\n", "sql_driver"},
		{"driver without dsn", minimal + "sql_driver: sqlite\nlimits_sql_query: SELECT %s\n", "sql_dsn"},
		{"dsn variable not set", minimal + "sql_driver: sqlite\nsql_dsn: ${POLICYD_NOT_SET_DSN}\nlimits_sql_query: SELECT %s\n", "sql_dsn"},
		{"driver without query", minimal + "sql_driver: sqlite\nsql_dsn: ${POLICYD_TEST_DSN}\n", "limits_sql_query"},
		{"query without driver", minimal + "limits_sql_query: SELECT %s\n", "limits_sql_query"},
		{"query without %s", db + "limits_sql_query: SELECT %d\n", "limits_sql_query"},
		{"unknown placeholder", db + "limits_sql_query: SELECT %s %u\n", "limits_sql_query"},
		{"sql_timeout 0", db + "sql_timeout: 0s\n", "sql_timeout"},
		{"sql_cache_ttl below 0", db + "sql_cache_ttl: -1s\n", "sql_cache_ttl"},
		{"sql_max_conns 0", db + "sql_max_conns: 0\n", "sql_max_conns"},
		{"sql_max_conns over conn_max", db + "conn_max: 5\nsql_max_conns: 6\n", "sql_max_conns"},
	} {
		_, err := Parse([]byte(tc.extra))
		if err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("%s: %v, want an error naming %s", tc.name, err, tc.key)
		}
		if err != nil && strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s: the error shows the DSN: %v", tc.name, err)
		}
	}
	if _, err := Parse([]byte(minimal + "sql_driver: mysql\nsql_dsn: \"user:s3cret@tcp(db)/mail\"\nlimits_sql_query: SELECT %s\n")); err == nil ||
		!strings.Contains(err.Error(), "sql_dsn must be ${ENV}") || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("a DSN in the file: %v, want it refused without its value", err)
	}
	// Boundaries pass: sql_max_conns equal to conn_max, cache off, and the
	// upper bound only with a database.
	for _, ok := range []string{db + "conn_max: 5\nsql_max_conns: 5\nsql_cache_ttl: 0s\n", minimal + "conn_max: 1\n"} {
		if _, err := Parse([]byte(ok)); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
}

// The receiving and alias keys (owner, 2026-12-24): each check names its key.
func TestReceiveAndAliasKeys(t *testing.T) {
	t.Setenv("POLICYD_TEST_DSN", "x")
	db := minimal + "sql_driver: postgres\nsql_dsn: ${POLICYD_TEST_DSN}\nlimits_sql_query: SELECT %s\n"
	if _, err := Parse([]byte(db + "alias_sql_query: SELECT goto FROM alias WHERE address = %s\nalias_max_hops: 1\nrecipient_delimiter: \"+\"\nreceive_limit: 0\n")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, cfg, key string }{
		{"receive_limit below 0", minimal + "receive_limit: -1\n", "receive_limit"},
		{"receive_refused_action not 4xx", minimal + "receive_refused_action: \"550 no\"\n", "receive_refused_action"},
		{"alias query without driver", minimal + "alias_sql_query: SELECT %s\n", "alias_sql_query"},
		{"alias query without %s", db + "alias_sql_query: SELECT goto\n", "alias_sql_query"},
		{"alias_max_hops 0", minimal + "alias_max_hops: 0\n", "alias_max_hops"},
		{"delimiter of two characters", minimal + "recipient_delimiter: \"+-\"\n", "recipient_delimiter"},
		{"delimiter @", minimal + "recipient_delimiter: \"@\"\n", "recipient_delimiter"},
		{"delimiter space", minimal + "recipient_delimiter: \" \"\n", "recipient_delimiter"},
	} {
		if _, err := Parse([]byte(tc.cfg)); err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("%s: %v, want an error naming %s", tc.name, err, tc.key)
		}
	}
}

// The admin keys (owner, 2026-12-24): the port does not start without TLS;
// an empty admin_listen turns it off and needs nothing; the token and the
// three files come all together or not at all; no message shows a value.
func TestAdminKeys(t *testing.T) {
	t.Setenv("POLICYD_TEST_ADMIN_TOKEN", "s3cret-token")
	full := "redis_addr: redis://127.0.0.1:6379/0\nadmin_token: ${POLICYD_TEST_ADMIN_TOKEN}\n" +
		"admin_tls_cert: /secret/path/tls.crt\nadmin_tls_key: /secret/path/tls.key\nadmin_tls_ca: /secret/path/ca.crt\n"
	c, err := Parse([]byte(full))
	if err != nil {
		t.Fatal(err)
	}
	if c.AdminListen != ":12342" || c.AdminToken != "s3cret-token" || len(c.AdminTLSRoles) != 2 || c.AdminReadHeaderTimeout.D() != 10*time.Second {
		t.Fatalf("admin = %q %v %v", c.AdminListen, c.AdminTLSRoles, c.AdminReadHeaderTimeout)
	}
	for _, tc := range []struct{ name, cfg, want string }{
		{"default port without TLS", "redis_addr: redis://127.0.0.1:6379/0\n", "does not start without TLS"},
		{"token in the file", "redis_addr: redis://127.0.0.1:6379/0\nadmin_token: s3cret-token\n", "admin_token must be ${ENV}"},
		{"token variable not set", strings.Replace(full, "${POLICYD_TEST_ADMIN_TOKEN}", "${POLICYD_NOT_SET_TOKEN}", 1), "set all four or none"},
		{"no CA", strings.Replace(full, "admin_tls_ca: /secret/path/ca.crt\n", "", 1), "set all four or none"},
		{"files with the port off", minimal + "admin_tls_cert: /secret/path/tls.crt\n", "set all four or none"},
		{"no roles", full + "admin_tls_roles: []\n", "admin_tls_roles must name"},
		{"bad role", full + "admin_tls_roles: [Admin]\n", "admin_tls_roles: role"},
		{"timeout 0", full + "admin_read_header_timeout: 0s\n", "admin_read_header_timeout"},
		{"same port", full + "admin_listen: :12341\n", "admin_listen must differ"},
		{"bad address", full + "admin_listen: nope\n", "admin_listen"},
	} {
		_, err := Parse([]byte(tc.cfg))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want %q", tc.name, err, tc.want)
			continue
		}
		if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "/secret/path") {
			t.Errorf("%s: the message shows a value: %v", tc.name, err)
		}
	}
	if _, err := Parse([]byte(minimal)); err != nil {
		t.Errorf("admin_listen empty needs nothing: %v", err)
	}
}

func TestLogLevels(t *testing.T) {
	for v, want := range map[string]slog.Level{"debug": slog.LevelDebug, "info": slog.LevelInfo, "warn": slog.LevelWarn, "error": slog.LevelError} {
		c, err := Parse([]byte(minimal + "log_level: " + v + "\n"))
		if err != nil || c.SlogLevel() != want {
			t.Errorf("log_level %s = %v, %v; want %v", v, c.SlogLevel(), err, want)
		}
	}
}

// send_blocked_action may be a permanent refusal; the other actions stay
// 4xx only.
func TestSendBlockedActionTakesA4xxOrA5xx(t *testing.T) {
	for _, v := range []string{"554 5.7.1 Sending is disabled", "550 5.7.1 no", "450 4.7.1 later"} {
		c, err := Parse([]byte(minimal + "send_blocked_action: \"" + v + "\"\n"))
		if err != nil || c.SendBlockedAction != v {
			t.Errorf("%q: %v, %q", v, err, c.SendBlockedAction)
		}
	}
}
