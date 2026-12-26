// Package config loads the policyd configuration file: defaults, the file,
// then the checks that refuse a configuration policyd cannot run with.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/yarilomail/policyd/internal/limits"
)

// Duration is a time.Duration written in the file as a Go duration ("2s").
type Duration time.Duration

// UnmarshalYAML reads a duration string.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return fmt.Errorf("want a duration such as \"2s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// D returns the value as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// Config is the whole file. Every behaviour value is here; the code has none.
type Config struct {
	Listen                   string   `yaml:"listen"`
	MetricsListen            string   `yaml:"metrics_listen"`
	MetricsReadHeaderTimeout Duration `yaml:"metrics_read_header_timeout"`

	// The admin port: mTLS with a role in AdminTLSRoles and a bearer token.
	// Empty AdminListen turns it off; set, it needs the token and the three
	// TLS files, all together.
	AdminListen            string   `yaml:"admin_listen"`
	AdminToken             string   `yaml:"admin_token"`
	AdminTLSCert           string   `yaml:"admin_tls_cert"`
	AdminTLSKey            string   `yaml:"admin_tls_key"`
	AdminTLSCA             string   `yaml:"admin_tls_ca"`
	AdminTLSRoles          []string `yaml:"admin_tls_roles"`
	AdminReadHeaderTimeout Duration `yaml:"admin_read_header_timeout"`

	// SendLimit is the global sending limit: recipients in one window.
	// 0 is no limit.
	SendLimit int64 `yaml:"send_limit"`
	// ReceiveLimit is the global receiving limit: messages in one window,
	// counted on the mailbox of the recipient. 0 is no limit.
	ReceiveLimit int64 `yaml:"receive_limit"`
	// LimitWindow is the length of the window: it starts at the first
	// message of a mailbox in a direction and ends LimitWindow later.
	LimitWindow Duration `yaml:"limit_window"`

	KeyPrefix        string   `yaml:"key_prefix"`
	RedisAddr        string   `yaml:"redis_addr"`
	RedisPassword    string   `yaml:"redis_password"`
	SentinelAddrs    []string `yaml:"sentinel_addrs"`
	SentinelMaster   string   `yaml:"sentinel_master"`
	SentinelUser     string   `yaml:"sentinel_user"`
	SentinelPassword string   `yaml:"sentinel_password"`
	RedisOpTimeout   Duration `yaml:"redis_op_timeout"`
	// RedisRetryAfter is how long a pod does not call Redis after a Redis
	// failure: requests in that time get on_redis_error at once. Then one
	// request calls Redis again.
	RedisRetryAfter Duration `yaml:"redis_retry_after"`

	// OnRedisError is "dunno" (let the mail through) or "defer".
	OnRedisError         string `yaml:"on_redis_error"`
	DeferAction          string `yaml:"defer_action"`
	SendRefusedAction    string `yaml:"send_refused_action"`
	ReceiveRefusedAction string `yaml:"receive_refused_action"`
	// SendBlockedAction answers a mailbox that may not send
	// (policyd_send_blocked): a 4xx or a 5xx code.
	SendBlockedAction string `yaml:"send_blocked_action"`

	RequestMaxBytes      int      `yaml:"request_max_bytes"`
	RequestMaxAttributes int      `yaml:"request_max_attributes"`
	ConnIdleTimeout      Duration `yaml:"conn_idle_timeout"`
	ConnMax              int      `yaml:"conn_max"`
	ShutdownDrain        Duration `yaml:"shutdown_drain"`
	ErrorLogInterval     Duration `yaml:"error_log_interval"`
	// LogLevel is the lowest level that is written: debug, info, warn or
	// error. At info a refusal by a limit is a line; at debug every decision.
	LogLevel string `yaml:"log_level"`

	// The user database: mailbox and domain limits. Without sql_driver the
	// global limit applies to every mailbox.
	SQLDriver      string   `yaml:"sql_driver"`
	SQLDSN         string   `yaml:"sql_dsn"`
	LimitsSQLQuery string   `yaml:"limits_sql_query"`
	SQLTimeout     Duration `yaml:"sql_timeout"`
	SQLCacheTTL    Duration `yaml:"sql_cache_ttl"`
	SQLMaxConns    int      `yaml:"sql_max_conns"`

	// Aliases of the recipients, with the query of the relay that accepts
	// the mail. Without it the counter key is the recipient address as
	// sent; an installation with a catch-all row must set it.
	AliasSQLQuery      string `yaml:"alias_sql_query"`
	AliasMaxHops       int    `yaml:"alias_max_hops"`
	RecipientDelimiter string `yaml:"recipient_delimiter"`
}

// logLevels are the values of log_level.
var logLevels = map[string]slog.Level{"debug": slog.LevelDebug, "info": slog.LevelInfo, "warn": slog.LevelWarn, "error": slog.LevelError}

// SlogLevel is log_level as a slog level.
func (c Config) SlogLevel() slog.Level { return logLevels[c.LogLevel] }

// Defaults are the values the owner decided on 2026-12-24 (docs-internal#560);
// redis_retry_after and log_level on 2026-12-25 (policyd#11, docs-internal#559).
func Defaults() Config {
	return Config{
		Listen:                   ":12341",
		MetricsListen:            ":8081",
		MetricsReadHeaderTimeout: Duration(10 * time.Second),
		AdminListen:              ":12342",
		AdminTLSRoles:            []string{"admin", "policyd"},
		AdminReadHeaderTimeout:   Duration(10 * time.Second),
		SendLimit:                300,
		ReceiveLimit:             1000,
		LimitWindow:              Duration(60 * time.Minute),
		KeyPrefix:                "yarilo:policyd:",
		RedisOpTimeout:           Duration(2 * time.Second),
		RedisRetryAfter:          Duration(10 * time.Second),
		OnRedisError:             "dunno",
		DeferAction:              "451 4.3.0 Rate limit service unavailable",
		SendRefusedAction:        "450 4.7.1 Sending limit reached, try again later",
		ReceiveRefusedAction:     "450 4.7.1 Receiving limit reached, try again later",
		SendBlockedAction:        "554 5.7.1 Sending is disabled for this mailbox, contact the administrator",
		RequestMaxBytes:          65536,
		RequestMaxAttributes:     100,
		ConnIdleTimeout:          Duration(330 * time.Second),
		ConnMax:                  1024,
		ShutdownDrain:            Duration(10 * time.Second),
		ErrorLogInterval:         Duration(60 * time.Second),
		LogLevel:                 "info",
		SQLTimeout:               Duration(2 * time.Second),
		SQLCacheTTL:              Duration(60 * time.Second),
		SQLMaxConns:              10,
		AliasMaxHops:             5,
	}
}

// Load reads path over the defaults and checks the result. A key the file
// names that policyd does not know is an error.
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	return Parse(raw)
}

// Parse is Load on bytes.
func Parse(raw []byte) (Config, error) {
	c := Defaults()
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil && !errors.Is(err, errEOF) {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	var err error
	if c.RedisPassword, err = expandSecret("redis_password", c.RedisPassword); err != nil {
		return Config{}, err
	}
	if c.SentinelPassword, err = expandSecret("sentinel_password", c.SentinelPassword); err != nil {
		return Config{}, err
	}
	if c.AdminToken != "" && !envRef.MatchString(c.AdminToken) {
		return Config{}, errors.New("config: admin_token must be ${ENV}, the name of an environment variable set from a Secret")
	}
	if c.AdminToken, err = expandSecret("admin_token", c.AdminToken); err != nil {
		return Config{}, err
	}
	if c.SQLDSN != "" && !envRef.MatchString(c.SQLDSN) {
		return Config{}, errors.New("config: sql_dsn must be ${ENV}, the name of an environment variable set from a Secret")
	}
	if c.SQLDSN, err = expandSecret("sql_dsn", c.SQLDSN); err != nil {
		return Config{}, err
	}
	if err := c.Check(); err != nil {
		return Config{}, err
	}
	return c, nil
}

// errEOF is what the decoder returns for an empty file: all defaults.
var errEOF = func() error {
	var v struct{}
	return yaml.NewDecoder(bytes.NewReader(nil)).Decode(&v)
}()

var envRef = regexp.MustCompile(`^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$`)

// expandSecret allows a secret only as ${ENV}: the value never sits in the
// file, and the error names the key, not the value.
func expandSecret(key, v string) (string, error) {
	if v == "" {
		return "", nil
	}
	m := envRef.FindStringSubmatch(v)
	if m == nil {
		return "", fmt.Errorf("config: %s must be ${ENV}, the name of an environment variable set from a Secret", key)
	}
	return os.Getenv(m[1]), nil
}

var (
	actionCode        = regexp.MustCompile(`^4[0-9]{2} `)
	blockedActionCode = regexp.MustCompile(`^[45][0-9]{2} `)
)

// Check refuses a configuration policyd cannot run with. Each message names
// the keys it is about.
func (c Config) Check() error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf("config: "+format, a...)) }

	for _, l := range []struct{ key, v string }{{"listen", c.Listen}, {"metrics_listen", c.MetricsListen}} {
		if l.v == "" {
			add("%s must be set", l.key)
		} else if _, _, err := net.SplitHostPort(l.v); err != nil {
			add("%s %q: %v", l.key, l.v, err)
		}
	}
	if c.Listen != "" && c.Listen == c.MetricsListen {
		add("listen and metrics_listen must differ, both are %q", c.Listen)
	}
	c.checkAdmin(add)
	if c.MetricsReadHeaderTimeout <= 0 {
		add("metrics_read_header_timeout must be above 0")
	}
	if c.SendLimit < 0 {
		add("send_limit %d: want 0 (no limit) or more", c.SendLimit)
	}
	if c.ReceiveLimit < 0 {
		add("receive_limit %d: want 0 (no limit) or more", c.ReceiveLimit)
	}
	if c.KeyPrefix == "" || !strings.HasSuffix(c.KeyPrefix, ":") {
		add("key_prefix %q must be set and end in \":\"", c.KeyPrefix)
	}
	if c.RedisAddr == "" {
		add("redis_addr must be set (redis://host:port/db)")
	} else if u, err := url.Parse(c.RedisAddr); err != nil {
		// The parse error repeats the value, which can hold a password.
		add("redis_addr is not a valid URL (redis://host:port/db)")
	} else if u.User != nil {
		add("redis_addr must not carry user info: set the password in redis_password as ${ENV}")
	}
	if len(c.SentinelAddrs) > 0 && c.SentinelMaster == "" {
		add("sentinel_master must be set with sentinel_addrs")
	}
	if c.RedisOpTimeout <= 0 {
		add("redis_op_timeout must be above 0")
	}
	if c.RedisRetryAfter <= 0 {
		add("redis_retry_after must be above 0")
	}
	if c.LimitWindow <= 0 {
		add("limit_window must be above 0")
	}
	switch c.OnRedisError {
	case "dunno", "defer":
	default:
		add("on_redis_error %q: want dunno or defer", c.OnRedisError)
	}
	for _, a := range []struct{ key, v string }{{"defer_action", c.DeferAction}, {"send_refused_action", c.SendRefusedAction}, {"receive_refused_action", c.ReceiveRefusedAction}} {
		if !actionCode.MatchString(a.v) {
			add("%s %q must start with a 4xx code and a space: a temporary refusal only", a.key, a.v)
		}
		if strings.ContainsAny(a.v, "\r\n") {
			add("%s must be one line", a.key)
		}
	}
	if !blockedActionCode.MatchString(c.SendBlockedAction) {
		add("send_blocked_action %q must start with a 4xx or a 5xx code and a space", c.SendBlockedAction)
	}
	if strings.ContainsAny(c.SendBlockedAction, "\r\n") {
		add("send_blocked_action must be one line")
	}
	if c.RequestMaxBytes < 4096 {
		add("request_max_bytes %d: want 4096 or more", c.RequestMaxBytes)
	}
	if c.RequestMaxAttributes < 40 {
		add("request_max_attributes %d: want 40 or more", c.RequestMaxAttributes)
	}
	if c.ConnIdleTimeout <= 0 {
		add("conn_idle_timeout must be above 0")
	}
	if c.ConnMax < 1 {
		add("conn_max %d: want 1 or more", c.ConnMax)
	}
	if c.ShutdownDrain <= 0 {
		add("shutdown_drain must be above 0")
	}
	if _, ok := logLevels[c.LogLevel]; !ok {
		add("log_level %q: want debug, info, warn or error", c.LogLevel)
	}
	if c.ErrorLogInterval <= 0 {
		add("error_log_interval must be above 0")
	}
	switch c.SQLDriver {
	case "":
		if c.LimitsSQLQuery != "" {
			add("limits_sql_query needs sql_driver")
		}
		if c.AliasSQLQuery != "" {
			add("alias_sql_query needs sql_driver")
		}
	case "mysql", "postgres", "sqlite":
		if c.SQLDSN == "" {
			add("sql_driver %s needs sql_dsn (empty, or its variable is not set)", c.SQLDriver)
		}
		if c.LimitsSQLQuery == "" {
			add("sql_driver %s needs limits_sql_query", c.SQLDriver)
		} else if _, err := limits.ParseQuery(c.SQLDriver, c.LimitsSQLQuery); err != nil {
			add("limits_sql_query %v", err)
		}
		if c.AliasSQLQuery != "" {
			if _, err := limits.ParseQuery(c.SQLDriver, c.AliasSQLQuery); err != nil {
				add("alias_sql_query %v", err)
			}
		}
	default:
		add("sql_driver %q: want mysql, postgres or sqlite", c.SQLDriver)
	}
	if c.SQLTimeout <= 0 {
		add("sql_timeout must be above 0")
	}
	if c.SQLCacheTTL < 0 {
		add("sql_cache_ttl must be 0 (no cache) or more")
	}
	if c.AliasMaxHops < 1 {
		add("alias_max_hops %d: want 1 or more", c.AliasMaxHops)
	}
	if len(c.RecipientDelimiter) > 1 || c.RecipientDelimiter == "@" || strings.ContainsAny(c.RecipientDelimiter, " \t\r\n") {
		add("recipient_delimiter %q: want one character other than @, or empty, as on the relay", c.RecipientDelimiter)
	}
	// A Postfix connection sends one request at a time, so more database
	// connections than conn_max are never used.
	if c.SQLMaxConns < 1 || (c.SQLDriver != "" && c.SQLMaxConns > c.ConnMax) {
		add("sql_max_conns %d: want 1 to conn_max (%d)", c.SQLMaxConns, c.ConnMax)
	}
	return errors.Join(errs...)
}

// checkAdmin checks the admin keys. No message shows the token or a path.
func (c Config) checkAdmin(add func(string, ...any)) {
	set := 0
	for _, v := range []string{c.AdminToken, c.AdminTLSCert, c.AdminTLSKey, c.AdminTLSCA} {
		if v != "" {
			set++
		}
	}
	if set != 0 && set != 4 {
		add("admin_token, admin_tls_cert, admin_tls_key and admin_tls_ca: set all four or none (admin_token empty: its variable is not set)")
	}
	if c.AdminListen == "" {
		return
	}
	if _, _, err := net.SplitHostPort(c.AdminListen); err != nil {
		add("admin_listen %q: %v", c.AdminListen, err)
	}
	if c.AdminListen == c.Listen || c.AdminListen == c.MetricsListen {
		add("admin_listen must differ from listen and metrics_listen, it is %q", c.AdminListen)
	}
	if set != 4 {
		add("admin_listen %q needs admin_token, admin_tls_cert, admin_tls_key and admin_tls_ca: the admin port does not start without TLS; set admin_listen to \"\" to turn it off", c.AdminListen)
	}
	if len(c.AdminTLSRoles) == 0 {
		add("admin_tls_roles must name at least one role")
	}
	for _, r := range c.AdminTLSRoles {
		if r == "" || strings.ToLower(r) != r || strings.ContainsAny(r, " .") {
			add("admin_tls_roles: role %q must be one lower-case word", r)
		}
	}
	if c.AdminReadHeaderTimeout <= 0 {
		add("admin_read_header_timeout must be above 0")
	}
}
