package counter

import (
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// ClientOptions are the Redis keys of the configuration.
type ClientOptions struct {
	Addr             string // redis://host:port/db; the config check refuses user info
	Password         string
	SentinelAddrs    []string
	SentinelMaster   string
	SentinelUser     string
	SentinelPassword string
	OpTimeout        time.Duration
	// PoolSize is conn_max: a Postfix connection sends one request at a time,
	// so it never needs more than one Redis connection.
	PoolSize int
}

// NewClient connects to Redis directly, or through Sentinel when
// SentinelAddrs is set; then the database and password still come from Addr.
// Each command and each dial gets one try within OpTimeout: a failure gives the
// on_redis_error action at once, it is not retried behind the caller's back.
// One pool of PoolSize connections serves commands and pipelines alike; a
// request waits for a free connection at most OpTimeout.
func NewClient(o ClientOptions) (redis.UniversalClient, error) {
	u, err := redis.ParseURL(o.Addr)
	if err != nil {
		// The URL error repeats the URL; it is not passed on.
		return nil, errors.New("counter: redis_addr is not a valid redis:// URL")
	}
	u.Password = o.Password
	if len(o.SentinelAddrs) == 0 {
		u.DialTimeout, u.ReadTimeout, u.WriteTimeout = o.OpTimeout, o.OpTimeout, o.OpTimeout
		u.MaxRetries, u.DialerRetries = -1, 1
		u.PoolSize, u.PoolTimeout, u.PipelinePoolSize = o.PoolSize, o.OpTimeout, -1
		return redis.NewClient(u), nil
	}
	return redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:       o.SentinelMaster,
		SentinelAddrs:    o.SentinelAddrs,
		SentinelUsername: o.SentinelUser,
		SentinelPassword: o.SentinelPassword,
		Username:         u.Username,
		Password:         u.Password,
		DB:               u.DB,
		DialTimeout:      o.OpTimeout,
		ReadTimeout:      o.OpTimeout,
		WriteTimeout:     o.OpTimeout,
		MaxRetries:       -1,
		DialerRetries:    1,
		PoolSize:         o.PoolSize,
		PoolTimeout:      o.OpTimeout,
		PipelinePoolSize: -1,
	}), nil
}
