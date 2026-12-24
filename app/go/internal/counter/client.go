package counter

import (
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// ClientOptions are the Redis keys of the configuration.
type ClientOptions struct {
	Addr             string // redis://[password@]host:port/db
	Password         string // overrides the password of Addr when set
	SentinelAddrs    []string
	SentinelMaster   string
	SentinelUser     string
	SentinelPassword string
	OpTimeout        time.Duration
}

// NewClient connects to Redis directly, or through Sentinel when
// SentinelAddrs is set; then the database and password still come from Addr.
// Each command and each dial gets one try within OpTimeout: a failure gives the
// on_redis_error action at once, it is not retried behind the caller's back.
func NewClient(o ClientOptions) (redis.UniversalClient, error) {
	u, err := redis.ParseURL(o.Addr)
	if err != nil {
		return nil, fmt.Errorf("counter: redis_addr: %w", err)
	}
	if o.Password != "" {
		u.Password = o.Password
	}
	if len(o.SentinelAddrs) == 0 {
		u.DialTimeout, u.ReadTimeout, u.WriteTimeout = o.OpTimeout, o.OpTimeout, o.OpTimeout
		u.MaxRetries, u.DialerRetries = -1, 1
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
	}), nil
}
