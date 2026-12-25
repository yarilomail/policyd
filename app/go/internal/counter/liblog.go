package counter

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/redis/go-redis/v9"
)

// libLog takes the log of the Redis client library into the slog handler
// of policyd, so each line of the pod is one JSON object with time, level
// and msg. A change of the master is INFO; the other lines (Sentinel
// discovery, failed Sentinel queries, pool notes) are Debug: policyd logs
// the failures that matter itself, once per error_log_interval.
type libLog struct{ log *slog.Logger }

func (l libLog) Printf(ctx context.Context, format string, v ...any) {
	if ctx == nil {
		ctx = context.Background()
	}
	msg := fmt.Sprintf(format, v...)
	level := slog.LevelDebug
	if strings.HasPrefix(msg, "sentinel: new master") {
		level = slog.LevelInfo
	}
	l.log.Log(ctx, level, "redis client: "+msg)
}

// SetLibraryLog sends the log of the Redis client library to log. The
// library has one logger for the whole process.
func SetLibraryLog(log *slog.Logger) { redis.SetLogger(libLog{log: log}) }
