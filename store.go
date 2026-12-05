package horizon

import (
	"context"
	"errors"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"go.laravel.com/date"
	"go.laravel.com/redis"
)

// store is Horizon's Redis connection, which puts the prefix before every
// key, as Laravel's horizon Redis connection does.
type store struct {
	client redis.Client
	prefix string
}

// store returns Horizon's Redis connection in the application that ctx
// carries.
func (in *instance) store(ctx context.Context) store {
	return store{client: redis.Connection(ctx, in.cfg.Use), prefix: in.cfg.Prefix}
}

func (s store) key(key string) string {
	return s.prefix + key
}

func (s store) keys(keys ...string) []string {
	prefixed := make([]string, len(keys))
	for i, k := range keys {
		prefixed[i] = s.prefix + k
	}

	return prefixed
}

// lock takes the lock named key for ttl and reports whether it was free.
func (s store) lock(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.client.SetNX(ctx, s.key(key), 1, ttl).Result()
}

// microtime is now as a Unix time in seconds with a fraction, as PHP's
// microtime(true) writes it, on the clock of the application that ctx
// carries.
func microtime(ctx context.Context) float64 {
	return float64(date.Now(ctx).UnixMicro()) / 1e6
}

func microtimeString(ctx context.Context) string {
	return strconv.FormatFloat(microtime(ctx), 'f', 4, 64)
}

func unix(ctx context.Context) int64 {
	return date.Now(ctx).Unix()
}

// missing reports whether err is Redis's answer for a missing value.
func missing(err error) bool {
	return errors.Is(err, redis.Nil)
}

// zMember is a member of a sorted set, with its score.
type zMember = goredis.Z
