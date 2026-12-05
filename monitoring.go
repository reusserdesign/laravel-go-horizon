package horizon

import (
	"context"
	"slices"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// monitoringKey is the set of monitored tags. Each tag is a sorted set of
// the IDs of its jobs, scored by when they were added.
const monitoringKey = "monitoring"

// monitoring returns the monitored tags.
func (in *instance) monitoring(ctx context.Context) ([]string, error) {
	s := in.store(ctx)
	tags, err := s.client.SMembers(ctx, s.key(monitoringKey)).Result()
	slices.Sort(tags)

	return tags, err
}

// monitored returns the tags of tags that are monitored.
func (in *instance) monitored(ctx context.Context, tags []string) ([]string, error) {
	if len(tags) == 0 {
		return nil, nil
	}
	s := in.store(ctx)
	members := make([]any, len(tags))
	for i, tag := range tags {
		members[i] = tag
	}
	is, err := s.client.SMIsMember(ctx, s.key(monitoringKey), members...).Result()
	if err != nil {
		return nil, err
	}
	var monitored []string
	for i, tag := range tags {
		if is[i] {
			monitored = append(monitored, tag)
		}
	}

	return monitored, nil
}

// monitor starts monitoring tag.
func (in *instance) monitor(ctx context.Context, tag string) error {
	s := in.store(ctx)

	return s.client.SAdd(ctx, s.key(monitoringKey), tag).Err()
}

// stopMonitoring stops monitoring tag and forgets its jobs, as Laravel's
// StopMonitoringTag job does.
func (in *instance) stopMonitoring(ctx context.Context, tag string) error {
	s := in.store(ctx)
	ids, err := s.client.ZRange(ctx, s.key(tag), 0, -1).Result()
	if err != nil {
		return err
	}
	if err := in.deleteMonitored(ctx, ids); err != nil {
		return err
	}
	pipe := s.client.Pipeline()
	pipe.Del(ctx, s.key(tag), s.key("failed:"+tag))
	pipe.SRem(ctx, s.key(monitoringKey), tag)
	_, err = pipe.Exec(ctx)

	return err
}

// addTags adds the job id to each of tags, which expire after ttl unless
// it's zero.
func (in *instance) addTags(ctx context.Context, pipe goredis.Pipeliner, s store, id string, tags []string, ttl time.Duration) {
	for _, tag := range tags {
		pipe.ZAdd(ctx, s.key(tag), goredis.Z{Score: microtime(ctx), Member: id})
		if ttl > 0 {
			pipe.Expire(ctx, s.key(tag), ttl)
		}
	}
}

// tagCount returns how many jobs tag has.
func (in *instance) tagCount(ctx context.Context, tag string) (int64, error) {
	s := in.store(ctx)

	return s.client.ZCard(ctx, s.key(tag)).Result()
}

// tagPage returns limit of tag's job IDs, newest first, from startingAt.
func (in *instance) tagPage(ctx context.Context, tag string, startingAt, limit int) ([]string, error) {
	s := in.store(ctx)

	return s.client.ZRevRange(ctx, s.key(tag), int64(startingAt), int64(startingAt+limit-1)).Result()
}
