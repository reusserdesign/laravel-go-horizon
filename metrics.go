package horizon

import (
	"context"
	"encoding/json/v2"
	"math"
	"slices"
	"strconv"
	"strings"

	goredis "github.com/redis/go-redis/v9"
)

// Metrics are kept in a hash for each job ("job:{name}") and queue
// ("queue:{name}"), with the sets measured_jobs and measured_queues of
// their keys. A snapshot moves each hash into the sorted set
// "snapshot:{key}" and starts it again.
const (
	measuredJobs   = "measured_jobs"
	measuredQueues = "measured_queues"
	lastSnapshotAt = "last_snapshot_at"
)

// updateMetrics adds a run of ARGV[1] milliseconds to the hash KEYS[1], as
// Laravel's LuaScripts::updateMetrics.
var updateMetrics = goredis.NewScript(`
redis.call('hsetnx', KEYS[1], 'throughput', 0)
redis.call('sadd', KEYS[2], KEYS[1])
local hash = redis.call('hmget', KEYS[1], 'throughput', 'runtime')
local throughput = hash[1] + 1
local runtime = 0
if hash[2] then
	runtime = ((hash[1] * tonumber(hash[2])) + tonumber(ARGV[1])) / throughput
else
	runtime = tonumber(ARGV[1])
end
redis.call('hmset', KEYS[1], 'throughput', throughput, 'runtime', runtime)
`)

// measure adds a run of the job named job on queue that took ms
// milliseconds.
func (in *instance) measure(ctx context.Context, job, queue string, ms float64) error {
	s := in.store(ctx)
	runtime := strconv.FormatFloat(ms, 'f', -1, 64)
	if err := updateMetrics.Run(ctx, s.client, []string{s.key("queue:" + queue), s.key(measuredQueues)}, runtime).Err(); err != nil && !missing(err) {
		return err
	}
	if err := updateMetrics.Run(ctx, s.client, []string{s.key("job:" + job), s.key(measuredJobs)}, runtime).Err(); err != nil && !missing(err) {
		return err
	}

	return nil
}

// measured returns the names in the set key, without kind's prefix.
func (in *instance) measured(ctx context.Context, key, kind string) ([]string, error) {
	s := in.store(ctx)
	members, err := s.client.SMembers(ctx, s.key(key)).Result()
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(members))
	for _, m := range members {
		m = strings.TrimPrefix(m, s.prefix)
		if _, name, ok := strings.Cut(m, kind+":"); ok {
			m = name
		}
		names = append(names, m)
	}
	slices.Sort(names)

	return names, nil
}

func (in *instance) measuredJobs(ctx context.Context) ([]string, error) {
	return in.measured(ctx, measuredJobs, "job")
}

func (in *instance) measuredQueues(ctx context.Context) ([]string, error) {
	return in.measured(ctx, measuredQueues, "queue")
}

// runtimeForQueue returns the average runtime of queue's jobs, in
// milliseconds, since the last snapshot.
func (in *instance) runtimeForQueue(ctx context.Context, queue string) float64 {
	s := in.store(ctx)
	runtime, _ := s.client.HGet(ctx, s.key("queue:"+queue), "runtime").Float64()

	return runtime
}

// jobsPerMinute returns how many jobs ran each minute since the last
// snapshot.
func (in *instance) jobsPerMinute(ctx context.Context) (float64, error) {
	s := in.store(ctx)
	queues, err := in.measuredQueues(ctx)
	if err != nil {
		return 0, err
	}
	var throughput float64
	for _, queue := range queues {
		n, _ := s.client.HGet(ctx, s.key("queue:"+queue), "throughput").Float64()
		throughput += n
	}
	last, err := s.client.Get(ctx, s.key(lastSnapshotAt)).Int64()
	if err != nil {
		last = unix(ctx)
		if err := s.client.Set(ctx, s.key(lastSnapshotAt), last, 0).Err(); err != nil {
			return 0, err
		}
	}
	minutes := max(float64(unix(ctx)-last)/60, 1)

	return math.Round(throughput / minutes), nil
}

// snapshot is one of a job's or queue's metric snapshots.
type snapshot struct {
	Throughput any    `json:"throughput"`
	Runtime    any    `json:"runtime"`
	Wait       *int64 `json:"wait,omitempty"`
	Time       int64  `json:"time"`
}

// snapshots returns the snapshots of key, oldest first.
func (in *instance) snapshots(ctx context.Context, key string) ([]map[string]any, error) {
	s := in.store(ctx)
	raw, err := s.client.ZRange(ctx, s.key("snapshot:"+key), 0, -1).Result()
	if err != nil {
		return nil, err
	}
	snapshots := make([]map[string]any, 0, len(raw))
	for _, r := range raw {
		var snap map[string]any
		if json.Unmarshal([]byte(r), &snap) == nil {
			snapshots = append(snapshots, snap)
		}
	}

	return snapshots, nil
}

// latest returns field of the latest snapshot of each queue, by queue.
func (in *instance) latest(ctx context.Context, field string) (string, error) {
	s := in.store(ctx)
	queues, err := in.measuredQueues(ctx)
	if err != nil || len(queues) == 0 {
		return "", err
	}
	best, bestValue := "", math.Inf(-1)
	for _, queue := range queues {
		raw, err := s.client.ZRange(ctx, s.key("snapshot:queue:"+queue), -1, -1).Result()
		if err != nil {
			return "", err
		}
		value := math.Inf(-1)
		if len(raw) > 0 {
			var snap map[string]any
			if json.Unmarshal([]byte(raw[0]), &snap) == nil {
				value = number(snap[field])
			}
		}
		if value >= bestValue {
			best, bestValue = queue, value
		}
	}

	return best, nil
}

// number reads a JSON number, or a string holding one.
func number(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case string:
		f, _ := strconv.ParseFloat(n, 64)
		return f
	}

	return 0
}

// takeSnapshot stores a snapshot of every measured job and queue, and
// starts their metrics again.
func (in *instance) takeSnapshot(ctx context.Context) error {
	jobs, err := in.measuredJobs(ctx)
	if err != nil {
		return err
	}
	queues, err := in.measuredQueues(ctx)
	if err != nil {
		return err
	}
	waits, err := in.waitTimes(ctx)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if err := in.storeSnapshot(ctx, "job:"+job, nil, in.cfg.Snapshots); err != nil {
			return err
		}
	}
	for _, queue := range queues {
		var wait *int64
		for _, w := range waits {
			if _, name, _ := strings.Cut(w.queue, ":"); name == queue {
				seconds := w.seconds
				wait = &seconds
				break
			}
		}
		if wait == nil {
			var zero int64
			wait = &zero
		}
		if err := in.storeSnapshot(ctx, "queue:"+queue, wait, in.cfg.Snapshots); err != nil {
			return err
		}
	}
	s := in.store(ctx)

	return s.client.Set(ctx, s.key(lastSnapshotAt), unix(ctx), 0).Err()
}

func (in *instance) storeSnapshot(ctx context.Context, key string, wait *int64, keep int) error {
	s := in.store(ctx)
	tx := s.client.TxPipeline()
	cmd := tx.HMGet(ctx, s.key(key), "throughput", "runtime")
	tx.Del(ctx, s.key(key))
	if _, err := tx.Exec(ctx); err != nil && !missing(err) {
		return err
	}
	values, _ := cmd.Result()
	time := unix(ctx)
	snap := snapshot{Time: time, Wait: wait}
	if len(values) == 2 {
		snap.Throughput, snap.Runtime = values[0], values[1]
	}
	encoded, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	pipe := s.client.Pipeline()
	pipe.ZAdd(ctx, s.key("snapshot:"+key), goredis.Z{Score: float64(time), Member: string(encoded)})
	pipe.ZRemRangeByRank(ctx, s.key("snapshot:"+key), 0, -int64(1+keep)-1)
	_, err = pipe.Exec(ctx)

	return err
}

// clearMetrics deletes every job's and queue's metrics and snapshots.
func (in *instance) clearMetrics(ctx context.Context) error {
	s := in.store(ctx)
	if err := s.client.Del(ctx, s.keys(lastSnapshotAt, measuredJobs, measuredQueues, "metrics:snapshot")...).Err(); err != nil {
		return err
	}
	for _, pattern := range []string{"queue:*", "job:*", "snapshot:*"} {
		iter := s.client.Scan(ctx, 0, s.key(pattern), 1000).Iterator()
		var keys []string
		for iter.Next(ctx) {
			keys = append(keys, iter.Val())
		}
		if err := iter.Err(); err != nil {
			return err
		}
		if len(keys) > 0 {
			if err := s.client.Del(ctx, keys...).Err(); err != nil {
				return err
			}
		}
	}

	return nil
}

// snapshotRecords returns key's snapshots as the metrics screens read
// them: runtime in seconds, and throughput as a whole number.
func (in *instance) snapshotRecords(ctx context.Context, key string) ([]map[string]any, error) {
	snapshots, err := in.snapshots(ctx, key)
	for _, snap := range snapshots {
		snap["runtime"] = math.Round(number(snap["runtime"])) / 1000
		snap["throughput"] = int64(number(snap["throughput"]))
	}

	return snapshots, err
}
