package horizon

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"go.laravel.com/queue"
)

// How long the records of master supervisors and supervisors count as
// alive without being refreshed.
const (
	mastersAlive     = 14 * time.Second
	supervisorsAlive = 29 * time.Second
)

// masterRecord is a master supervisor, as its record holds it.
type masterRecord struct {
	Name        string   `json:"name"`
	Environment string   `json:"environment"`
	PID         string   `json:"pid"`
	Status      string   `json:"status"`
	Supervisors []string `json:"supervisors"`
}

// supervisorRecord is a supervisor, as its record holds it.
type supervisorRecord struct {
	Name      string           `json:"name"`
	Master    string           `json:"master"`
	PID       string           `json:"pid"`
	Status    string           `json:"status"`
	Processes map[string]int64 `json:"processes"`
	Options   map[string]any   `json:"options"`
}

// alive returns the names in the sorted set key that were refreshed
// within d.
func (in *instance) alive(ctx context.Context, key string, d time.Duration) ([]string, error) {
	s := in.store(ctx)
	since := time.Unix(unix(ctx), 0).Add(-d).Unix()

	return s.client.ZRevRangeByScore(ctx, s.key(key), &goredis.ZRangeBy{Min: itoa(since), Max: "+inf"}).Result()
}

// masters returns the master supervisors that are alive.
func (in *instance) masterRecords(ctx context.Context) ([]masterRecord, error) {
	names, err := in.alive(ctx, "masters", mastersAlive)
	if err != nil {
		return nil, err
	}
	s := in.store(ctx)
	masters := []masterRecord{}
	for _, name := range names {
		values, err := s.client.HMGet(ctx, s.key("master:"+name), "name", "pid", "status", "supervisors", "environment").Result()
		if err != nil {
			return nil, err
		}
		if values[0] == nil {
			continue
		}
		m := masterRecord{Name: asString(values[0]), PID: asString(values[1]), Status: asString(values[2]), Environment: asString(values[4])}
		_ = json.Unmarshal([]byte(asString(values[3])), &m.Supervisors)
		masters = append(masters, m)
	}

	return masters, nil
}

// supervisors returns the supervisors that are alive.
func (in *instance) supervisorRecords(ctx context.Context) ([]supervisorRecord, error) {
	names, err := in.alive(ctx, "supervisors", supervisorsAlive)
	if err != nil {
		return nil, err
	}

	return in.findSupervisors(ctx, names)
}

func (in *instance) findSupervisors(ctx context.Context, names []string) ([]supervisorRecord, error) {
	s := in.store(ctx)
	supervisors := []supervisorRecord{}
	for _, name := range names {
		values, err := s.client.HMGet(ctx, s.key("supervisor:"+name), "name", "master", "pid", "status", "processes", "options").Result()
		if err != nil {
			return nil, err
		}
		if values[0] == nil {
			continue
		}
		r := supervisorRecord{Name: asString(values[0]), Master: asString(values[1]), PID: asString(values[2]), Status: asString(values[3])}
		_ = json.Unmarshal([]byte(asString(values[4])), &r.Processes)
		_ = json.Unmarshal([]byte(asString(values[5])), &r.Options)
		supervisors = append(supervisors, r)
	}

	return supervisors, nil
}

// forgetMaster deletes the record of the master supervisor name and of its
// supervisors.
func (in *instance) forgetMaster(ctx context.Context, name string, supervisors []string) error {
	s := in.store(ctx)
	pipe := s.client.Pipeline()
	for _, supervisor := range supervisors {
		pipe.Del(ctx, s.key("supervisor:"+supervisor))
		pipe.ZRem(ctx, s.key("supervisors"), supervisor)
	}
	pipe.Del(ctx, s.key("master:"+name))
	pipe.ZRem(ctx, s.key("masters"), name)
	_, err := pipe.Exec(ctx)

	return err
}

// flushExpired removes the master supervisors and supervisors that
// stopped refreshing their records from their sets.
func (in *instance) flushExpired(ctx context.Context) error {
	s := in.store(ctx)
	before := itoa(time.Unix(unix(ctx), 0).Add(-mastersAlive).Unix())
	pipe := s.client.Pipeline()
	pipe.ZRemRangeByScore(ctx, s.key("masters"), "-inf", before)
	pipe.ZRemRangeByScore(ctx, s.key("supervisors"), "-inf", before)
	_, err := pipe.Exec(ctx)

	return err
}

// readyNow returns how many jobs on connection's queue are ready to run.
func readyNow(ctx context.Context, connection, name string) int64 {
	sizes, ok, err := queue.From(ctx).Sizes(ctx, connection, name)
	if err != nil || !ok {
		return 0
	}

	return sizes.Pending
}

// wait is how long one "connection:queue" takes to clear, in seconds.
type wait struct {
	queue   string
	seconds int64
}

// waitTimes returns how long each queue that a supervisor works takes to
// clear, longest first, as Laravel's WaitTimeCalculator does.
func (in *instance) waitTimes(ctx context.Context) ([]wait, error) {
	supervisors, err := in.supervisorRecords(ctx)
	if err != nil {
		return nil, err
	}
	processes := processesByQueue(supervisors)
	waits := make([]wait, 0, len(processes))
	for _, q := range slices.Sorted(maps.Keys(processes)) {
		connection, name, _ := strings.Cut(q, ":")
		waits = append(waits, wait{queue: q, seconds: in.timeToClear(ctx, connection, name, processes[q])})
	}
	slices.SortStableFunc(waits, func(a, b wait) int {
		return cmp.Or(cmp.Compare(b.seconds, a.seconds), strings.Compare(b.queue, a.queue))
	})

	return waits, nil
}

// timeToClear returns how many seconds the jobs of connection's queue, a
// comma-separated list of queues, take to clear with processes processes.
func (in *instance) timeToClear(ctx context.Context, connection, name string, processes int64) int64 {
	var ms float64
	for _, q := range strings.Split(name, ",") {
		ms += float64(readyNow(ctx, connection, q)) * in.runtimeForQueue(ctx, q)
	}
	if processes > 0 {
		ms /= float64(processes)
	}

	return int64(math.Round(ms / 1000))
}

// processesByQueue adds up the supervisors' processes by
// "connection:queue".
func processesByQueue(supervisors []supervisorRecord) map[string]int64 {
	total := map[string]int64{}
	for _, s := range supervisors {
		for q, n := range s.Processes {
			total[q] += n
		}
	}

	return total
}

// workload returns each queue's length, wait, and processes, as the
// dashboard's workload table shows them.
func (in *instance) workload(ctx context.Context) ([]map[string]any, error) {
	supervisors, err := in.supervisorRecords(ctx)
	if err != nil {
		return nil, err
	}
	processes := processesByQueue(supervisors)
	waits, err := in.waitTimes(ctx)
	if err != nil {
		return nil, err
	}
	workload := []map[string]any{}
	for _, w := range waits {
		connection, name, _ := strings.Cut(w.queue, ":")
		total := processes[w.queue]
		var length int64
		var split []map[string]any
		var cumulative int64
		for _, q := range strings.Split(name, ",") {
			n := readyNow(ctx, connection, q)
			length += n
			if strings.Contains(name, ",") {
				cumulative += in.timeToClear(ctx, connection, q, total)
				split = append(split, map[string]any{"name": q, "length": n, "wait": cumulative})
			}
		}
		entry := map[string]any{"name": name, "length": length, "wait": w.seconds, "processes": total, "split_queues": nil}
		if split != nil {
			entry["split_queues"] = split
		}
		workload = append(workload, entry)
	}
	slices.SortStableFunc(workload, func(a, b map[string]any) int {
		return strings.Compare(a["name"].(string), b["name"].(string))
	})

	return workload, nil
}

func asString(v any) string {
	s, _ := v.(string)

	return s
}
