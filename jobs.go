package horizon

import (
	"context"
	"encoding/json/v2"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"go.laravel.com/date"
)

// The sorted sets that list jobs, newest first: each job's score is the
// negated time it was added.
const (
	recentJobs       = "recent_jobs"
	pendingJobs      = "pending_jobs"
	completedJobs    = "completed_jobs"
	silencedJobs     = "silenced_jobs"
	failedJobs       = "failed_jobs"
	recentFailedJobs = "recent_failed_jobs"
	monitoredJobs    = "monitored_jobs"
)

// Job statuses, as a job's record holds them.
const (
	statusPending   = "pending"
	statusReserved  = "reserved"
	statusCompleted = "completed"
	statusFailed    = "failed"
)

// jobFields are the fields of a job's record that the dashboard reads.
var jobFields = []string{
	"id", "connection", "queue", "name", "status", "payload",
	"exception", "context", "failed_at", "completed_at", "retried_by",
	"reserved_at", "delay",
}

// record is a job's record, as the dashboard reads it: each of jobFields,
// as a string or nil, and its index in the list it came from.
type record map[string]any

// jobsPerPage is how many jobs each page of a list holds.
const jobsPerPage = 50

// expiry returns how long a list keeps its jobs.
func (in *instance) expiry(list string) time.Duration {
	switch list {
	case failedJobs:
		return in.cfg.trim.Failed
	case recentFailedJobs:
		return in.cfg.trim.RecentFailed
	case pendingJobs:
		return in.cfg.trim.Pending
	case completedJobs, silencedJobs:
		return in.cfg.trim.Completed
	case monitoredJobs:
		return in.cfg.trim.Monitored
	}

	return in.cfg.trim.Recent
}

// listed returns a page of the jobs of list, starting after the index
// after, or at the start for -1.
func (in *instance) listed(ctx context.Context, list string, after int) ([]record, error) {
	s := in.store(ctx)
	ids, err := s.client.ZRange(ctx, s.key(list), int64(after+1), int64(after+jobsPerPage)).Result()
	if err != nil {
		return nil, err
	}

	return in.records(ctx, ids, after+1)
}

// count returns how many jobs of list were added within its expiry.
func (in *instance) count(ctx context.Context, list string) (int64, error) {
	s := in.store(ctx)
	cutoff := -float64(date.Now(ctx).Add(-in.expiry(list)).Unix())

	return s.client.ZCount(ctx, s.key(list), "-inf", strconv.FormatFloat(cutoff, 'f', -1, 64)).Result()
}

// records returns the records of the jobs with ids, leaving out the ones
// that have expired, indexed from indexFrom.
func (in *instance) records(ctx context.Context, ids []string, indexFrom int) ([]record, error) {
	s := in.store(ctx)
	pipe := s.client.Pipeline()
	cmds := make([]*goredis.SliceCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HMGet(ctx, s.key(id), jobFields...)
	}
	if len(ids) > 0 {
		if _, err := pipe.Exec(ctx); err != nil && !missing(err) {
			return nil, err
		}
	}

	records := []record{}
	for _, cmd := range cmds {
		values, err := cmd.Result()
		if err != nil || len(values) == 0 || values[0] == nil {
			continue
		}
		r := record{}
		for i, field := range jobFields {
			r[field] = values[i]
		}
		r["index"] = indexFrom
		indexFrom++
		records = append(records, r)
	}

	return records, nil
}

// reference adds the job to list, as its newest job.
func (s store) reference(ctx context.Context, pipe goredis.Pipeliner, list, id string) {
	pipe.ZAdd(ctx, s.key(list), goredis.Z{Score: -microtime(ctx), Member: id})
}

// pushed records a job that was pushed onto connection's queue.
func (in *instance) pushed(ctx context.Context, connection, queue string, p *payload, delay time.Duration) error {
	s := in.store(ctx)
	id, now := p.id(), microtimeString(ctx)
	pipe := s.client.TxPipeline()
	s.reference(ctx, pipe, recentJobs, id)
	s.reference(ctx, pipe, pendingJobs, id)
	fields := map[string]any{
		"id": id, "connection": connection, "queue": queue, "name": p.name(),
		"status": statusPending, "payload": string(p.encode()), "created_at": now, "updated_at": now,
	}
	if delay > 0 {
		fields["delay"] = int64(delay / time.Second)
	}
	pipe.HSet(ctx, s.key(id), fields)
	pipe.Expire(ctx, s.key(id), in.cfg.trim.Pending+delay)
	if monitored, err := in.monitored(ctx, p.tags()); err != nil {
		return err
	} else {
		in.addTags(ctx, pipe, s, id, monitored, 0)
	}
	_, err := pipe.Exec(ctx)

	return err
}

// reserved records that a worker took the job.
func (in *instance) reserved(ctx context.Context, p *payload) error {
	s := in.store(ctx)
	now := microtimeString(ctx)

	return s.client.HSet(ctx, s.key(p.id()), "status", statusReserved, "updated_at", now, "reserved_at", now).Err()
}

// released records that a job went back onto its queue for delay.
func (in *instance) released(ctx context.Context, p *payload, delay time.Duration) error {
	s := in.store(ctx)

	return s.client.HSet(ctx, s.key(p.id()), "status", statusPending, "updated_at", microtimeString(ctx), "delay", int64(delay/time.Second)).Err()
}

// completed records a job that finished without failing: in the silenced
// jobs when it's silenced, or else in the completed jobs.
func (in *instance) completed(ctx context.Context, p *payload) error {
	if p.retryOf() != "" {
		if err := in.updateRetry(ctx, p, statusCompleted); err != nil {
			return err
		}
	}
	s := in.store(ctx)
	id := p.id()
	list := completedJobs
	if p.silenced() {
		list = silencedJobs
	}
	pipe := s.client.TxPipeline()
	s.reference(ctx, pipe, list, id)
	pipe.ZRem(ctx, s.key(pendingJobs), id)
	pipe.HSet(ctx, s.key(id), "status", statusCompleted, "completed_at", microtimeString(ctx))
	pipe.Expire(ctx, s.key(id), in.cfg.trim.Completed)
	_, err := pipe.Exec(ctx)

	return err
}

// remember keeps a completed job that has a monitored tag for as long as
// monitored jobs are kept.
func (in *instance) remember(ctx context.Context, connection, queue string, p *payload) error {
	s := in.store(ctx)
	id := p.id()
	pipe := s.client.TxPipeline()
	s.reference(ctx, pipe, monitoredJobs, id)
	pipe.HSet(ctx, s.key(id), map[string]any{
		"id": id, "connection": connection, "queue": queue, "name": p.name(),
		"status": statusCompleted, "payload": string(p.encode()), "completed_at": microtimeString(ctx),
	})
	pipe.Expire(ctx, s.key(id), in.cfg.trim.Monitored)
	_, err := pipe.Exec(ctx)

	return err
}

// failedForGood records a job that failed for good with exception.
func (in *instance) failedForGood(ctx context.Context, connection, queue string, p *payload, exception string) error {
	if p.retryOf() != "" {
		if err := in.updateRetry(ctx, p, statusFailed); err != nil {
			return err
		}
	}
	s := in.store(ctx)
	id := p.id()
	pipe := s.client.TxPipeline()
	s.reference(ctx, pipe, failedJobs, id)
	s.reference(ctx, pipe, recentFailedJobs, id)
	pipe.ZRem(ctx, s.key(pendingJobs), id)
	pipe.ZRem(ctx, s.key(completedJobs), id)
	pipe.ZRem(ctx, s.key(silencedJobs), id)
	pipe.HSet(ctx, s.key(id), map[string]any{
		"id": id, "connection": connection, "queue": queue, "name": p.name(),
		"status": statusFailed, "payload": string(p.encode()), "exception": exception,
		"failed_at": microtimeString(ctx),
	})
	pipe.Expire(ctx, s.key(id), in.cfg.trim.Failed)
	failed := make([]string, len(p.tags()))
	for i, tag := range p.tags() {
		failed[i] = "failed:" + tag
	}
	in.addTags(ctx, pipe, s, id, failed, in.cfg.trim.Failed)
	_, err := pipe.Exec(ctx)

	return err
}

// retry is one retry of a failed job, as its record's retried_by lists it.
type retry struct {
	ID        string `json:"id"`
	Status    string `json:"status"`
	RetriedAt int64  `json:"retried_at"`
}

// storeRetry records on the failed job id that retryID retries it.
func (in *instance) storeRetry(ctx context.Context, id, retryID string) error {
	s := in.store(ctx)
	retries, err := in.retries(ctx, id)
	if err != nil {
		return err
	}
	retries = append(retries, retry{ID: retryID, Status: statusPending, RetriedAt: unix(ctx)})
	encoded, err := json.Marshal(retries)
	if err != nil {
		return err
	}

	return s.client.HSet(ctx, s.key(id), "retried_by", string(encoded)).Err()
}

// updateRetry records the status of a retry on the job it retried.
func (in *instance) updateRetry(ctx context.Context, p *payload, status string) error {
	s := in.store(ctx)
	retries, err := in.retries(ctx, p.retryOf())
	if err != nil || len(retries) == 0 {
		return err
	}
	for i := range retries {
		if retries[i].ID == p.id() {
			retries[i].Status = status
		}
	}
	encoded, err := json.Marshal(retries)
	if err != nil {
		return err
	}

	return s.client.HSet(ctx, s.key(p.retryOf()), "retried_by", string(encoded)).Err()
}

func (in *instance) retries(ctx context.Context, id string) ([]retry, error) {
	s := in.store(ctx)
	raw, err := s.client.HGet(ctx, s.key(id), "retried_by").Result()
	if missing(err) || raw == "" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var retries []retry
	_ = json.Unmarshal([]byte(raw), &retries)

	return retries, nil
}

// storedPayload returns the payload in the record of the job id, or false
// when there's no record.
func (in *instance) storedPayload(ctx context.Context, id string) (*payload, bool, error) {
	s := in.store(ctx)
	raw, err := s.client.HGet(ctx, s.key(id), "payload").Result()
	if missing(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	p, ok := parsePayload([]byte(raw))

	return p, ok, nil
}

// findFailed returns the record of the failed job id, or nil when there's
// no failed job with that ID.
func (in *instance) findFailed(ctx context.Context, id string) (record, error) {
	records, err := in.records(ctx, []string{id}, 0)
	if err != nil || len(records) == 0 || records[0]["status"] != statusFailed {
		return nil, err
	}

	return records[0], nil
}

// deleteFailed deletes the failed job id, and reports whether there was
// one.
func (in *instance) deleteFailed(ctx context.Context, id string) (bool, error) {
	s := in.store(ctx)
	removed, err := s.client.ZRem(ctx, s.key(failedJobs), id).Result()
	if err != nil || removed != 1 {
		return false, err
	}

	return true, s.client.Del(ctx, s.key(id)).Err()
}

// deleteMonitored lets the records of the jobs with ids expire in a week.
func (in *instance) deleteMonitored(ctx context.Context, ids []string) error {
	s := in.store(ctx)
	pipe := s.client.Pipeline()
	for _, id := range ids {
		pipe.Expire(ctx, s.key(id), 7*24*time.Hour)
	}
	_, err := pipe.Exec(ctx)

	return err
}

// trimRecent removes the jobs that have outlived their lists' expiries
// from the recent, pending, completed, and silenced lists.
func (in *instance) trimRecent(ctx context.Context) error {
	s := in.store(ctx)
	pipe := s.client.Pipeline()
	for _, list := range []string{recentJobs, recentFailedJobs, pendingJobs, completedJobs, silencedJobs} {
		in.trim(ctx, pipe, s, list)
	}
	_, err := pipe.Exec(ctx)

	return err
}

func (in *instance) trimList(ctx context.Context, list string) error {
	s := in.store(ctx)
	pipe := s.client.Pipeline()
	in.trim(ctx, pipe, s, list)
	_, err := pipe.Exec(ctx)

	return err
}

func (in *instance) trim(ctx context.Context, pipe goredis.Pipeliner, s store, list string) {
	cutoff := -float64(date.Now(ctx).Add(-in.expiry(list)).Unix())
	pipe.ZRemRangeByScore(ctx, s.key(list), strconv.FormatFloat(cutoff, 'f', -1, 64), "+inf")
}

// purgeScript deletes the records of the pending and reserved jobs of a
// queue, as Laravel's LuaScripts::purge.
var purgeScript = goredis.NewScript(`
local count = 0
local cursor = ARGV[3]
local scanner = redis.call('zscan', KEYS[1], cursor)
cursor = scanner[1]
for i = 1, #scanner[2], 2 do
	local jobid = scanner[2][i]
	local hashkey = ARGV[1] .. jobid
	local job = redis.call('hmget', hashkey, 'status', 'queue')
	if ((job[1] == 'reserved' or job[1] == 'pending') and job[2] == ARGV[2]) then
		redis.call('zrem', KEYS[1], jobid)
		redis.call('zrem', KEYS[2], jobid)
		redis.call('del', hashkey)
		count = count + 1
	end
end
return {count, cursor}
`)

// purge deletes the records of queue's pending and reserved jobs, and
// returns how many there were.
func (in *instance) purge(ctx context.Context, queue string) (int64, error) {
	s := in.store(ctx)
	var count int64
	cursor := "0"
	for {
		result, err := purgeScript.Run(ctx, s.client, s.keys(recentJobs, pendingJobs), s.prefix, queue, cursor).Slice()
		if err != nil {
			return count, err
		}
		n, _ := result[0].(int64)
		count += n
		cursor, _ = result[1].(string)
		if cursor == "0" || cursor == "" {
			return count, nil
		}
	}
}
