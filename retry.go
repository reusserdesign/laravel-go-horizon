package horizon

import (
	"context"
	"fmt"

	"go.laravel.com/queue"
)

// retry pushes the failed job id again, as a new job whose payload's
// retry_of names it, and records the retry on the failed job, as
// Laravel's RetryFailedJob job does. Its dispatch time starts again, so a
// RetryFor window starts again, and it leaves the failed jobs table, as
// queue:retry does. A job that isn't a failed job is left alone.
func (in *instance) retry(ctx context.Context, id string) error {
	job, err := in.findFailed(ctx, id)
	if err != nil || job == nil {
		return err
	}
	p, ok := parsePayload([]byte(asString(job["payload"])))
	if !ok {
		return fmt.Errorf("horizon: the failed job %s has a payload that can't be read", id)
	}
	connection, name := asString(job["connection"]), asString(job["queue"])
	d, ok := in.drivers[connection]
	if !ok {
		return fmt.Errorf("horizon: the failed job %s ran on the queue connection %s, which Horizon doesn't record anymore", id, connection)
	}

	retryID := queue.NewID()
	p.set("id", retryID)
	p.set("retry_of", id)
	p.set("dispatched_at", unix(ctx))
	delete(p.fields, "attempts")
	if err := d.Push(ctx, name, p.encode(), 0); err != nil {
		return err
	}
	if err := in.storeRetry(ctx, id, retryID); err != nil {
		return err
	}
	if failed := queue.From(ctx).Failed(); failed != nil {
		if _, err := failed.Forget(ctx, queue.JobID(id)); err != nil {
			return err
		}
	}

	return nil
}
