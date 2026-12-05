package horizon

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.laravel.com/event"
	"go.laravel.com/notification"
	"go.laravel.com/queue"
)

// jobProcessed records a job that the worker finished without failing,
// and its runtime in the metrics, as Laravel's MarkJobAsComplete and
// UpdateJobMetrics listeners do.
func (in *instance) jobProcessed(ctx context.Context, e queue.JobProcessed) error {
	if !in.manages(e.Job.Connection) {
		return nil
	}
	switch e.Outcome {
	case queue.Succeeded, queue.Deleted, queue.Debounced, queue.MissingModels:
	default:
		return nil
	}

	p, err := in.payloadOf(ctx, e.Job)
	if err != nil {
		return err
	}
	if err := in.completed(ctx, p); err != nil {
		return err
	}
	monitored, err := in.monitored(ctx, p.tags())
	if err != nil {
		return err
	}
	if len(monitored) > 0 {
		if err := in.remember(ctx, e.Job.Connection, e.Job.Queue, p); err != nil {
			return err
		}
	}
	if e.Outcome == queue.Succeeded || e.Outcome == queue.Deleted {
		if err := in.measure(ctx, p.name(), e.Job.Queue, float64(e.Duration)/float64(time.Millisecond)); err != nil {
			return err
		}
	}

	return event.Dispatch(ctx, JobCompleted{
		Connection: e.Job.Connection, Queue: e.Job.Queue, ID: p.id(), Name: p.name(),
		Runtime: e.Duration, Silenced: p.silenced(),
	})
}

// jobFailed records a job that failed for good, and tags it with
// "failed:" before each of its tags, as Laravel's MarkJobAsFailed and
// StoreTagsForFailedJob listeners do.
func (in *instance) jobFailed(ctx context.Context, e queue.JobFailed) error {
	if !in.manages(e.Job.Connection) {
		return nil
	}
	p, err := in.payloadOf(ctx, e.Job)
	if err != nil {
		return err
	}
	p.set("attempts", e.Job.Attempt)
	if err := in.failedForGood(ctx, e.Job.Connection, e.Job.Queue, p, exception(e.Err)); err != nil {
		return err
	}

	return event.Dispatch(ctx, JobFailed{Connection: e.Job.Connection, Queue: e.Job.Queue, ID: p.id(), Name: p.name(), Err: e.Err})
}

// payloadOf returns the payload that Horizon recorded for job, or one made
// from what the event knows when its record has expired.
func (in *instance) payloadOf(ctx context.Context, job queue.JobInfo) (*payload, error) {
	p, ok, err := in.storedPayload(ctx, string(job.ID))
	if err != nil || ok {
		return p, err
	}
	p = &payload{fields: map[string]jsontext.Value{}}
	p.set("id", string(job.ID))
	p.set("job", job.Name)
	p.set("displayName", job.Name)
	p.set("tags", []string{})
	p.set("pushedAt", microtimeString(ctx))

	return p, nil
}

// exception is err as the failed job's page shows it, with the stack of a
// job that panicked.
func exception(err error) string {
	if panicked, ok := errors.AsType[*queue.PanicError](err); ok {
		return fmt.Sprintf("%s\n%s", err.Error(), panicked.Stack)
	}

	return err.Error()
}

// sendLongWaitNotification sends a LongWaitDetected notification to
// Config.Notify, at most once every five minutes for each queue, as
// Laravel's SendNotification listener does.
func (in *instance) sendLongWaitNotification(ctx context.Context, e LongWaitDetected) error {
	if len(in.cfg.Notify) == 0 {
		return nil
	}
	n := longWait(e, in.cfg.Name)
	signature := "notification:" + n.signature()
	free, err := in.store(ctx).lock(ctx, signature, 5*time.Minute)
	if err != nil || !free {
		return err
	}
	if err := notification.Send(ctx, n, in.cfg.Notify); err != nil {
		slog.ErrorContext(ctx, "horizon couldn't send a long wait notification: "+err.Error())
		return err
	}

	return nil
}
