package horizon

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"go.laravel.com/event"
	"go.laravel.com/queue"
	"go.laravel.com/queue/redisqueue"
	"go.laravel.com/redis"
)

// driver is Horizon's driver for a queue connection whose driver is redis,
// as Laravel's Horizon replaces the Redis queue connector. It keeps jobs
// exactly as the framework's Redis driver does, under the same keys, so
// queue:work, queue:clear, and queue sizes keep working, and it records
// each job in Horizon as it's pushed, reserved, and released.
//
// Recording never fails a dispatch: if Horizon can't write its record, it
// logs a warning, and the job stays queued.
type driver struct {
	in *instance
	// connection is the queue connection's name, and redis the name of its
	// Redis connection.
	connection, redis string
	blockFor          time.Duration
}

var (
	_ queue.Driver     = (*driver)(nil)
	_ queue.BulkPusher = (*driver)(nil)
	_ queue.Sizer      = (*driver)(nil)
)

// inner returns the framework's Redis driver for the application that ctx
// carries.
func (d *driver) inner(ctx context.Context) *redisqueue.Driver {
	return redisqueue.New(redis.Connection(ctx, d.redis), d.blockFor)
}

// Push prepares the job's payload, pushes it, and records it as pending.
func (d *driver) Push(ctx context.Context, name string, raw []byte, delay time.Duration) error {
	p, ok := parsePayload(raw)
	if ok {
		d.in.prepare(ctx, p)
		raw = p.encode()
	}
	if err := d.inner(ctx).Push(ctx, name, raw, delay); err != nil {
		return err
	}
	if ok {
		d.record(ctx, "pushed", d.in.pushed(ctx, d.connection, name, p, delay))
		d.dispatch(ctx, JobPushed{Connection: d.connection, Queue: name, ID: p.id(), Name: p.name(), Tags: p.tags(), Delay: delay})
	}

	return nil
}

// PushBulk prepares each payload, pushes them, and records them as
// pending.
func (d *driver) PushBulk(ctx context.Context, name string, raws [][]byte) error {
	prepared := make([]*payload, len(raws))
	out := make([][]byte, len(raws))
	for i, raw := range raws {
		out[i] = raw
		if p, ok := parsePayload(raw); ok {
			d.in.prepare(ctx, p)
			prepared[i], out[i] = p, p.encode()
		}
	}
	if err := d.inner(ctx).PushBulk(ctx, name, out); err != nil {
		return err
	}
	for _, p := range prepared {
		if p != nil {
			d.record(ctx, "pushed", d.in.pushed(ctx, d.connection, name, p, 0))
			d.dispatch(ctx, JobPushed{Connection: d.connection, Queue: name, ID: p.id(), Name: p.name(), Tags: p.tags()})
		}
	}

	return nil
}

// Reserve takes the next job and records it as reserved.
func (d *driver) Reserve(ctx context.Context, queues []string) (queue.Reserved, error) {
	job, err := d.inner(ctx).Reserve(ctx, queues)
	if job == nil || err != nil {
		return job, err
	}
	p, ok := parsePayload(job.Payload())
	if !ok {
		return job, nil
	}
	d.record(ctx, "reserved", d.in.reserved(ctx, p))
	d.dispatch(ctx, JobReserved{Connection: d.connection, Queue: job.Queue(), ID: p.id(), Name: p.name()})

	return &reserved{Reserved: job, driver: d, payload: p}, nil
}

// Clear deletes the queue's jobs and Horizon's records of its pending and
// reserved jobs.
func (d *driver) Clear(ctx context.Context, name string) (int64, error) {
	cleared, err := d.inner(ctx).Clear(ctx, name)
	if err != nil {
		return cleared, err
	}
	_, err = d.in.purge(ctx, name)
	d.record(ctx, "purged", err)

	return cleared, nil
}

// Sizes returns the queue's job counts.
func (d *driver) Sizes(ctx context.Context, name string) (queue.Sizes, error) {
	return d.inner(ctx).Sizes(ctx, name)
}

// record logs a warning when Horizon couldn't record what happened to a
// job.
func (d *driver) record(ctx context.Context, what string, err error) {
	if err != nil {
		slog.WarnContext(ctx, "horizon couldn't record a job it "+what+": "+err.Error(), "connection", d.connection)
	}
}

func (d *driver) dispatch(ctx context.Context, e any) {
	if err := event.Dispatch(ctx, e); err != nil {
		slog.WarnContext(ctx, "a listener of a horizon event failed: "+err.Error())
	}
}

// reserved is a job that a worker took, which records its release.
type reserved struct {
	queue.Reserved
	driver  *driver
	payload *payload
}

// Release returns the job to its queue, and records it as pending.
func (r *reserved) Release(ctx context.Context, delay time.Duration) (bool, error) {
	held, err := r.Reserved.Release(ctx, delay)
	if held && err == nil {
		r.driver.record(ctx, "released", r.driver.in.released(ctx, r.payload, delay))
		r.driver.dispatch(ctx, JobReleased{Connection: r.driver.connection, Queue: r.Queue(), ID: r.payload.id(), Name: r.payload.name(), Delay: delay})
	}

	return held, err
}

func itoa(n int64) string {
	return strconv.FormatInt(n, 10)
}
