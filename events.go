package horizon

import "time"

// Horizon dispatches these events with event.Dispatch. Listen for them with
// laravel.Listen:
//
//	laravel.Listen(func(ctx context.Context, e horizon.LongWaitDetected) error {
//		slog.WarnContext(ctx, "long wait", "queue", e.Queue, "seconds", e.Seconds)
//		return nil
//	})

// JobPushed is dispatched when a job is pushed onto a queue that Horizon
// records.
type JobPushed struct {
	Connection, Queue string
	// ID and Name are the job's ID and name.
	ID, Name string
	Tags     []string
	// Delay is how long the job waits before it may run.
	Delay time.Duration
}

// JobReserved is dispatched when a worker takes a job.
type JobReserved struct {
	Connection, Queue string
	ID, Name          string
}

// JobReleased is dispatched when a job goes back onto its queue, to run
// again after Delay.
type JobReleased struct {
	Connection, Queue string
	ID, Name          string
	Delay             time.Duration
}

// JobCompleted is dispatched once Horizon records a job that finished
// without failing.
type JobCompleted struct {
	Connection, Queue string
	ID, Name          string
	// Runtime is how long the attempt took.
	Runtime time.Duration
	// Silenced reports whether the dashboard lists the job as silenced.
	Silenced bool
}

// JobFailed is dispatched once Horizon records a job that failed for good.
type JobFailed struct {
	Connection, Queue string
	ID, Name          string
	Err               error
}

// LongWaitDetected is dispatched when the jobs on a queue wait longer than
// its threshold in Config.Waits. Config.Notify sends a notification of it.
type LongWaitDetected struct {
	Connection, Queue string
	// Seconds is how long the queue takes to clear.
	Seconds int64
}

// MasterSupervisorDeployed is dispatched when a master supervisor starts
// its environment's supervisors.
type MasterSupervisorDeployed struct {
	Master, Environment string
}

// MasterSupervisorLooped is dispatched after each loop of a master
// supervisor, once a second.
type MasterSupervisorLooped struct {
	Master string
}

// SupervisorLooped is dispatched after each loop of a supervisor.
type SupervisorLooped struct {
	Supervisor string
}
