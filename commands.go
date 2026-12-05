package horizon

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/queue"
)

func commands() []laravel.Command {
	return []laravel.Command{
		&horizonCommand{},
		&statusCommand{},
		&signalCommand{name: "horizon:pause", description: "Pause the master supervisor", command: "pause", doing: "Pausing"},
		&signalCommand{name: "horizon:continue", description: "Instruct the master supervisor to continue processing jobs", command: "continue", doing: "Continuing"},
		&supervisorSignalCommand{name: "horizon:pause-supervisor", description: "Pause a supervisor", command: "pause"},
		&supervisorSignalCommand{name: "horizon:continue-supervisor", description: "Instruct the supervisor to continue processing jobs", command: "continue"},
		&terminateCommand{},
		&listCommand{},
		&supervisorsCommand{},
		&supervisorStatusCommand{},
		&clearCommand{},
		&clearMetricsCommand{},
		&snapshotCommand{},
		&forgetCommand{},
	}
}

// horizonCommand runs a master supervisor in the foreground.
type horizonCommand struct {
	environment string
}

func (*horizonCommand) Name() string        { return "horizon" }
func (*horizonCommand) Description() string { return "Start a master supervisor in the foreground" }
func (*horizonCommand) LongRunning() bool   { return true }
func (*horizonCommand) WithTicks() bool     { return true }

func (h *horizonCommand) Flags(flags *flag.FlagSet) {
	flags.StringVar(&h.environment, "environment", "", "The `environment` whose supervisors to start; omit it for HORIZON_ENV or APP_ENV")
}

func (h *horizonCommand) Run(ctx context.Context, c *console.Console) error {
	in := from(ctx)
	m := in.newMaster(in.environment(h.environment))
	var printing sync.Mutex
	if err := m.deploy(ctx, func(p queue.Processed) {
		printing.Lock()
		defer printing.Unlock()
		printProcessed(c, p)
	}); err != nil {
		return err
	}
	if len(m.supervisors) == 0 {
		return fmt.Errorf("horizon has no supervisors in the `%s` environment: return some from Config.Supervisors", m.environment)
	}
	c.Success("Horizon started successfully.")

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	m.loop(ctx)
	for !m.terminating {
		select {
		case <-ctx.Done():
			m.terminating = true
		case s := <-c.Signals:
			switch signalAction(s) {
			case "pause":
				m.pause()
			case "continue":
				m.resume()
			default:
				m.terminating = true
			}
		case <-ticker.C:
			m.loop(ctx)
		}
	}
	printing.Lock()
	c.Info("Shutting down.")
	printing.Unlock()
	m.terminate(context.WithoutCancel(ctx))

	return nil
}

// printProcessed prints a job that a worker ran, as queue:work does.
func printProcessed(c *console.Console, p queue.Processed) {
	if c.Verbosity == console.Quiet {
		return
	}
	line := strings.TrimPrefix(p.Name, "app/")
	if p.Outcome != queue.Succeeded {
		line += " " + p.Outcome.String()
	}
	line += "  " + p.Duration.Round(100*time.Microsecond).String()
	if p.Err != nil {
		line += "\n" + p.Err.Error()
	}
	switch p.Outcome {
	case queue.Succeeded:
		c.Success(line)
	case queue.Retrying:
		c.Warn(line)
	case queue.Failed:
		c.Error(line)
	default:
		c.Info(line)
	}
}

// statusCommand reports whether Horizon runs, exiting with 0 when it runs,
// 1 when it's paused, and 2 when it's inactive.
type statusCommand struct{}

func (*statusCommand) Name() string        { return "horizon:status" }
func (*statusCommand) Description() string { return "Get the current status of Horizon" }

func (*statusCommand) Run(ctx context.Context, c *console.Console) error {
	masters, err := from(ctx).masterRecords(ctx)
	switch {
	case err != nil:
		return err
	case len(masters) == 0:
		c.Error("Horizon is inactive.")
		return console.Exit(2)
	case slices.ContainsFunc(masters, func(m masterRecord) bool { return m.Status == "paused" }):
		c.Warn("Horizon is paused.")
		return console.Exit(1)
	}
	c.Success("Horizon is running.")

	return nil
}

// localMasters returns the master supervisors running on this machine.
func (in *instance) localMasters(ctx context.Context) ([]masterRecord, error) {
	masters, err := in.masterRecords(ctx)
	prefix := in.basename() + "-"

	return slices.DeleteFunc(masters, func(m masterRecord) bool { return !strings.HasPrefix(m.Name, prefix) }), err
}

// signalCommand sends a command to this machine's master supervisors.
type signalCommand struct {
	name, description, command, doing string
}

func (s *signalCommand) Name() string        { return s.name }
func (s *signalCommand) Description() string { return s.description }

func (s *signalCommand) Run(ctx context.Context, c *console.Console) error {
	in := from(ctx)
	masters, err := in.localMasters(ctx)
	if err != nil {
		return err
	}
	if len(masters) == 0 {
		c.Info("No master supervisors are running on this machine.")
		return nil
	}
	for _, m := range masters {
		if err := in.pushCommand(ctx, m.Name, command{Command: s.command}); err != nil {
			return err
		}
		c.Successf("%s %s.", s.doing, m.Name)
	}

	return nil
}

// supervisorSignalCommand sends a command to one supervisor.
type supervisorSignalCommand struct {
	name, description, command string
}

func (s *supervisorSignalCommand) Name() string        { return s.name }
func (s *supervisorSignalCommand) Description() string { return s.description }

func (*supervisorSignalCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "NAME", Description: "The supervisor's name, such as host-abcd:supervisor-1", Required: true}}
}

func (s *supervisorSignalCommand) Run(ctx context.Context, c *console.Console) error {
	in := from(ctx)
	found, err := in.findSupervisors(ctx, []string{c.Args[0]})
	if err != nil {
		return err
	}
	if len(found) == 0 {
		return fmt.Errorf("no supervisor is named `%s`", c.Args[0])
	}
	if err := in.pushCommand(ctx, found[0].Name, command{Command: s.command}); err != nil {
		return err
	}
	c.Successf("Sent `%s` to %s.", s.command, found[0].Name)

	return nil
}

// terminateCommand stops this machine's master supervisors after their
// running jobs, so their process supervisor starts them again with the new
// release.
type terminateCommand struct {
	wait bool
}

func (*terminateCommand) Name() string { return "horizon:terminate" }
func (*terminateCommand) Description() string {
	return "Terminate the master supervisor so it can be restarted"
}

func (t *terminateCommand) Flags(flags *flag.FlagSet) {
	flags.BoolVar(&t.wait, "wait", false, "Wait for the master supervisors to finish their running jobs")
}

func (t *terminateCommand) Run(ctx context.Context, c *console.Console) error {
	in := from(ctx)
	masters, err := in.localMasters(ctx)
	if err != nil {
		return err
	}
	if len(masters) == 0 {
		c.Info("No processes to terminate.")
		return nil
	}
	for _, m := range masters {
		if err := in.pushCommand(ctx, m.Name, command{Command: "terminate"}); err != nil {
			return err
		}
		c.Successf("Terminating %s.", m.Name)
	}
	for t.wait {
		left, err := in.localMasters(ctx)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(left, func(l masterRecord) bool {
			return slices.ContainsFunc(masters, func(m masterRecord) bool { return m.Name == l.Name })
		}) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}

	return nil
}

// listCommand lists the master supervisors.
type listCommand struct{}

func (*listCommand) Name() string        { return "horizon:list" }
func (*listCommand) Description() string { return "List all of the deployed machines" }

func (*listCommand) Run(ctx context.Context, c *console.Console) error {
	masters, err := from(ctx).masterRecords(ctx)
	if err != nil {
		return err
	}
	if len(masters) == 0 {
		c.Info("No machines are running.")
		return nil
	}
	rows := make([][]string, len(masters))
	for i, m := range masters {
		rows[i] = []string{m.Name, m.PID, strings.Join(m.Supervisors, ", "), m.Status}
	}
	c.Table([]string{"Name", "PID", "Supervisors", "Status"}, rows)

	return nil
}

// supervisorsCommand lists the supervisors.
type supervisorsCommand struct{}

func (*supervisorsCommand) Name() string        { return "horizon:supervisors" }
func (*supervisorsCommand) Description() string { return "List all of the supervisors" }

func (*supervisorsCommand) Run(ctx context.Context, c *console.Console) error {
	supervisors, err := from(ctx).supervisorRecords(ctx)
	if err != nil {
		return err
	}
	if len(supervisors) == 0 {
		c.Info("No supervisors are running.")
		return nil
	}
	rows := make([][]string, len(supervisors))
	for i, s := range supervisors {
		var workers []string
		for _, q := range slices.Sorted(maps.Keys(s.Processes)) {
			workers = append(workers, fmt.Sprintf("%s (%d)", q, s.Processes[q]))
		}
		balance, _ := s.Options["balance"].(string)
		rows[i] = []string{s.Name, s.PID, s.Status, strings.Join(workers, ", "), cmp.Or(balance, "off")}
	}
	c.Table([]string{"Name", "PID", "Status", "Workers", "Balancing"}, rows)

	return nil
}

// supervisorStatusCommand shows one supervisor's status.
type supervisorStatusCommand struct{}

func (*supervisorStatusCommand) Name() string        { return "horizon:supervisor-status" }
func (*supervisorStatusCommand) Description() string { return "Show the status for a given supervisor" }

func (*supervisorStatusCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "NAME", Description: "The supervisor's name", Required: true}}
}

func (*supervisorStatusCommand) Run(ctx context.Context, c *console.Console) error {
	found, err := from(ctx).findSupervisors(ctx, []string{c.Args[0]})
	if err != nil {
		return err
	}
	if len(found) == 0 {
		return fmt.Errorf("no supervisor is named `%s`", c.Args[0])
	}
	c.Infof("%s is %s.", found[0].Name, found[0].Status)

	return nil
}

// clearCommand deletes the jobs on a queue, and Horizon's records of them.
type clearCommand struct {
	queue string
}

func (*clearCommand) Name() string { return "horizon:clear" }
func (*clearCommand) Description() string {
	return "Delete all of the jobs from the specified queue"
}

func (*clearCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "CONNECTION", Description: "The connection; omit it for the default connection"}}
}

func (cl *clearCommand) Flags(flags *flag.FlagSet) {
	flags.StringVar(&cl.queue, "queue", "", "The `queue` to clear; omit it for the connection's queue")
}

func (cl *clearCommand) Run(ctx context.Context, c *console.Console) error {
	in := from(ctx)
	q := queue.From(ctx)
	connection := q.DefaultConnection()
	if len(c.Args) > 0 {
		connection = c.Args[0]
	}
	if !in.manages(connection) {
		return fmt.Errorf("horizon:clear clears the queues of connections with the redis driver, and `%s` isn't one", connection)
	}
	name := cmp.Or(cl.queue, in.defaultQueue(connection))
	cleared, err := q.Clear(ctx, connection, name)
	if err != nil {
		return err
	}
	c.Successf("Cleared %d jobs from the `%s` queue.", cleared, name)

	return nil
}

// clearMetricsCommand deletes the metrics.
type clearMetricsCommand struct{}

func (*clearMetricsCommand) Name() string        { return "horizon:clear-metrics" }
func (*clearMetricsCommand) Description() string { return "Delete metrics for all jobs and queues" }

func (*clearMetricsCommand) Run(ctx context.Context, c *console.Console) error {
	if err := from(ctx).clearMetrics(ctx); err != nil {
		return err
	}
	c.Success("Metrics cleared successfully.")

	return nil
}

// snapshotCommand stores a snapshot of the metrics. Schedule it every five
// minutes.
type snapshotCommand struct{}

func (*snapshotCommand) Name() string        { return "horizon:snapshot" }
func (*snapshotCommand) Description() string { return "Store a snapshot of the queue metrics" }

func (*snapshotCommand) Run(ctx context.Context, c *console.Console) error {
	in := from(ctx)
	free, err := in.store(ctx).lock(ctx, "metrics:snapshot", 270*time.Second)
	if err != nil {
		return err
	}
	if !free {
		c.Info("A snapshot was taken in the last few minutes.")
		return nil
	}
	if err := in.takeSnapshot(ctx); err != nil {
		return err
	}
	c.Success("Metrics snapshot stored successfully.")

	return nil
}

// forgetCommand deletes failed jobs from Horizon and the failed jobs table.
type forgetCommand struct {
	all bool
}

func (*forgetCommand) Name() string        { return "horizon:forget" }
func (*forgetCommand) Description() string { return "Delete a failed queue job" }

func (*forgetCommand) Arguments() []laravel.Argument {
	return []laravel.Argument{{Name: "ID", Description: "The ID of the failed job"}}
}

func (f *forgetCommand) Flags(flags *flag.FlagSet) {
	flags.BoolVar(&f.all, "all", false, "Delete all failed jobs")
}

func (f *forgetCommand) Run(ctx context.Context, c *console.Console) error {
	in := from(ctx)
	switch {
	case f.all && len(c.Args) > 0:
		return console.Usagef("give an ID or `--all`, not both")
	case f.all:
		deleted := 0
		for {
			jobs, err := in.listed(ctx, failedJobs, -1)
			if err != nil {
				return err
			}
			if len(jobs) == 0 {
				break
			}
			for _, job := range jobs {
				id := asString(job["id"])
				if err := in.forget(ctx, id); err != nil {
					return err
				}
				deleted++
			}
		}
		if deleted == 0 {
			c.Info("No failed jobs detected.")
		} else {
			c.Successf("%d failed jobs deleted successfully!", deleted)
		}

		return nil
	case len(c.Args) == 0:
		return console.Usagef("missing required argument `<ID>`, or `--all`")
	}

	found, err := in.findFailed(ctx, c.Args[0])
	if err != nil {
		return err
	}
	if found == nil {
		return fmt.Errorf("no failed job matches the ID `%s`", c.Args[0])
	}
	if err := in.forget(ctx, c.Args[0]); err != nil {
		return err
	}
	c.Success("Failed job deleted successfully!")

	return nil
}

// forget deletes the failed job id from Horizon, and from the failed jobs
// table.
func (in *instance) forget(ctx context.Context, id string) error {
	if _, err := in.deleteFailed(ctx, id); err != nil {
		return err
	}
	if failed := queue.From(ctx).Failed(); failed != nil {
		if _, err := failed.Forget(ctx, queue.JobID(id)); err != nil {
			return err
		}
	}

	return nil
}
