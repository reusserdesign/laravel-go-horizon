package horizon

import (
	"context"
	"encoding/json/v2"
	"log/slog"
	"os"
	"slices"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/event"
	"go.laravel.com/queue"
	"go.laravel.com/str"
)

// restartKey is the framework's cache key for queue:restart.
const restartKey = "laravel:queue-restart"

// command is an instruction to a master supervisor or a supervisor, which
// the horizon:* commands queue in Redis under "commands:{name}", and the
// master supervisor reads once a second.
type command struct {
	Command string `json:"command"`
	Scale   int    `json:"scale,omitempty"`
}

// pushCommand queues c for the master supervisor or supervisor name.
func (in *instance) pushCommand(ctx context.Context, name string, c command) error {
	encoded, err := json.Marshal(c)
	if err != nil {
		return err
	}
	s := in.store(ctx)

	return s.client.RPush(ctx, s.key("commands:"+name), string(encoded)).Err()
}

// pendingCommands takes the commands queued for name.
func (in *instance) pendingCommands(ctx context.Context, name string) []command {
	s := in.store(ctx)
	tx := s.client.TxPipeline()
	listed := tx.LRange(ctx, s.key("commands:"+name), 0, -1)
	tx.Del(ctx, s.key("commands:"+name))
	if _, err := tx.Exec(ctx); err != nil {
		if !missing(err) {
			slog.WarnContext(ctx, "horizon couldn't read its commands: "+err.Error(), "name", name)
		}
		return nil
	}
	var commands []command
	for _, raw := range listed.Val() {
		var c command
		if json.Unmarshal([]byte(raw), &c) == nil {
			commands = append(commands, c)
		}
	}

	return commands
}

// master is a master supervisor: it runs the supervisors of one
// environment on this machine, as Laravel's MasterSupervisor does.
type master struct {
	in          *instance
	name        string
	environment string
	supervisors []*supervisor
	working     bool
	terminating bool
	// restartedAt is queue:restart's signal when the master started.
	restartedAt string
	// last are when the trims last ran, and when the wait times were last
	// checked.
	lastTrimmedRecent, lastTrimmedFailed, lastTrimmedMonitored, lastMonitored time.Time
}

// newMaster returns a master supervisor named after this machine.
func (in *instance) newMaster(environment string) *master {
	return &master{
		in:          in,
		name:        in.basename() + "-" + str.Random(4),
		environment: environment,
		working:     true,
	}
}

// deploy starts the supervisors of the master's environment.
func (m *master) deploy(ctx context.Context, report func(queue.Processed)) error {
	supervisors, err := m.in.supervisors(m.environment)
	if err != nil {
		return err
	}
	for _, s := range supervisors {
		if s.MaxWorkers > 0 {
			m.supervisors = append(m.supervisors, newSupervisor(ctx, m.in, m.name, s, report))
		}
	}
	m.restartedAt, _, _ = cache.Get[string](ctx, restartKey)
	_ = event.Dispatch(ctx, MasterSupervisorDeployed{Master: m.name, Environment: m.environment})

	return nil
}

// loop runs one loop of the master supervisor: its commands, its
// supervisors, its record, and its housekeeping.
func (m *master) loop(ctx context.Context) {
	for _, c := range m.in.pendingCommands(ctx, m.name) {
		switch c.Command {
		case "pause":
			m.pause()
		case "continue":
			m.resume()
		case "terminate":
			m.terminating = true
		}
	}
	for _, s := range m.supervisors {
		s.loop(ctx)
	}
	if err := m.persist(ctx); err != nil {
		slog.WarnContext(ctx, "horizon couldn't record its master supervisor: "+err.Error(), "master", m.name)
	}
	m.housekeep(ctx)
	_ = event.Dispatch(ctx, MasterSupervisorLooped{Master: m.name})
}

func (m *master) pause() {
	m.working = false
	for _, s := range m.supervisors {
		s.pause()
	}
}

func (m *master) resume() {
	m.working = true
	for _, s := range m.supervisors {
		s.resume()
	}
}

// persist writes the master supervisor's record, which the dashboard reads.
func (m *master) persist(ctx context.Context) error {
	names := make([]string, len(m.supervisors))
	for i, s := range m.supervisors {
		names[i] = s.name
	}
	encoded, err := json.Marshal(names)
	if err != nil {
		return err
	}
	status := "running"
	if !m.working {
		status = "paused"
	}
	s := m.in.store(ctx)
	pipe := s.client.TxPipeline()
	pipe.HSet(ctx, s.key("master:"+m.name), map[string]any{
		"name": m.name, "environment": m.environment, "pid": os.Getpid(),
		"status": status, "supervisors": string(encoded),
	})
	pipe.ZAdd(ctx, s.key("masters"), zNow(ctx, m.name))
	pipe.Expire(ctx, s.key("master:"+m.name), 15*time.Second)
	_, err = pipe.Exec(ctx)

	return err
}

// housekeep runs what Laravel's listeners of MasterSupervisorLooped and
// SupervisorLooped do: it trims the job lists, forgets expired
// supervisors, checks the wait times and the memory, and stops for
// queue:restart.
func (m *master) housekeep(ctx context.Context) {
	in := m.in
	now := time.Now()
	warn := func(what string, err error) {
		if err != nil {
			slog.WarnContext(ctx, "horizon couldn't "+what+": "+err.Error())
		}
	}
	if now.Sub(m.lastTrimmedRecent) >= time.Minute {
		m.lastTrimmedRecent = now
		warn("trim its recent jobs", in.trimRecent(ctx))
	}
	if now.Sub(m.lastTrimmedFailed) >= max(time.Minute, in.cfg.trim.Failed/12) {
		m.lastTrimmedFailed = now
		warn("trim its failed jobs", in.trimList(ctx, failedJobs))
	}
	if now.Sub(m.lastTrimmedMonitored) >= max(time.Minute, in.cfg.trim.Monitored/12) {
		m.lastTrimmedMonitored = now
		warn("trim its monitored jobs", in.trimList(ctx, monitoredJobs))
	}
	warn("forget expired supervisors", in.flushExpired(ctx))

	if now.Sub(m.lastMonitored) >= time.Minute {
		m.lastMonitored = now
		warn("check the queues' wait times", in.monitorWaitTimes(ctx))
	}

	if signal, _, _ := cache.Get[string](ctx, restartKey); signal != m.restartedAt {
		m.terminating = true
	}
}

// monitorWaitTimes dispatches LongWaitDetected for each queue whose wait
// passes its threshold, once a minute across every machine, as Laravel's
// MonitorWaitTimes listener does.
func (in *instance) monitorWaitTimes(ctx context.Context) error {
	free, err := in.store(ctx).lock(ctx, "monitor:time-to-clear", time.Minute)
	if err != nil || !free {
		return err
	}
	waits, err := in.waitTimes(ctx)
	if err != nil {
		return err
	}
	for _, w := range waits {
		threshold, ok := in.cfg.Waits[w.queue]
		if !ok {
			threshold = time.Minute
		}
		if threshold < 0 || w.seconds <= int64(threshold/time.Second) {
			continue
		}
		connection, name := splitQueue(w.queue)
		if err := event.Dispatch(ctx, LongWaitDetected{Connection: connection, Queue: name, Seconds: w.seconds}); err != nil {
			return err
		}
	}

	return nil
}

// terminate stops the supervisors' workers after their jobs, and waits
// for them. Each job's own Timeout bounds the wait.
func (m *master) terminate(ctx context.Context) {
	m.working = false
	names := make([]string, len(m.supervisors))
	for i, s := range m.supervisors {
		names[i] = s.name
		s.stop()
	}
	if err := m.in.forgetMaster(ctx, m.name, names); err != nil {
		slog.WarnContext(ctx, "horizon couldn't forget its master supervisor: "+err.Error())
	}
	for slices.ContainsFunc(m.supervisors, (*supervisor).running) {
		time.Sleep(50 * time.Millisecond)
	}
}

func splitQueue(q string) (connection, name string) {
	for i := range len(q) {
		if q[i] == ':' {
			return q[:i], q[i+1:]
		}
	}

	return q, ""
}
