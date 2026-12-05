package horizon

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/redis"
)

// Slow is a job that takes a while.
type Slow struct{}

func (Slow) Handle(context.Context) error {
	time.Sleep(20 * time.Millisecond)
	return nil
}

// newTestApp returns a client of an application with Horizon for cfg, on a
// Redis server of its own.
func newTestApp(t *testing.T, cfg Config, with ...laraveltest.Option) *laraveltest.Client {
	t.Helper()

	server := miniredis.RunT(t)
	options := laraveltest.Config()
	options.App.Name = "Acme"
	options.Redis.Connections = map[string]config.RedisConnection{
		"default": {URL: "redis://" + server.Addr()},
		"cache":   {URL: "redis://" + server.Addr(), DB: 1},
	}
	client := laraveltest.New(t, laravel.Options{
		Config:   options,
		Jobs:     []any{Slow{}},
		Packages: []laravel.Package{New(cfg)},
	}, append([]laraveltest.Option{laraveltest.Queue("redis")}, with...)...)
	if addr := redis.Connection(client.Context(), "default").(*goredis.Client).Options().Addr; addr != server.Addr() {
		t.Fatalf("the test's Redis connection goes to %s, not to its own server at %s", addr, server.Addr())
	}

	return client
}

// testSupervisor returns a paused supervisor of s, whose workers wait.
func testSupervisor(t *testing.T, s Supervisor) (*supervisor, context.Context) {
	t.Helper()

	client := newTestApp(t, Config{})
	ctx := client.Context()
	in := from(ctx)
	sup := &supervisor{in: in, Supervisor: s.withDefaults(in.defaultQueue), name: "test:" + s.Name}
	sup.paused.Store(true)
	if sup.balancing() {
		for _, q := range sup.Queues {
			sup.pools = append(sup.pools, &pool{s: sup, queues: []string{q}})
		}
	} else {
		sup.pools = []*pool{{s: sup, queues: sup.Queues}}
	}
	t.Cleanup(func() {
		sup.stop()
		for sup.running() {
			time.Sleep(time.Millisecond)
		}
	})

	return sup, ctx
}

func TestAutoBalancingSharesWorkersByTheTimeToClear(t *testing.T) {
	sup, _ := testSupervisor(t, Supervisor{Name: "a", Queues: []string{"high", "low"}, Balance: BalanceAuto, MaxWorkers: 10})
	high, low := sup.pools[0], sup.pools[1]

	targets := sup.targets(map[*pool]load{high: {size: 30, time: 3000}, low: {size: 10, time: 1000}})
	if targets[high] != 7.5 || targets[low] != 2.5 {
		t.Fatalf("got the targets %v and %v, want 7.5 and 2.5", targets[high], targets[low])
	}

	sup.Strategy = BySize
	targets = sup.targets(map[*pool]load{high: {size: 1, time: 3000}, low: {size: 3, time: 1}})
	if targets[high] != 2.5 || targets[low] != 7.5 {
		t.Fatalf("by size, got %v and %v, want 2.5 and 7.5", targets[high], targets[low])
	}
}

func TestAutoBalancingWithoutRuntimesGivesWorkToTheQueuesWithJobs(t *testing.T) {
	sup, _ := testSupervisor(t, Supervisor{Name: "a", Queues: []string{"high", "low"}, Balance: BalanceAuto, MaxWorkers: 10, MinWorkers: 2})
	high, low := sup.pools[0], sup.pools[1]

	targets := sup.targets(map[*pool]load{high: {size: 4}, low: {}})
	if targets[high] != 10 || targets[low] != 2 {
		t.Fatalf("got %v and %v, want 10 and 2", targets[high], targets[low])
	}
}

func TestSimpleBalancingSharesWorkersEqually(t *testing.T) {
	sup, _ := testSupervisor(t, Supervisor{Name: "a", Queues: []string{"a", "b"}, Balance: BalanceSimple, MaxWorkers: 6})
	targets := sup.targets(map[*pool]load{sup.pools[0]: {size: 100, time: 100}, sup.pools[1]: {}})
	if targets[sup.pools[0]] != 3 || targets[sup.pools[1]] != 3 {
		t.Fatalf("got %v, want 3 each", targets)
	}
}

func TestWithoutBalancingOnePoolGrowsWithItsJobs(t *testing.T) {
	sup, _ := testSupervisor(t, Supervisor{Name: "a", Queues: []string{"a", "b"}, MaxWorkers: 5})
	if len(sup.pools) != 1 {
		t.Fatalf("got %d pools, want 1", len(sup.pools))
	}
	targets := sup.targets(map[*pool]load{sup.pools[0]: {size: 3}})
	if targets[sup.pools[0]] != 3 {
		t.Fatalf("got %v, want 3", targets[sup.pools[0]])
	}
	targets = sup.targets(map[*pool]load{sup.pools[0]: {size: 30}})
	if targets[sup.pools[0]] != 5 {
		t.Fatalf("got %v, want MaxWorkers", targets[sup.pools[0]])
	}
}

func TestScalingMovesByMaxShiftWithinTheLimits(t *testing.T) {
	sup, ctx := testSupervisor(t, Supervisor{Name: "a", Queues: []string{"a", "b"}, Balance: BalanceAuto, MaxWorkers: 6, MaxShift: 2})
	a, b := sup.pools[0], sup.pools[1]
	a.scale(ctx, 1)
	b.scale(ctx, 1)

	sup.scalePool(ctx, a, 6)
	if len(a.workers) != 3 {
		t.Fatalf("got %d workers, want 1 + MaxShift", len(a.workers))
	}
	sup.scalePool(ctx, a, 6)
	if len(a.workers) != 5 {
		t.Fatalf("got %d workers, want 5: MaxWorkers less the other pool's minimum", len(a.workers))
	}
	sup.scalePool(ctx, a, 6)
	if len(a.workers) != 5 {
		t.Fatalf("got %d workers, want 5, since the supervisor runs MaxWorkers", len(a.workers))
	}
	sup.scalePool(ctx, a, 0)
	if len(a.workers) != 3 || len(a.stopping) != 2 {
		t.Fatalf("got %d workers and %d stopping, want 3 and 2", len(a.workers), len(a.stopping))
	}
}

func TestAMasterRunsItsSupervisorsAndRecordsThem(t *testing.T) {
	client := newTestApp(t, Config{Supervisors: func(env string) []Supervisor {
		return []Supervisor{{Name: "emails", Queues: []string{"emails", "default"}, Balance: BalanceAuto, MaxWorkers: 4, Cooldown: time.Millisecond}}
	}})
	ctx := client.Context()
	in := from(ctx)
	m := in.newMaster("testing")
	if err := m.deploy(ctx, nil); err != nil {
		t.Fatal(err)
	}
	m.loop(ctx)

	masters, err := in.masterRecords(ctx)
	if err != nil || len(masters) != 1 || masters[0].Status != "running" || masters[0].Supervisors[0] != m.name+":emails" {
		t.Fatalf("got the masters %+v, %v", masters, err)
	}
	supervisors, err := in.supervisorRecords(ctx)
	if err != nil || len(supervisors) != 1 {
		t.Fatalf("got the supervisors %+v, %v", supervisors, err)
	}
	// It started 2 workers for each queue, and its first balancing moved each
	// pool, with no jobs waiting, one worker toward MinWorkers.
	if got := supervisors[0].Processes; got["redis:emails"] != 1 || got["redis:default"] != 1 {
		t.Fatalf("got the processes %v, want 1 for each queue", got)
	}
	client.Command("horizon:status").AssertSuccessful()
	client.Command("horizon:list").AssertSuccessful().AssertOutputContains(m.name)
	client.Command("horizon:supervisors").AssertSuccessful().AssertOutputContains("redis:emails")

	// The jobs run on the master's workers.
	for range 5 {
		if _, err := queue.Dispatch(ctx, Slow{}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		m.loop(ctx)
		n, err := in.count(ctx, completedJobs)
		if err != nil {
			t.Fatal(err)
		}
		if n == 5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of 5 jobs completed", n)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// horizon:pause and horizon:continue reach it through Redis.
	client.Command("horizon:pause").AssertSuccessful()
	m.loop(ctx)
	client.Command("horizon:status").AssertExitCode(1)
	if supervisors, _ := in.supervisorRecords(ctx); supervisors[0].Status != "paused" {
		t.Fatalf("got the status %s, want paused", supervisors[0].Status)
	}
	client.Command("horizon:continue").AssertSuccessful()
	m.loop(ctx)
	client.Command("horizon:status").AssertSuccessful()

	client.Command("horizon:pause-supervisor " + m.name + ":emails").AssertSuccessful()
	m.loop(ctx)
	if supervisors, _ := in.supervisorRecords(ctx); supervisors[0].Status != "paused" {
		t.Fatalf("got the status %s, want paused", supervisors[0].Status)
	}
	client.Command("horizon:continue-supervisor " + m.name + ":emails").AssertSuccessful()

	// horizon:terminate stops it, and forgets its records.
	client.Command("horizon:terminate").AssertSuccessful()
	m.loop(ctx)
	if !m.terminating {
		t.Fatal("the master isn't terminating")
	}
	m.terminate(ctx)
	if slicesRunning(m) {
		t.Fatal("workers still run")
	}
	client.Command("horizon:status").AssertExitCode(2)
}

func slicesRunning(m *master) bool {
	for _, s := range m.supervisors {
		if s.running() {
			return true
		}
	}

	return false
}

func TestQueueRestartTerminatesTheMaster(t *testing.T) {
	client := newTestApp(t, Config{})
	ctx := client.Context()
	m := from(ctx).newMaster("testing")
	if err := m.deploy(ctx, nil); err != nil {
		t.Fatal(err)
	}
	m.loop(ctx)
	if m.terminating {
		t.Fatal("the master is terminating before queue:restart")
	}
	client.Command("queue:restart").AssertSuccessful()
	m.loop(ctx)
	if !m.terminating {
		t.Fatal("queue:restart didn't terminate the master")
	}
	m.terminate(ctx)
}

func TestTheHorizonCommandStopsOnSIGTERM(t *testing.T) {
	client := newTestApp(t, Config{})
	client.Command("horizon", laraveltest.Signal(terminateSignal)).
		AssertSuccessful().
		AssertErrorOutputContains("Horizon started successfully.").
		AssertErrorOutputContains("Shutting down.")
	client.Command("horizon:status").AssertExitCode(2)
}

func TestTheHorizonCommandNeedsSupervisors(t *testing.T) {
	client := newTestApp(t, Config{Supervisors: func(string) []Supervisor { return nil }})
	client.Command("horizon").AssertFailed().AssertErrorOutputContains("no supervisors in the `testing` environment")
}

func TestLongWaitsAreDetected(t *testing.T) {
	var detected []LongWaitDetected
	client := newTestApp(t, Config{Waits: map[string]time.Duration{"redis:fast": -1}}, laraveltest.OptionFunc(func(_ testing.TB, options *laravel.Options) {
		options.Listeners = append(options.Listeners, laravel.ListenAtDispatch(func(_ context.Context, e LongWaitDetected) error {
			detected = append(detected, e)
			return nil
		}))
	}))
	ctx := client.Context()
	in := from(ctx)
	s := in.store(ctx)

	// default takes 100 jobs × 2s / 1 worker = 200s; fast is never checked.
	for _, q := range []string{"default", "fast"} {
		if err := s.client.HSet(ctx, s.key("supervisor:host:a"), "name", "host:a", "processes", `{"redis:default":1,"redis:fast":1}`).Err(); err != nil {
			t.Fatal(err)
		}
		if err := s.client.ZAdd(ctx, s.key("supervisors"), zNow(ctx, "host:a")).Err(); err != nil {
			t.Fatal(err)
		}
		if err := in.measure(ctx, "job", q, 2000); err != nil {
			t.Fatal(err)
		}
		for range 100 {
			if _, err := queue.OnQueue(q).Dispatch(ctx, Slow{}); err != nil {
				t.Fatal(err)
			}
		}
	}

	if err := in.monitorWaitTimes(ctx); err != nil {
		t.Fatal(err)
	}
	if len(detected) != 1 || detected[0] != (LongWaitDetected{Connection: "redis", Queue: "default", Seconds: 200}) {
		t.Fatalf("got %+v, want a 200 second wait on redis:default", detected)
	}

	// The lock lets one check run each minute.
	if err := in.monitorWaitTimes(ctx); err != nil {
		t.Fatal(err)
	}
	if len(detected) != 1 {
		t.Fatalf("got %d detections, want 1", len(detected))
	}
}
