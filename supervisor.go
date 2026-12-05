package horizon

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"log/slog"
	"math"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/event"
	"go.laravel.com/queue"
)

// The framework's cache keys for queue:pause.
const (
	allPausedKey = "laravel:queues-paused"
	pausedPrefix = "laravel:queue-paused:"
)

// supervisor runs a pool of workers for each of its queues, or one pool for
// them all, and balances them. Its methods run on the horizon process's
// loop, one at a time; only its workers run on goroutines of their own.
type supervisor struct {
	in *instance
	Supervisor
	// name is the supervisor's name in the dashboard: the process's name,
	// a colon, and the Supervisor's Name.
	name    string
	process string
	pools   []*pool
	working bool
	// paused stops the workers from taking jobs while it's set.
	paused     atomic.Bool
	lastScaled time.Time
	report     func(queue.Processed)
}

// newSupervisor returns a supervisor of s run by the horizon process named
// process, with a pool for each queue when it balances them, and else one,
// started with MaxWorkers shared between them.
func newSupervisor(ctx context.Context, in *instance, process string, s Supervisor, report func(queue.Processed)) *supervisor {
	sup := &supervisor{in: in, Supervisor: s, name: process + ":" + s.Name, process: process, working: true, report: report}
	if s.balancing() {
		for _, q := range s.Queues {
			sup.pools = append(sup.pools, &pool{s: sup, queues: []string{q}})
		}
	} else {
		sup.pools = []*pool{{s: sup, queues: s.Queues}}
	}
	for _, p := range sup.pools {
		p.scale(ctx, max(s.MaxWorkers/len(sup.pools), s.MinWorkers))
	}

	return sup
}

// loop runs one loop of the supervisor: its commands, its balancing while
// it works, and its record.
func (s *supervisor) loop(ctx context.Context) {
	for _, c := range s.in.pendingCommands(ctx, s.name) {
		switch c.Command {
		case "pause":
			s.pause()
		case "continue":
			s.resume()
		}
	}
	for _, p := range s.pools {
		p.prune()
	}
	if s.working {
		s.balance(ctx)
	}
	if err := s.persist(ctx); err != nil {
		slog.WarnContext(ctx, "horizon couldn't record a supervisor: "+err.Error(), "supervisor", s.name)
	}
	_ = event.Dispatch(ctx, SupervisorLooped{Supervisor: s.name})
}

func (s *supervisor) pause() {
	s.working = false
	s.paused.Store(true)
}

func (s *supervisor) resume() {
	s.working = true
	s.paused.Store(false)
}

// workers returns how many workers the pools run, without the ones that
// are stopping.
func (s *supervisor) workers() int {
	total := 0
	for _, p := range s.pools {
		total += len(p.workers)
	}

	return total
}

// running reports whether any of the supervisor's workers still runs.
func (s *supervisor) running() bool {
	for _, p := range s.pools {
		p.prune()
		if len(p.workers) > 0 || len(p.stopping) > 0 {
			return true
		}
	}

	return false
}

// stop tells every worker to stop after its job.
func (s *supervisor) stop() {
	s.working = false
	for _, p := range s.pools {
		p.scale(context.Background(), 0)
	}
}

// persist writes the supervisor's record, which the dashboard reads.
func (s *supervisor) persist(ctx context.Context) error {
	processes := map[string]int{}
	for _, p := range s.pools {
		processes[s.Connection+":"+strings.Join(p.queues, ",")] = len(p.workers)
	}
	encoded, err := json.Marshal(processes)
	if err != nil {
		return err
	}
	options, err := json.Marshal(s.toJSON(s.name))
	if err != nil {
		return err
	}
	status := "running"
	if !s.working {
		status = "paused"
	}
	st := s.in.store(ctx)
	pipe := st.client.TxPipeline()
	pipe.HSet(ctx, st.key("supervisor:"+s.name), map[string]any{
		"name": s.name, "master": s.process, "pid": os.Getpid(), "status": status,
		"processes": string(encoded), "options": string(options),
	})
	pipe.ZAdd(ctx, st.key("supervisors"), zNow(ctx, s.name))
	pipe.Expire(ctx, st.key("supervisor:"+s.name), 30*time.Second)
	_, err = pipe.Exec(ctx)

	return err
}

// load is the work waiting on a pool's queues.
type load struct {
	size int64
	time float64
}

// balance scales each pool toward its share of the work, once every
// Cooldown, as Laravel's AutoScaler does.
func (s *supervisor) balance(ctx context.Context) {
	if now := time.Now(); s.lastScaled.IsZero() || now.Sub(s.lastScaled) >= s.Cooldown {
		s.lastScaled = now
	} else {
		return
	}

	loads := make(map[*pool]load, len(s.pools))
	for _, p := range s.pools {
		var l load
		for _, q := range p.queues {
			size := readyNow(ctx, s.Connection, q)
			l.size += size
			l.time += float64(size) * s.in.runtimeForQueue(ctx, q)
		}
		loads[p] = l
	}
	targets := s.targets(loads)
	order := slices.Clone(s.pools)
	slices.SortStableFunc(order, func(a, b *pool) int { return cmp.Compare(targets[a], targets[b]) })
	for _, p := range order {
		s.scalePool(ctx, p, targets[p])
	}
}

// targets returns how many workers each pool should have, as Laravel's
// AutoScaler::numberOfWorkersPerQueue.
func (s *supervisor) targets(loads map[*pool]load) map[*pool]float64 {
	var timeToClearAll, totalLogJobs float64
	var totalJobs int64
	for _, l := range loads {
		timeToClearAll += l.time
		totalJobs += l.size
		totalLogJobs += math.Log1p(float64(l.size))
	}

	targets := make(map[*pool]float64, len(loads))
	for p, l := range loads {
		switch {
		case !s.balancing():
			targets[p] = float64(min(int64(s.MaxWorkers), max(int64(s.MinWorkers), l.size)))
		case timeToClearAll > 0 && s.autoScaling():
			var share float64
			switch s.Strategy {
			case BySize:
				share = float64(l.size) / float64(totalJobs)
			case ByLog:
				share = math.Log1p(float64(l.size)) / totalLogJobs
			default:
				share = l.time / timeToClearAll
			}
			targets[p] = share * float64(s.MaxWorkers)
		case s.autoScaling() && l.size > 0:
			targets[p] = float64(s.MaxWorkers)
		case s.autoScaling():
			targets[p] = float64(s.MinWorkers)
		default:
			targets[p] = float64(s.MaxWorkers) / float64(len(s.pools))
		}
	}

	return targets
}

// scalePool moves pool toward target workers, by at most MaxShift, between
// MinWorkers and MaxWorkers, as Laravel's AutoScaler::scalePool.
func (s *supervisor) scalePool(ctx context.Context, p *pool, target float64) {
	total, desired := len(p.workers), int(math.Ceil(target))
	switch {
	case desired > total:
		up := min(max(0, s.MaxWorkers-s.workers()), s.MaxShift)
		p.scale(ctx, min(total+up, max(s.MinWorkers, s.MaxWorkers-(len(s.pools)-1)*s.MinWorkers), desired))
	case desired < total:
		down := min(s.workers()-s.MinWorkers, s.MaxShift)
		p.scale(ctx, max(total-down, s.MinWorkers, desired))
	}
}

// pool is a supervisor's workers for one queue, or for several queues
// worked in priority order.
type pool struct {
	s      *supervisor
	queues []string
	// workers run, and stopping finish their job and stop.
	workers  []*worker
	stopping []*worker
}

// worker is a goroutine that runs one job at a time.
type worker struct {
	stop chan struct{}
	done chan struct{}
}

func (w *worker) stopped() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// scale starts or stops workers until the pool runs n.
func (p *pool) scale(ctx context.Context, n int) {
	for len(p.workers) < n {
		w := &worker{stop: make(chan struct{}), done: make(chan struct{})}
		go p.s.work(context.WithoutCancel(ctx), w, p.queues)
		p.workers = append(p.workers, w)
	}
	for len(p.workers) > max(n, 0) {
		last := p.workers[len(p.workers)-1]
		p.workers = p.workers[:len(p.workers)-1]
		close(last.stop)
		p.stopping = append(p.stopping, last)
	}
}

// prune forgets the workers that stopped.
func (p *pool) prune() {
	p.workers = slices.DeleteFunc(p.workers, (*worker).stopped)
	p.stopping = slices.DeleteFunc(p.stopping, (*worker).stopped)
}

// work takes and runs jobs from queues, in priority order, until it's
// told to stop. A job it took runs to its end.
func (s *supervisor) work(ctx context.Context, w *worker, queues []string) {
	defer close(w.done)
	worker, err := queue.From(ctx).Worker(s.Connection)
	if err != nil {
		slog.ErrorContext(ctx, "horizon couldn't start a worker: "+err.Error(), "supervisor", s.name)
		return
	}
	stopping, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-w.stop:
			cancel()
		case <-stopping.Done():
		}
	}()
	wait := func(d time.Duration) {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-stopping.Done():
		case <-t.C:
		}
	}

	errorWait := time.Duration(0)
	for stopping.Err() == nil {
		if s.paused.Load() {
			wait(time.Second)
			continue
		}
		names := unpaused(ctx, s.Connection, queues)
		if len(names) == 0 {
			wait(s.Sleep)
			continue
		}
		job, err := worker.Reserve(stopping, names)
		switch {
		case job != nil:
			errorWait = 0
			processed, err := worker.Process(ctx, job)
			if err != nil {
				slog.ErrorContext(ctx, "horizon couldn't settle a job: "+err.Error(), "supervisor", s.name)
			} else if s.report != nil {
				s.report(processed)
			}
		case err != nil && stopping.Err() == nil:
			errorWait = min(max(errorWait*2, s.Sleep, time.Second), time.Minute)
			slog.ErrorContext(ctx, "horizon couldn't take a job, trying again in "+errorWait.String()+": "+err.Error(), "supervisor", s.name)
			wait(errorWait)
		case err == nil:
			wait(s.Sleep)
		}
	}
}

// unpaused returns the queues of connection that queue:pause hasn't
// paused.
func unpaused(ctx context.Context, connection string, queues []string) []string {
	c := cache.From(ctx)
	if all, _ := c.Has(ctx, allPausedKey); all {
		return nil
	}
	names := make([]string, 0, len(queues))
	for _, q := range queues {
		if paused, _ := c.Has(ctx, pausedPrefix+connection+":"+q); !paused {
			names = append(names, q)
		}
	}

	return names
}

func zNow(ctx context.Context, member string) zMember {
	return zMember{Score: float64(unix(ctx)), Member: member}
}
