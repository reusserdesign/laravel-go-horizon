package horizon

import (
	"cmp"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.laravel.com/notification"
	"go.laravel.com/web"
)

// Config is Horizon's configuration. Every field is optional. A field that
// is left empty takes its environment variable, where one is listed, or
// else Horizon's default.
type Config struct {
	// Name is shown in the dashboard's title, to tell applications apart.
	// HORIZON_NAME sets it.
	Name string
	// Domain serves the dashboard on one host only, such as
	// "horizon.example.com". HORIZON_DOMAIN sets it.
	Domain string
	// Path is where the dashboard is served. HORIZON_PATH sets it. Empty
	// means "horizon".
	Path string
	// Use is the Redis connection, from config.Redis.Connections, that
	// Horizon keeps its own data on. Empty means "default".
	Use string
	// Prefix is put before each of Horizon's Redis keys, so several
	// applications may share a Redis server. HORIZON_PREFIX sets it. Empty
	// means the slug of APP_NAME followed by "_horizon:".
	Prefix string
	// Env is the environment that Supervisors is called with. HORIZON_ENV
	// sets it. Empty means APP_ENV. The horizon command's --environment
	// flag overrides it.
	Env string

	// Supervisors returns the supervisors that the horizon command runs in
	// env. Empty means one supervisor, "supervisor-1", that balances the
	// default queue of the redis connection automatically between 1 and 10
	// workers in production, and 1 and 3 elsewhere.
	Supervisors func(env string) []Supervisor

	// Middleware runs on the dashboard's routes, after the web group.
	Middleware []web.Middleware
	// Authorize reports whether a request may open the dashboard. Empty
	// means only in the local environment.
	Authorize func(r *web.Request) bool
	// IgnoreRoutes stops Horizon from registering the dashboard's routes, so
	// the application can register them itself with [Horizon.Routes].
	IgnoreRoutes bool

	// Waits are how long the jobs on each "connection:queue" may take to
	// clear before LongWaitDetected is dispatched, such as
	// {"redis:default": time.Minute}. A queue without a threshold has a
	// minute, and a negative threshold turns the check off for it.
	Waits map[string]time.Duration
	// Notify is where LongWaitDetected notifications go: a mail.Address for
	// "mail", a phone number string for "sms", and a slack.Route for
	// "slack". Empty sends none.
	Notify notification.Routes

	// Trim is how long Horizon keeps each kind of job.
	Trim Trim
	// Snapshots is how many metric snapshots Horizon keeps of each job and
	// each queue. Horizon takes one every five minutes, so zero, which
	// means 24, keeps two hours.
	Snapshots int

	// Jobs are a value of each job type, such as jobs.All, so that Horizon
	// can call each job's Tags method and tag the models in its
	// queue:"model" fields.
	Jobs []any
	// Tags adds tags to jobs, such as the framework's queued mail, that
	// have no Tags method. It gets the job's name and its data as the queue
	// stores it.
	Tags func(job string, data []byte) []string
	// Silenced are the names of jobs that the dashboard lists as silenced
	// instead of completed, such as "app/jobs.Heartbeat".
	Silenced []string
	// SilencedTags silence every job with one of these tags.
	SilencedTags []string

	// MachineName names the horizon processes of this machine, which the
	// dashboard lists and horizon:pause, horizon:continue, and
	// horizon:terminate signal. A random suffix is added to it. Empty means
	// the slug of the host name.
	MachineName func() string
}

// Trim is how long Horizon keeps each kind of job. Zero fields take
// Horizon's defaults.
type Trim struct {
	// Recent is how long jobs count as recent. Zero means an hour.
	Recent time.Duration
	// Pending is how long pending jobs are listed. Zero means an hour.
	Pending time.Duration
	// Completed is how long completed and silenced jobs are kept. Zero means
	// an hour.
	Completed time.Duration
	// RecentFailed is how long failed jobs count as recent. Zero means
	// Failed.
	RecentFailed time.Duration
	// Failed is how long failed jobs are kept. Zero means a week.
	Failed time.Duration
	// Monitored is how long jobs with a monitored tag are kept. Zero means a
	// week.
	Monitored time.Duration
}

// Balance is how a supervisor shares its workers between its queues.
type Balance string

const (
	// BalanceOff works the supervisor's queues in priority order with one
	// pool of workers, which grows from MinWorkers toward MaxWorkers with
	// the jobs waiting.
	BalanceOff Balance = "off"
	// BalanceSimple gives each queue an equal pool of workers.
	BalanceSimple Balance = "simple"
	// BalanceAuto gives each queue a pool, and moves workers to the queues
	// with the most work.
	BalanceAuto Balance = "auto"
)

// Strategy is how BalanceAuto measures each queue's work.
type Strategy string

const (
	// ByTime measures how long a queue's jobs will take to clear.
	ByTime Strategy = "time"
	// BySize measures how many jobs a queue has.
	BySize Strategy = "size"
	// ByLog measures the logarithm of how many jobs a queue has, so a
	// small queue isn't starved by a large one.
	ByLog Strategy = "log"
)

// Supervisor runs workers for one or more queues of a connection. A worker
// is a goroutine of the horizon process that runs one job at a time, as a
// worker of queue:work does. Zero fields take Horizon's defaults.
type Supervisor struct {
	// Name tells the supervisor apart, such as "emails". It's required,
	// and unique among the supervisors.
	Name string
	// Connection is the queue connection to work, whose driver must be
	// redis. Empty means "redis".
	Connection string
	// Queues are the queues to work, in priority order. Empty means the
	// connection's default queue.
	Queues []string
	// Balance is how workers are shared between the queues. Empty means
	// BalanceOff.
	Balance Balance
	// Strategy is how BalanceAuto measures each queue's work. Empty means
	// ByTime.
	Strategy Strategy
	// MinWorkers is the fewest workers each queue's pool keeps. Zero means
	// 1.
	MinWorkers int
	// MaxWorkers is the most workers the supervisor runs in all. Zero means
	// 1.
	MaxWorkers int
	// MaxShift is the most workers one balancing adds to or removes from a
	// pool. Zero means 1.
	MaxShift int
	// Cooldown is how long the supervisor waits between balancings. Zero
	// means 3 seconds.
	Cooldown time.Duration
	// Sleep is how long an idle worker waits before it looks for a job
	// again, unless the connection's BlockFor has it wait on Redis. Zero
	// means 3 seconds.
	Sleep time.Duration
}

// withDefaults returns s with Horizon's defaults in its zero fields, and
// queueOf's default queue for its connection when it names no queues.
func (s Supervisor) withDefaults(queueOf func(connection string) string) Supervisor {
	s.Connection = cmp.Or(s.Connection, "redis")
	if len(s.Queues) == 0 {
		s.Queues = []string{queueOf(s.Connection)}
	}
	s.Balance = cmp.Or(s.Balance, BalanceOff)
	s.Strategy = cmp.Or(s.Strategy, ByTime)
	s.MinWorkers = cmp.Or(s.MinWorkers, 1)
	s.MaxWorkers = cmp.Or(s.MaxWorkers, 1)
	s.MaxShift = cmp.Or(s.MaxShift, 1)
	s.Cooldown = cmp.Or(s.Cooldown, 3*time.Second)
	s.Sleep = cmp.Or(s.Sleep, 3*time.Second)

	return s
}

func (s Supervisor) balancing() bool {
	return s.Balance == BalanceSimple || s.Balance == BalanceAuto
}

func (s Supervisor) autoScaling() bool {
	return s.Balance != BalanceSimple
}

// toJSON is the supervisor's options as the dashboard reads them, under
// Laravel's names.
func (s Supervisor) toJSON(name string) map[string]any {
	return map[string]any{
		"name":                name,
		"connection":          s.Connection,
		"queue":               strings.Join(s.Queues, ","),
		"balance":             string(s.Balance),
		"autoScalingStrategy": string(s.Strategy),
		"minProcesses":        s.MinWorkers,
		"maxProcesses":        s.MaxWorkers,
		"balanceMaxShift":     s.MaxShift,
		"balanceCooldown":     int(s.Cooldown / time.Second),
		"sleep":               int(s.Sleep / time.Second),
	}
}

// defaultSupervisors are the supervisors of an application whose Config
// has none: Laravel's supervisor-1.
func defaultSupervisors(env string) []Supervisor {
	workers := 3
	if env == "production" {
		workers = 10
	}

	return []Supervisor{{Name: "supervisor-1", Balance: BalanceAuto, MaxWorkers: workers}}
}

// supervisors returns the supervisors to run in env, with their defaults,
// or an error that says what's wrong with them.
func (in *instance) supervisors(env string) ([]Supervisor, error) {
	list := defaultSupervisors
	if in.cfg.Supervisors != nil {
		list = in.cfg.Supervisors
	}

	var problems []error
	seen := map[string]bool{}
	supervisors := list(env)
	for i, s := range supervisors {
		s = s.withDefaults(in.defaultQueue)
		supervisors[i] = s
		what := fmt.Sprintf("horizon: the supervisor %q", s.Name)
		switch {
		case s.Name == "":
			problems = append(problems, fmt.Errorf("horizon: supervisor %d of the %s environment has no Name", i+1, env))
		case strings.ContainsAny(s.Name, ": "):
			problems = append(problems, fmt.Errorf("%s has a colon or a space in its Name", what))
		case seen[s.Name]:
			problems = append(problems, fmt.Errorf("%s is named twice", what))
		}
		seen[s.Name] = true
		switch {
		case !in.manages(s.Connection):
			problems = append(problems, fmt.Errorf("%s works the queue connection %q, which isn't a queue connection with the redis driver", what, s.Connection))
		case s.MinWorkers < 0 || s.MaxWorkers < 0 || s.MaxShift < 0:
			problems = append(problems, fmt.Errorf("%s has a negative number of workers", what))
		case s.Balance != BalanceOff && s.Balance != BalanceSimple && s.Balance != BalanceAuto:
			problems = append(problems, fmt.Errorf("%s has the balance %q: use BalanceOff, BalanceSimple, or BalanceAuto", what, s.Balance))
		case s.Strategy != ByTime && s.Strategy != BySize && s.Strategy != ByLog:
			problems = append(problems, fmt.Errorf("%s has the strategy %q: use ByTime, BySize, or ByLog", what, s.Strategy))
		}
	}

	return supervisors, errors.Join(problems...)
}
