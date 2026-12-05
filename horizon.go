// Package horizon is a dashboard and code-driven configuration for the Redis
// queues of Laravel for Go applications. It runs your queue workers from one
// configuration, balances them between your queues, records every job, its
// tags, and its failures in Redis, keeps throughput and runtime metrics, and
// shows all of it in Horizon's dashboard.
//
// It is a port of laravel/horizon. Install it in bootstrap/app.go:
//
//	var Horizon = horizon.New(horizon.Config{
//		Jobs: jobs.All,
//		Authorize: func(r *web.Request) bool {
//			user := r.User[models.User]()
//			return user != nil && user.Email == "taylor@laravel.com"
//		},
//	})
//
//	Packages: []laravel.Package{Horizon},
//
// Then send jobs to Redis with QUEUE_CONNECTION=redis, run "laravel horizon"
// in place of "laravel queue:work", and open /horizon.
package horizon

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/schedule"
	"go.laravel.com/str"
)

// Horizon is the package. Install it with laravel.Options.Packages.
type Horizon struct {
	cfg Config

	// mu guards routes, the route settings of the latest Register, which
	// Routes reads.
	mu     sync.Mutex
	routes routeSettings
}

// routeSettings are where the dashboard's routes go.
type routeSettings struct {
	path, domain string
}

// New returns the package for cfg.
func New(cfg Config) *Horizon {
	return &Horizon{cfg: cfg}
}

// settings are Horizon's configuration in one application: the Config,
// with the environment and the defaults filled in.
type settings struct {
	Config
	appEnv       config.Environment
	trim         Trim
	silenced     map[string]bool
	silencedTags map[string]bool
}

// instance is Horizon in one application. Register makes one for each
// application, and registers it as a service, so applications in one
// process, such as parallel tests, don't share their state.
type instance struct {
	cfg settings
	// drivers are Horizon's drivers, by queue connection name: one for each
	// queue connection whose driver is redis.
	drivers map[string]*driver
	// queueOf is each connection's default queue.
	queueOf map[string]string
	// jobs are the job types of Config.Jobs, by job name.
	jobs map[string]*jobType
	// batches is where the framework keeps job batches.
	batches config.JobBatches
}

// from returns the instance of the application that ctx carries.
func from(ctx context.Context) *instance {
	return laravel.ServicesOf[*instance](ctx)
}

// Register installs the package in an application.
func (h *Horizon) Register(app *laravel.Registrar) error {
	in, err := h.instance(app.Env(), app.Config())
	if err != nil {
		return err
	}

	app.Services(in)
	for _, name := range slices.Sorted(maps.Keys(in.drivers)) {
		app.QueueConnection(name, queue.Connection{Driver: in.drivers[name], Queue: in.queueOf[name]})
	}
	app.Listeners(
		laravel.ListenAtDispatch(in.jobProcessed),
		laravel.ListenAtDispatch(in.jobFailed),
		laravel.ListenAtDispatch(in.sendLongWaitNotification),
	)
	app.Commands(commands()...)
	app.Schedule(func(_ context.Context, s *schedule.Schedule) {
		s.Command("horizon:snapshot").EveryFiveMinutes()
	})

	h.mu.Lock()
	h.routes = routeSettings{path: in.cfg.Path, domain: in.cfg.Domain}
	h.mu.Unlock()
	if !in.cfg.IgnoreRoutes {
		app.Web(func(route *routing.Router, _ *config.Config) {
			h.Routes(route)
		})
	}

	return nil
}

// instance builds Horizon's instance for an application with env and cfg.
func (h *Horizon) instance(env *config.Env, cfg *config.Config) (*instance, error) {
	s := settings{Config: h.cfg, appEnv: cfg.App.Env}
	s.Name = cmp.Or(s.Name, env.String("HORIZON_NAME", ""))
	s.Domain = cmp.Or(s.Domain, env.String("HORIZON_DOMAIN", ""))
	s.Path = strings.Trim(cmp.Or(s.Path, env.String("HORIZON_PATH", ""), "horizon"), "/")
	s.Use = cmp.Or(s.Use, "default")
	s.Prefix = cmp.Or(s.Prefix, env.String("HORIZON_PREFIX", ""), str.SlugWith(cmp.Or(cfg.App.Name, "laravel"), "_")+"_horizon:")
	s.Env = cmp.Or(s.Env, env.String("HORIZON_ENV", ""))
	s.trim = Trim{
		Recent:    cmp.Or(s.Trim.Recent, time.Hour),
		Pending:   cmp.Or(s.Trim.Pending, time.Hour),
		Completed: cmp.Or(s.Trim.Completed, time.Hour),
		Failed:    cmp.Or(s.Trim.Failed, 7*24*time.Hour),
		Monitored: cmp.Or(s.Trim.Monitored, 7*24*time.Hour),
	}
	s.trim.RecentFailed = cmp.Or(s.Trim.RecentFailed, s.trim.Failed)
	s.Snapshots = cmp.Or(s.Snapshots, 24)
	s.silenced, s.silencedTags = set(s.Silenced), set(s.SilencedTags)

	var problems []error
	if _, ok := cfg.Redis.Connections[s.Use]; !ok {
		problems = append(problems, fmt.Errorf("horizon: Config.Use is %q, which isn't in config.Redis.Connections", s.Use))
	}

	in := &instance{cfg: s, drivers: map[string]*driver{}, queueOf: map[string]string{}, batches: cfg.Queue.Batches}
	for name, c := range cfg.Queue.Connections {
		in.queueOf[name] = cmp.Or(c.Queue, "default")
		if c.Driver == "redis" {
			in.drivers[name] = &driver{in: in, connection: name, redis: c.Connection, blockFor: c.BlockFor}
		}
	}
	jobs, err := jobTypes(s.Jobs)
	if err != nil {
		problems = append(problems, err)
	}
	in.jobs = jobs
	if _, err := in.supervisors(in.environment("")); err != nil {
		problems = append(problems, err)
	}

	return in, errors.Join(problems...)
}

// manages reports whether Horizon records the jobs of connection.
func (in *instance) manages(connection string) bool {
	_, ok := in.drivers[connection]

	return ok
}

// defaultQueue returns connection's default queue.
func (in *instance) defaultQueue(connection string) string {
	return cmp.Or(in.queueOf[connection], "default")
}

// environment returns the environment whose supervisors run: given, or
// else Config.Env, or else APP_ENV.
func (in *instance) environment(given string) string {
	return cmp.Or(given, in.cfg.Env, string(in.cfg.appEnv))
}

// basename is the start of this machine's master supervisor names.
func (in *instance) basename() string {
	if in.cfg.MachineName != nil {
		return in.cfg.MachineName()
	}
	host, err := os.Hostname()
	if err != nil {
		host = "localhost"
	}

	return str.Slug(host)
}

func set(values []string) map[string]bool {
	m := make(map[string]bool, len(values))
	for _, v := range values {
		m[v] = true
	}

	return m
}
