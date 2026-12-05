# laravel-go-horizon

A dashboard and code-driven configuration for the Redis queues of [Laravel for Go](https://go.laravel.com) applications. It runs your queue workers from one configuration, balances them between your queues, records every job, its tags and its failures in Redis, keeps throughput, runtime and wait time metrics, and shows all of it in Horizon's dashboard.

It is a port of [`laravel/horizon`](https://github.com/laravel/horizon), written the Go way. It serves Horizon's own dashboard (the compiled Vue app of laravel/horizon 5.52.0, unchanged) with the same `/horizon/api` endpoints, Redis keys and `horizon:*` commands. Its workers are goroutines in one process, not PHP's tree of processes. See [Compared with laravel/horizon](#compared-with-laravelhorizon).

- Every job pushed to a `redis` queue connection is recorded as pending, reserved, completed, silenced or failed.
- Failed jobs with their errors and panics' stacks, and retries that keep track of what they retried.
- Tags from a job's `Tags` method and its models, with monitoring that keeps a tag's jobs for a week.
- Throughput, runtime and wait time for each job and queue, with snapshots for the metrics graphs.
- Supervisors that balance workers between queues by their work, between a minimum and a maximum.
- Job batches, long-wait alerts by mail, Slack and SMS, and the `horizon:*` commands.

## Install

```sh
go get github.com/reusserdesign/laravel-go-horizon
```

It needs `go.laravel.com` v0.2.0 and Go 1.27.

## Set up

List the package in `bootstrap/app.go`, with your jobs, and say who may open the dashboard:

```go
package bootstrap

import (
	laravel "go.laravel.com"
	"go.laravel.com/web"

	horizon "github.com/reusserdesign/laravel-go-horizon"

	"app/jobs"
	"app/models"
)

var Horizon = horizon.New(horizon.Config{
	Jobs: jobs.All,
	Authorize: func(r *web.Request) bool {
		user := r.User[models.User]()
		return user != nil && user.Email == "taylor@laravel.com"
	},
})

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{Horizon},
		// ...
	}
}
```

Then send your jobs to Redis:

```ini
QUEUE_CONNECTION=redis
REDIS_URL=redis://127.0.0.1:6379
```

There is nothing to migrate: Horizon keeps its data in Redis. The [batches tables](https://go.laravel.com/docs/queues#the-batches-tables) and the failed jobs table stay where the framework keeps them.

Horizon replaces the driver of each queue connection whose driver is `redis` with its own. It keeps jobs exactly as the framework's Redis driver does, under the same keys, so `queue:work`, `queue:clear` and queue sizes keep working, and it records each job as it's pushed, reserved and released. Recording never fails a dispatch: if Horizon can't write its record, it logs a warning and the job stays queued.

## Running Horizon

Run `laravel horizon` in place of `laravel queue:work`, under systemd or Supervisor in production:

```sh
laravel horizon
laravel horizon --environment=production
```

The command runs your supervisors and their workers, and prints each job as `queue:work` does. `SIGTERM` and `SIGINT` stop it once its running jobs finish, `SIGUSR2` pauses it and `SIGCONT` continues it. The application's ticks run in it, as in `queue:work`.

| Command | Does |
| --- | --- |
| `horizon:status` | Exits 0 when Horizon runs, 1 when it's paused, 2 when it's inactive |
| `horizon:pause`, `horizon:continue` | Pause or continue this machine's horizon processes |
| `horizon:pause-supervisor NAME`, `horizon:continue-supervisor NAME` | Pause or continue one supervisor, such as `web-1-ab12:emails` |
| `horizon:terminate [--wait]` | Stop this machine's horizon processes once their running jobs finish |
| `horizon:list`, `horizon:supervisors` | List the horizon processes and the supervisors |
| `horizon:clear [CONNECTION] [--queue=]` | Delete a queue's jobs and their records |
| `horizon:forget ID`, `horizon:forget --all` | Delete failed jobs, from Horizon and the failed jobs table |
| `horizon:snapshot` | Store a snapshot of the metrics |
| `horizon:clear-metrics` | Delete the metrics |

`pause`, `continue` and `terminate` reach the horizon processes through Redis, so they work on any platform. Run `laravel horizon:terminate` on each deploy, and let your process supervisor start Horizon again with the new binary. `laravel queue:restart` stops every horizon process too, on every machine, as it stops every `queue:work`. Horizon's workers also skip the queues that `queue:pause` paused.

Horizon schedules `horizon:snapshot` every five minutes, so the metrics graphs fill as long as the scheduler runs.

## Supervisors

A supervisor runs workers for the queues of one connection. A worker is a goroutine that runs one job at a time, as a worker of `queue:work` does. `Supervisors` returns the supervisors of an environment: `--environment`, else `HORIZON_ENV`, else `APP_ENV`.

```go
horizon.Config{
	Supervisors: func(env string) []horizon.Supervisor {
		workers := 3
		if env == "production" {
			workers = 20
		}

		return []horizon.Supervisor{
			{Name: "web", Queues: []string{"high", "default"}, Balance: horizon.BalanceAuto, MaxWorkers: workers},
			{Name: "media", Queues: []string{"images"}, MaxWorkers: 4},
		}
	},
}
```

Without `Supervisors`, Horizon runs Laravel's `supervisor-1`: the default queue of the `redis` connection, balanced automatically with up to 10 workers in production and 3 elsewhere.

| Field | Default | Does |
| --- | --- | --- |
| `Name` | required | Tells the supervisor apart |
| `Connection` | `redis` | The queue connection, whose driver must be `redis` |
| `Queues` | The connection's queue | The queues to work, in priority order |
| `Balance` | `BalanceOff` | How workers are shared between the queues |
| `Strategy` | `ByTime` | How `BalanceAuto` measures each queue's work |
| `MinWorkers` | 1 | The fewest workers each queue's pool keeps |
| `MaxWorkers` | 1 | The most workers the supervisor runs in all |
| `MaxShift` | 1 | The most workers one balancing adds or removes |
| `Cooldown` | 3s | How long the supervisor waits between balancings |
| `Sleep` | 3s | How long an idle worker waits before it looks again, unless the connection's `BlockFor` has it wait on Redis |

- `BalanceOff` works the queues in priority order with one pool, which grows from `MinWorkers` toward `MaxWorkers` with the jobs waiting.
- `BalanceSimple` gives each queue an equal pool.
- `BalanceAuto` gives each queue a pool, and moves workers to the queues with the most work, measured by how long their jobs take to clear (`ByTime`), how many jobs they have (`BySize`), or its logarithm (`ByLog`). The balancing is Laravel's `AutoScaler`, line for line.

The application stops at startup when a supervisor of the current environment can't run, such as one without a name or one on a connection that isn't Redis.

## Tags

A job gives the dashboard its tags with a `Tags` method. List your jobs in `Config.Jobs` so Horizon can call it:

```go
func (j RenderVideo) Tags() []string {
	return []string{"render", fmt.Sprintf("video:%d", j.VideoID)}
}
```

Horizon also tags each model in a job's `queue:"model"` fields, as Laravel tags Eloquent models: a `User models.User` field holding user 42 tags the job `models.User:42`. The model fields hold only their key when `Tags` runs, as the queue stores them. For jobs you can't give a method, such as the framework's queued mail, `Config.Tags` gets each job's name and data.

Monitor a tag on the Monitoring screen to keep its jobs for `Trim.Monitored`. A failed job is tagged `failed:{tag}` too. Jobs named in `Silenced`, or with a tag in `SilencedTags`, are listed under Silenced Jobs instead of Completed Jobs.

## Failed jobs

A job that fails for good is listed under Failed Jobs with its error, and a panic with its stack. The page's context shows the log values the job was dispatched with, such as the active tenant. Retrying it from the dashboard pushes it again as a new job, whose `retry_of` names the failed job, with its dispatch time reset so a `RetryFor` window starts again. The failed job lists its retries and how each went, and leaves the failed jobs table, as `queue:retry` does.

## Long waits

Once a minute, across every machine, Horizon works out how long each queue that a supervisor works takes to clear, and dispatches `horizon.LongWaitDetected` for each queue over its threshold in `Waits`. A queue without a threshold has a minute, and a negative one turns the check off. Set `Notify` to be told, at most once every five minutes for each queue:

```go
horizon.Config{
	Waits: map[string]time.Duration{"redis:default": 2 * time.Minute, "redis:reports": -1},
	Notify: notification.Routes{
		"mail":  mail.Addr("ops@example.com", "Operations"),
		"slack": slack.Route{Channel: "C0123ABCDEF"},
		"sms":   "+15555550123",
	},
}
```

## Configuration

| Field | Environment | Default |
| --- | --- | --- |
| `Name` | `HORIZON_NAME` | None. It's shown in the dashboard's title. |
| `Domain` | `HORIZON_DOMAIN` | Every host |
| `Path` | `HORIZON_PATH` | `horizon` |
| `Prefix` | `HORIZON_PREFIX` | The slug of `APP_NAME`, then `_horizon:` |
| `Env` | `HORIZON_ENV` | `APP_ENV` |
| `Use` | | `default`, the Redis connection Horizon keeps its data on |
| `Trim` | | Recent, pending and completed jobs for an hour; failed and monitored jobs for a week |
| `Snapshots` | | 24 of each job and queue, two hours |
| `MachineName` | | The slug of the host name |

The dashboard runs in the web group, so it has the session and CSRF protection. Add `Middleware` for its routes, or set `IgnoreRoutes` and call `Horizon.Routes(route)` in a group of your own. Without `Authorize`, the dashboard opens in the local environment only. Under a Content Security Policy, its tags carry the request's nonce, which the framework's Vite helper reads. The dashboard's Vue app compiles its templates in the browser, which needs `'unsafe-eval'`, and loads the Figtree font from `fonts.bunny.net`.

## Events

Listen with `laravel.Listen`: `JobPushed`, `JobReserved`, `JobReleased`, `JobCompleted`, `JobFailed`, `LongWaitDetected`, `MasterSupervisorDeployed`, `MasterSupervisorLooped` and `SupervisorLooped`.

## Compared with laravel/horizon

The same:

- The dashboard, its API, the Redis keys and the job records, so the screens work as they do in PHP: pending, completed, silenced and failed jobs, monitoring, metrics, batches and retries.
- The balancing (`off`, `simple`, `auto` with `time`, `size` and `log`), trimming, metrics, snapshots, tags, silencing and long-wait checks.
- The `horizon` command and the `horizon:*` commands above, and the signals.

Different:

- **Workers are goroutines.** PHP runs a master process, a process for each supervisor, and a process for each worker, because a PHP process runs one job at a time. Here one `horizon` process runs every supervisor, and each worker is a goroutine. So there is no `horizon:supervisor`, `horizon:work` or `horizon:purge`.
- **Configuration is code.** `Supervisors` is a function of the environment, in place of `defaults` and `environments` merged with `array_replace_recursive`.
- **Options that guard PHP processes are gone.** `memory` and `memory_limit` (use `GOMEMLIMIT`), `maxJobs`, `maxTime` and `rest` (which restart PHP processes that leak), `nice`, and `fast_termination`, since a Go process that exits takes its running jobs with it. `tries`, `backoff` and `timeout` are a job's own `JobOptions`, as in the framework.
- **Tags come from a `Tags` method on jobs listed in `Config.Jobs`**, because the framework doesn't share its job registry.
- **Snapshots schedule themselves** every five minutes.
- **`pause`, `continue` and `terminate` go through Redis** as well as signals, and `queue:restart` stops Horizon.
- There is no `horizon:install`, `horizon:publish` or `horizon:listen`: there is nothing to publish, and the framework's `npm run dev` restarts on changes.

## License

MIT. See [LICENSE](LICENSE). The dashboard in `dist` and its layout in `resources` are laravel/horizon's, MIT licensed by Taylor Otwell: see [dist/LICENSE.md](dist/LICENSE.md).
