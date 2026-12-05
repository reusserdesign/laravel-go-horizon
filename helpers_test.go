package horizon_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/redis"
	"go.laravel.com/web"

	horizon "github.com/reusserdesign/laravel-go-horizon"
)

// SendInvoice is a job with tags.
type SendInvoice struct {
	InvoiceID int64
}

func (j SendInvoice) Handle(context.Context) error { return nil }

func (j SendInvoice) Tags() []string {
	return []string{"billing", fmt.Sprintf("invoice:%d", j.InvoiceID)}
}

// ChargeCard fails.
type ChargeCard struct {
	CardID int64
}

func (ChargeCard) Handle(context.Context) error { return errors.New("the card was declined") }

func (j ChargeCard) Tags() []string { return []string{fmt.Sprintf("card:%d", j.CardID)} }

// Heartbeat is silenced.
type Heartbeat struct{}

func (Heartbeat) Handle(context.Context) error { return nil }

// User is a model.
type User struct {
	ID   int64
	Name string
}

// Welcome holds a model.
type Welcome struct {
	User User `queue:"model"`
}

func (Welcome) Handle(context.Context) error { return nil }

func (j Welcome) Tags() []string { return []string{fmt.Sprintf("welcome:%d", j.User.ID)} }

var jobs = []any{SendInvoice{}, ChargeCard{}, Heartbeat{}, Welcome{}}

func createUsersTable(ctx context.Context) error {
	return db.From(ctx).Schema().Create(ctx, "users", func(table *db.Blueprint) {
		table.ID()
		table.String("name")
	})
}

// defaultConfig lets every request open the dashboard.
func defaultConfig() horizon.Config {
	return horizon.Config{
		Jobs:      jobs,
		Silenced:  []string{"github.com/reusserdesign/laravel-go-horizon_test.Heartbeat"},
		Authorize: func(*web.Request) bool { return true },
	}
}

// newApp returns a client of an application with Horizon for cfg, whose
// jobs go to the redis connection on a Redis server of its own.
func newApp(t testing.TB, cfg horizon.Config, with ...laraveltest.Option) (*laraveltest.Client, *miniredis.Miniredis) {
	t.Helper()

	server := miniredis.RunT(t)
	options := laraveltest.Config()
	options.Database.URL = "sqlite::memory:"
	options.App.Name = "Acme"
	// Every Redis connection goes to the test's own server, never to a Redis
	// server on the machine that runs the tests.
	options.Redis.Connections = map[string]config.RedisConnection{
		"default": {URL: "redis://" + server.Addr()},
		"cache":   {URL: "redis://" + server.Addr(), DB: 1},
	}

	client := laraveltest.New(t, laravel.Options{
		Config:  options,
		Drivers: []db.Driver{sqlite.Driver},
		Jobs:    jobs,
		Migrations: []db.Migration{
			{Name: "0001_01_01_000000_create_users_table", Run: createUsersTable},
			{Name: "0001_01_01_000002_create_jobs_table", Run: queue.CreateTables},
		},
		Packages: []laravel.Package{horizon.New(cfg)},
	}, append([]laraveltest.Option{
		laraveltest.Queue("redis"),
		laraveltest.RefreshDatabase,
	}, with...)...)

	if addr := redis.Connection(client.Context(), "default").(*goredis.Client).Options().Addr; addr != server.Addr() {
		t.Fatalf("the test's Redis connection goes to %s, not to its own server at %s", addr, server.Addr())
	}

	return client, server
}

func dispatch(t testing.TB, client *laraveltest.Client, job any) queue.JobID {
	t.Helper()

	id, err := queue.Dispatch(client.Context(), job)
	if err != nil {
		t.Fatal(err)
	}

	return id
}

func work(client *laraveltest.Client) {
	client.Command("queue:work redis --stop-when-empty").AssertSuccessful()
}

// inEnvironment runs the application in env.
func inEnvironment(env config.Environment) laraveltest.Option {
	return laraveltest.OptionFunc(func(_ testing.TB, options *laravel.Options) {
		options.Config.App.Env = env
	})
}
