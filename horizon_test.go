package horizon_test

import (
	"context"
	"strings"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/web"

	horizon "github.com/reusserdesign/laravel-go-horizon"
)

func TestAPushedJobIsPendingWithItsTags(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	id := dispatch(t, client, SendInvoice{InvoiceID: 7})

	client.GetJSON("/horizon/api/jobs/pending").
		AssertOK().
		AssertJSONPath("total", 1).
		AssertJSONPath("jobs.0.id", string(id)).
		AssertJSONPath("jobs.0.status", "pending").
		AssertJSONPath("jobs.0.connection", "redis").
		AssertJSONPath("jobs.0.queue", "default").
		AssertJSONPath("jobs.0.payload.displayName", "github.com/reusserdesign/laravel-go-horizon_test.SendInvoice").
		AssertJSONPath("jobs.0.payload.tags", []any{"billing", "invoice:7"}).
		AssertJSONPath("jobs.0.payload.data.InvoiceID", 7.0)
}

func TestModelsInAJobAreTagged(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	user := User{Name: "Taylor"}
	if err := model.Create(client.Context(), &user); err != nil {
		t.Fatal(err)
	}
	dispatch(t, client, Welcome{User: user})

	client.GetJSON("/horizon/api/jobs/pending").
		AssertJSONPath("jobs.0.payload.tags", []any{"horizon_test.User:1", "welcome:1"})
}

func TestAJobThatRunsIsCompletedAndMeasured(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	id := dispatch(t, client, SendInvoice{InvoiceID: 7})
	work(client)

	client.GetJSON("/horizon/api/jobs/pending").AssertJSONPath("total", 0)
	client.GetJSON("/horizon/api/jobs/completed").
		AssertJSONPath("total", 1).
		AssertJSONPath("jobs.0.id", string(id)).
		AssertJSONPath("jobs.0.status", "completed")
	client.GetJSON("/horizon/api/jobs/"+string(id)).AssertJSONPath("status", "completed")
	client.GetJSON("/horizon/api/metrics/jobs").AssertExactJSON([]any{"github.com/reusserdesign/laravel-go-horizon_test.SendInvoice"})
	client.GetJSON("/horizon/api/metrics/queues").AssertExactJSON([]any{"default"})
}

func TestASilencedJobIsListedAsSilenced(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	dispatch(t, client, Heartbeat{})
	work(client)

	client.GetJSON("/horizon/api/jobs/completed").AssertJSONPath("total", 0)
	client.GetJSON("/horizon/api/jobs/silenced").AssertJSONPath("total", 1)
}

func TestASilencedTagSilencesItsJobs(t *testing.T) {
	cfg := defaultConfig()
	cfg.SilencedTags = []string{"billing"}
	client, _ := newApp(t, cfg)
	dispatch(t, client, SendInvoice{InvoiceID: 1})
	work(client)

	client.GetJSON("/horizon/api/jobs/silenced").AssertJSONPath("total", 1)
}

func TestAFailedJobIsListedAndTaggedAsFailed(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	id := dispatch(t, client, ChargeCard{CardID: 4})
	work(client)

	client.GetJSON("/horizon/api/jobs/failed").
		AssertJSONPath("total", 1).
		AssertJSONPath("jobs.0.id", string(id)).
		AssertJSONPath("jobs.0.status", "failed").
		AssertJSONPath("jobs.0.exception", "the card was declined").
		AssertJSONPath("jobs.0.payload.attempts", 1.0).
		AssertJSONPath("jobs.0.retried_by", []any{})
	client.GetJSON("/horizon/api/jobs/failed?tag=card:4").AssertJSONPath("total", 1)
	client.GetJSON("/horizon/api/jobs/failed/"+string(id)).AssertJSONPath("id", string(id))
	client.GetJSON("/horizon/api/stats").AssertJSONPath("failedJobs", 1)
	client.AssertDatabaseHas("failed_jobs", map[string]any{"job_id": string(id)})
}

func TestRetryingAFailedJobPushesItAgain(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	id := dispatch(t, client, ChargeCard{CardID: 4})
	work(client)

	client.PostJSON("/horizon/api/jobs/retry/"+string(id), nil).AssertNoContent()

	pending := client.GetJSON("/horizon/api/jobs/pending").AssertJSONPath("total", 1).
		AssertJSONPath("jobs.0.payload.retry_of", string(id)).
		AssertJSONPath("jobs.0.payload.tags", []any{"card:4"})
	retryID := pending.JSON[map[string]any]()["jobs"].([]any)[0].(map[string]any)["id"].(string)
	if retryID == string(id) {
		t.Fatal("the retry has the failed job's ID")
	}
	client.GetJSON("/horizon/api/jobs/failed/"+string(id)).
		AssertJSONPath("retried_by.0.id", retryID).
		AssertJSONPath("retried_by.0.status", "pending")
	client.AssertDatabaseMissing("failed_jobs", map[string]any{"job_id": string(id)})

	work(client)
	client.GetJSON("/horizon/api/jobs/failed/"+string(id)).AssertJSONPath("retried_by.0.status", "failed")
}

func TestMonitoringATagKeepsItsJobs(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	client.PostJSON("/horizon/api/monitoring", map[string]string{"tag": "billing"}).AssertNoContent()
	dispatch(t, client, SendInvoice{InvoiceID: 1})
	dispatch(t, client, SendInvoice{InvoiceID: 2})
	work(client)

	client.GetJSON("/horizon/api/monitoring").AssertExactJSON([]any{map[string]any{"tag": "billing", "count": 2.0}})
	client.GetJSON("/horizon/api/monitoring/billing?tag=billing").
		AssertJSONPath("total", 2).
		AssertJSONCount("jobs", 2)

	client.Delete("/horizon/api/monitoring/billing").AssertNoContent()
	client.GetJSON("/horizon/api/monitoring").AssertExactJSON([]any{})
}

func TestTheDashboardRendersHorizonsApp(t *testing.T) {
	cfg := defaultConfig()
	cfg.Name = "Acme"
	client, _ := newApp(t, cfg)

	for _, path := range []string{"/horizon", "/horizon/dashboard", "/horizon/jobs/failed/abc"} {
		res := client.Get(path).AssertOK()
		body := res.Body
		for _, want := range []string{`window.Horizon = {"path":"horizon","proxy_path":""}`, "<title>Horizon - Acme</title>", `<meta name="csrf-token" content="`, `id="horizon"`} {
			if !strings.Contains(body, want) {
				t.Fatalf("%s doesn't contain %q", path, want)
			}
		}
	}
}

func TestTheDashboardOpensOnlyLocallyWithoutAuthorize(t *testing.T) {
	client, _ := newApp(t, horizon.Config{})
	client.Get("/horizon").AssertForbidden()
	client.GetJSON("/horizon/api/stats").AssertForbidden()

	local, _ := newApp(t, horizon.Config{}, inEnvironment(config.Local))
	local.Get("/horizon").AssertOK()
}

func TestAuthorizeDecidesWhoOpensTheDashboard(t *testing.T) {
	client, _ := newApp(t, horizon.Config{Authorize: func(r *web.Request) bool {
		return r.Header.Get("X-Admin") == "yes"
	}})
	client.Get("/horizon").AssertForbidden()
	client.WithHeader("X-Admin", "yes").Get("/horizon").AssertOK()
}

func TestThePathAndPrefixComeFromTheEnvironment(t *testing.T) {
	client, server := newApp(t, defaultConfig(), laraveltest.Env(map[string]string{"HORIZON_PATH": "queues", "HORIZON_PREFIX": "acme:"}))
	dispatch(t, client, SendInvoice{InvoiceID: 1})

	client.GetJSON("/queues/api/jobs/pending").AssertJSONPath("total", 1)
	if !server.Exists("acme:recent_jobs") {
		t.Fatalf("Horizon's keys don't start with HORIZON_PREFIX: %v", server.Keys())
	}
}

func TestThePrefixDefaultsToTheApplicationsName(t *testing.T) {
	client, server := newApp(t, defaultConfig())
	dispatch(t, client, SendInvoice{InvoiceID: 1})

	if !server.Exists("acme_horizon:pending_jobs") {
		t.Fatalf("got the keys %v, want acme_horizon:pending_jobs", server.Keys())
	}
}

func TestQueueClearForgetsTheQueuesPendingJobs(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	dispatch(t, client, SendInvoice{InvoiceID: 1})

	client.Command("horizon:clear redis").AssertSuccessful().AssertErrorOutputContains("Cleared 1 jobs")
	client.GetJSON("/horizon/api/jobs/pending").AssertJSONPath("jobs", []any{})
}

func TestForgetDeletesAFailedJob(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	id := dispatch(t, client, ChargeCard{CardID: 4})
	work(client)

	client.Command("horizon:forget " + string(id)).AssertSuccessful()
	client.GetJSON("/horizon/api/jobs/failed").AssertJSONPath("total", 0)
	client.AssertDatabaseMissing("failed_jobs", map[string]any{"job_id": string(id)})
	client.Command("horizon:forget " + string(id)).AssertFailed()
}

func TestForgetAllDeletesEveryFailedJob(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	dispatch(t, client, ChargeCard{CardID: 1})
	dispatch(t, client, ChargeCard{CardID: 2})
	work(client)

	client.Command("horizon:forget --all").AssertSuccessful().AssertErrorOutputContains("2 failed jobs deleted")
	client.GetJSON("/horizon/api/jobs/failed").AssertJSONPath("total", 0)
}

func TestSnapshotsFillTheMetrics(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	dispatch(t, client, SendInvoice{InvoiceID: 1})
	work(client)

	client.Command("horizon:snapshot").AssertSuccessful()
	client.GetJSON("/horizon/api/metrics/jobs/github.com/reusserdesign/laravel-go-horizon_test.SendInvoice").
		AssertJSONCount("", 1).
		AssertJSONPath("0.throughput", 1)
	client.GetJSON("/horizon/api/metrics/queues/default").AssertJSONPath("0.wait", 0)
	client.GetJSON("/horizon/api/stats").AssertJSONPath("queueWithMaxThroughput", "default")

	client.Command("horizon:snapshot").AssertSuccessful().AssertErrorOutputContains("in the last few minutes")
	client.Command("horizon:clear-metrics").AssertSuccessful()
	client.GetJSON("/horizon/api/metrics/jobs").AssertExactJSON([]any{})
}

func TestStatusIsInactiveWithoutAHorizonProcess(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	client.Command("horizon:status").AssertExitCode(2).AssertErrorOutputContains("inactive")
	client.GetJSON("/horizon/api/stats").AssertJSONPath("status", "inactive")
}

func TestBatchesAreListedWithTheirFailedJobs(t *testing.T) {
	client, _ := newApp(t, defaultConfig())
	batch, err := queue.NewBatch(SendInvoice{InvoiceID: 1}, ChargeCard{CardID: 2}).Name("Billing").AllowFailures().Dispatch(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	work(client)

	client.GetJSON("/horizon/api/batches").
		AssertJSONPath("batches.0.id", string(batch)).
		AssertJSONPath("batches.0.name", "Billing").
		AssertJSONPath("batches.0.totalJobs", 2).
		AssertJSONPath("batches.0.failedJobs", 1)
	client.GetJSON("/horizon/api/batches?query=Bill").AssertJSONCount("batches", 1)
	client.GetJSON("/horizon/api/batches?query=nothing").AssertJSONCount("batches", 0)
	client.GetJSON("/horizon/api/batches/"+string(batch)).
		AssertJSONPath("batch.progress", 50).
		AssertJSONCount("failedJobs", 1).
		AssertJSONPath("failedJobs.0.payload.data.batchId", string(batch))

	client.PostJSON("/horizon/api/batches/retry/"+string(batch), nil).AssertNoContent()
	client.GetJSON("/horizon/api/jobs/pending").AssertJSONPath("total", 1)
}

func TestAJobOnAnotherConnectionIsntRecorded(t *testing.T) {
	client, server := newApp(t, defaultConfig(), laraveltest.Queue("database"))
	dispatch(t, client, SendInvoice{InvoiceID: 1})
	client.Command("queue:work database --stop-when-empty").AssertSuccessful()

	if server.Exists("acme_horizon:recent_jobs") {
		t.Fatal("Horizon recorded a job of the database connection")
	}
}

func TestHorizonEventsAreDispatched(t *testing.T) {
	var events []string
	client, _ := newApp(t, defaultConfig(), laraveltest.OptionFunc(func(_ testing.TB, options *laravel.Options) {
		options.Listeners = append(options.Listeners,
			laravel.ListenAtDispatch(func(_ context.Context, e horizon.JobPushed) error {
				events = append(events, "pushed "+strings.Join(e.Tags, ","))
				return nil
			}),
			laravel.ListenAtDispatch(func(_ context.Context, e horizon.JobReserved) error { events = append(events, "reserved"); return nil }),
			laravel.ListenAtDispatch(func(_ context.Context, e horizon.JobCompleted) error {
				events = append(events, "completed")
				return nil
			}),
			laravel.ListenAtDispatch(func(_ context.Context, e horizon.JobFailed) error {
				events = append(events, "failed "+e.Err.Error())
				return nil
			}),
		)
	}))
	dispatch(t, client, SendInvoice{InvoiceID: 1})
	work(client)
	dispatch(t, client, ChargeCard{CardID: 2})
	work(client)

	want := []string{"pushed billing,invoice:1", "reserved", "completed", "pushed card:2", "reserved", "failed the card was declined"}
	if strings.Join(events, "|") != strings.Join(want, "|") {
		t.Fatalf("got the events %q, want %q", events, want)
	}
}

func TestABadSupervisorStopsTheApplication(t *testing.T) {
	for name, supervisors := range map[string][]horizon.Supervisor{
		"has no Name":    {{}},
		"is named twice": {{Name: "a"}, {Name: "a"}},
		"isn't a queue connection with the redis driver": {{Name: "a", Connection: "database"}},
		"has the balance":  {{Name: "a", Balance: "sideways"}},
		"has the strategy": {{Name: "a", Strategy: "vibes"}},
	} {
		_, err := laravel.New(laravel.Options{
			Config: laraveltest.Config(),
			Env:    config.NewEnv(nil),
			Packages: []laravel.Package{horizon.New(horizon.Config{
				Supervisors: func(string) []horizon.Supervisor { return supervisors },
			})},
		})
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("got %v, want an error that the supervisor %s", err, name)
		}
	}
}
