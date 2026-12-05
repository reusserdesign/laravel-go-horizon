package horizon

import (
	"cmp"
	"context"
	"strings"
	"time"

	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/web"
)

// batchesPerPage is how many batches each page of the batches screen holds.
const batchesPerPage = 50

// batchesContext returns ctx on the database connection that keeps the
// job batches.
func (in *instance) batchesContext(ctx context.Context) context.Context {
	if in.batches.Connection != "" {
		return db.Connection(ctx, in.batches.Connection)
	}

	return ctx
}

// batchIDs returns the IDs of a page of batches, newest first, before the
// ID before, whose name or ID holds search.
func (in *instance) batchIDs(ctx context.Context, search, before string) ([]string, error) {
	q := db.Table(cmp.Or(in.batches.Table, "job_batches")).OrderByDesc("id").Limit(batchesPerPage)
	if search != "" {
		pattern := "%" + strings.NewReplacer(`%`, `\%`, `_`, `\_`).Replace(search) + "%"
		q = q.WhereGroup(func(q *db.Query) *db.Query {
			return q.WhereLike("name", pattern, false).OrWhereLike("id", pattern, false)
		})
	}
	if before != "" {
		q = q.WhereLt("id", before)
	}

	return q.Pluck[string](in.batchesContext(ctx), "id")
}

// failedBatchJobs returns the IDs of a batch's jobs that failed for good.
func (in *instance) failedBatchJobs(ctx context.Context, id string) ([]string, error) {
	return db.Table(cmp.Or(in.batches.JobsTable, "job_batch_jobs")).
		WhereEq("batch_id", id).
		WhereEq("status", "failed").
		OrderBy("job_id").
		Pluck[string](in.batchesContext(ctx), "job_id")
}

// batchJSON is a batch as the batches screens read it.
func batchJSON(b *queue.Batch) map[string]any {
	iso := func(t *time.Time) any {
		if t == nil {
			return nil
		}

		return t.UTC().Format(time.RFC3339)
	}

	return map[string]any{
		"id":            string(b.ID),
		"name":          b.Name,
		"totalJobs":     b.TotalJobs,
		"pendingJobs":   b.PendingJobs,
		"processedJobs": b.ProcessedJobs(),
		"progress":      b.Progress(),
		"failedJobs":    b.FailedJobs,
		"options":       map[string]any{},
		"createdAt":     iso(&b.CreatedAt),
		"cancelledAt":   iso(b.CancelledAt),
		"finishedAt":    iso(b.FinishedAt),
	}
}

// batchesIndex answers GET /api/batches with a page of the batches. An
// application without job batch tables has none.
func batchesIndex(r *web.Request) *web.Response {
	in := from(r)
	batches := []map[string]any{}
	ids, err := in.batchIDs(r, r.URL.Query().Get("query"), r.URL.Query().Get("before_id"))
	if err != nil {
		return web.JSON(map[string]any{"batches": batches})
	}
	for _, id := range ids {
		b, ok, err := queue.FindBatch(r, queue.BatchID(id))
		if err != nil {
			return web.Fail(err)
		}
		if ok {
			batches = append(batches, batchJSON(b))
		}
	}

	return web.JSON(map[string]any{"batches": batches})
}

// batchesShow answers GET /api/batches/{id} with the batch and its failed
// jobs.
func batchesShow(r *web.Request) *web.Response {
	in := from(r)
	b, ok, err := queue.FindBatch(r, queue.BatchID(r.PathValue("id")))
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.JSON(map[string]any{"batch": nil, "failedJobs": nil})
	}
	ids, err := in.failedBatchJobs(r, string(b.ID))
	if err != nil {
		return web.Fail(err)
	}
	failed, err := in.records(r, ids, 0)
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(map[string]any{"batch": batchJSON(b), "failedJobs": decode(failed)})
}

// batchesRetry answers POST /api/batches/retry/{id} by retrying the
// batch's failed jobs that aren't retries themselves.
func batchesRetry(r *web.Request) *web.Response {
	in := from(r)
	ids, err := in.failedBatchJobs(r, r.PathValue("id"))
	if err != nil {
		return web.Fail(err)
	}
	failed, err := in.records(r, ids, 0)
	if err != nil {
		return web.Fail(err)
	}
	for _, job := range failed {
		if p, ok := parsePayload([]byte(asString(job["payload"]))); ok && p.retryOf() != "" {
			continue
		}
		if err := in.retry(r, asString(job["id"])); err != nil {
			return web.Fail(err)
		}
	}

	return web.NoContent()
}
