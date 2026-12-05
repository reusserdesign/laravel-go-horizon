package horizon

import (
	"cmp"
	"encoding/json/v2"
	"slices"
	"strconv"
	"strings"

	"go.laravel.com/web"
)

// The handlers of the dashboard's API, which answer as Laravel's Horizon's
// controllers do.

// stats answers GET /api/stats with the dashboard's key figures.
func stats(r *web.Request) *web.Response {
	in := from(r)
	failed, err := in.count(r, recentFailedJobs)
	if err != nil {
		return web.Fail(err)
	}
	recent, err := in.count(r, recentJobs)
	if err != nil {
		return web.Fail(err)
	}
	perMinute, err := in.jobsPerMinute(r)
	if err != nil {
		return web.Fail(err)
	}
	masters, err := in.masterRecords(r)
	if err != nil {
		return web.Fail(err)
	}
	supervisors, err := in.supervisorRecords(r)
	if err != nil {
		return web.Fail(err)
	}
	maxRuntime, err := in.latest(r, "runtime")
	if err != nil {
		return web.Fail(err)
	}
	maxThroughput, err := in.latest(r, "throughput")
	if err != nil {
		return web.Fail(err)
	}
	waits, err := in.waitTimes(r)
	if err != nil {
		return web.Fail(err)
	}

	var processes int64
	for _, s := range supervisors {
		for _, n := range s.Processes {
			processes += n
		}
	}
	paused := 0
	for _, m := range masters {
		if m.Status == "paused" {
			paused++
		}
	}
	status := "running"
	switch {
	case len(masters) == 0:
		status = "inactive"
	case paused == len(masters):
		status = "paused"
	}
	wait := map[string]int64{}
	if len(waits) > 0 {
		wait[waits[0].queue] = waits[0].seconds
	}

	return web.JSON(map[string]any{
		"failedJobs":             failed,
		"jobsPerMinute":          perMinute,
		"pausedMasters":          paused,
		"periods":                map[string]any{"failedJobs": minutes(in.cfg.trim.RecentFailed), "recentJobs": minutes(in.cfg.trim.Recent)},
		"processes":              processes,
		"queueWithMaxRuntime":    nullable(maxRuntime),
		"queueWithMaxThroughput": nullable(maxThroughput),
		"recentJobs":             recent,
		"status":                 status,
		"wait":                   wait,
	})
}

// workload answers GET /api/workload with each queue's work.
func workload(r *web.Request) *web.Response {
	w, err := from(r).workload(r)
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(w)
}

// masters answers GET /api/masters with the master supervisors by name,
// each with its supervisors, and an inactive entry for each supervisor of
// its environment that doesn't run.
func masters(r *web.Request) *web.Response {
	in := from(r)
	masters, err := in.masterRecords(r)
	if err != nil {
		return web.Fail(err)
	}
	supervisors, err := in.supervisorRecords(r)
	if err != nil {
		return web.Fail(err)
	}
	slices.SortFunc(supervisors, func(a, b supervisorRecord) int { return strings.Compare(a.Name, b.Name) })

	out := map[string]any{}
	for _, m := range masters {
		var list []any
		seen := map[string]bool{}
		for _, s := range supervisors {
			if s.Master == m.Name {
				list = append(list, s)
				seen[s.Name] = true
			}
		}
		planned, _ := in.supervisors(in.environment(m.Environment))
		for _, s := range planned {
			full := m.Name + ":" + s.Name
			if seen[full] {
				continue
			}
			list = append(list, map[string]any{
				"name": full, "master": m.Name, "status": "inactive", "processes": []any{},
				"options": map[string]any{"queue": strings.Join(s.Queues, ","), "balance": string(s.Balance)},
			})
		}
		if list == nil {
			list = []any{}
		}
		out[m.Name] = map[string]any{
			"name": m.Name, "environment": m.Environment, "pid": m.PID, "status": m.Status,
			"supervisors": list,
		}
	}

	return web.JSON(out)
}

// monitoringIndex answers GET /api/monitoring with the monitored tags and
// their jobs' counts.
func monitoringIndex(r *web.Request) *web.Response {
	in := from(r)
	tags, err := in.monitoring(r)
	if err != nil {
		return web.Fail(err)
	}
	out := []map[string]any{}
	for _, tag := range tags {
		count, err := in.tagCount(r, tag)
		if err != nil {
			return web.Fail(err)
		}
		failed, err := in.tagCount(r, "failed:"+tag)
		if err != nil {
			return web.Fail(err)
		}
		out = append(out, map[string]any{"tag": tag, "count": count + failed})
	}

	return web.JSON(out)
}

// monitoringStore answers POST /api/monitoring by monitoring the tag.
func monitoringStore(r *web.Request) *web.Response {
	tag := input(r, "tag")
	if tag == "" {
		return web.Invalid("tag", "The tag field is required.")
	}
	if err := from(r).monitor(r, tag); err != nil {
		return web.Fail(err)
	}

	return web.NoContent()
}

// monitoringPaginate answers GET /api/monitoring/{tag} with a page of the
// tag's jobs.
func monitoringPaginate(r *web.Request) *web.Response {
	in := from(r)
	tag := cmp.Or(r.URL.Query().Get("tag"), r.PathValue("tag"))
	start := queryInt(r, "starting_at", 0)
	ids, err := in.tagPage(r, tag, start, queryInt(r, "limit", 25))
	if err != nil {
		return web.Fail(err)
	}
	jobs, err := in.records(r, ids, start)
	if err != nil {
		return web.Fail(err)
	}
	total, err := in.tagCount(r, tag)
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(map[string]any{"jobs": decode(jobs), "total": total})
}

// monitoringDestroy answers DELETE /api/monitoring/{tag} by no longer
// monitoring the tag.
func monitoringDestroy(r *web.Request) *web.Response {
	if err := from(r).stopMonitoring(r, r.PathValue("tag")); err != nil {
		return web.Fail(err)
	}

	return web.NoContent()
}

func jobMetricsIndex(r *web.Request) *web.Response {
	jobs, err := from(r).measuredJobs(r)
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(jobs)
}

func jobMetricsShow(r *web.Request) *web.Response {
	snapshots, err := from(r).snapshotRecords(r, "job:"+r.PathValue("id"))
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(snapshots)
}

func queueMetricsIndex(r *web.Request) *web.Response {
	queues, err := from(r).measuredQueues(r)
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(queues)
}

func queueMetricsShow(r *web.Request) *web.Response {
	snapshots, err := from(r).snapshotRecords(r, "queue:"+r.PathValue("id"))
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(snapshots)
}

// jobsList answers with a page of the jobs of list, and their count.
func jobsList(list string) web.Handler {
	return func(r *web.Request) *web.Response {
		in := from(r)
		jobs, err := in.listed(r, list, queryInt(r, "starting_at", -1))
		if err != nil {
			return web.Fail(err)
		}
		total, err := in.count(r, list)
		if err != nil {
			return web.Fail(err)
		}

		return web.JSON(map[string]any{"jobs": decode(jobs), "total": total})
	}
}

// failedIndex answers GET /api/jobs/failed with a page of the failed jobs,
// or of the failed jobs with the tag in the query.
func failedIndex(r *web.Request) *web.Response {
	in := from(r)
	tag := r.URL.Query().Get("tag")
	start := queryInt(r, "starting_at", -1)
	if tag == "" {
		jobs, err := in.listed(r, failedJobs, start)
		if err != nil {
			return web.Fail(err)
		}
		total, err := in.count(r, failedJobs)
		if err != nil {
			return web.Fail(err)
		}

		return web.JSON(map[string]any{"jobs": decodeFailed(jobs), "total": total})
	}

	ids, err := in.tagPage(r, "failed:"+tag, start+1, jobsPerPage)
	if err != nil {
		return web.Fail(err)
	}
	jobs, err := in.records(r, ids, max(start, 0))
	if err != nil {
		return web.Fail(err)
	}
	total, err := in.tagCount(r, "failed:"+tag)
	if err != nil {
		return web.Fail(err)
	}

	return web.JSON(map[string]any{"jobs": decodeFailed(jobs), "total": total})
}

// failedShow answers GET /api/jobs/failed/{id} with the failed job.
func failedShow(r *web.Request) *web.Response {
	jobs, err := from(r).records(r, []string{r.PathValue("id")}, 0)
	if err != nil {
		return web.Fail(err)
	}
	if len(jobs) == 0 {
		return web.JSON([]any{})
	}

	return web.JSON(decodeFailed(jobs)[0])
}

// jobShow answers GET /api/jobs/{id} with the job.
func jobShow(r *web.Request) *web.Response {
	jobs, err := from(r).records(r, []string{r.PathValue("id")}, 0)
	if err != nil {
		return web.Fail(err)
	}
	if len(jobs) == 0 {
		return web.JSON([]any{})
	}

	return web.JSON(decode(jobs)[0])
}

// retryStore answers POST /api/jobs/retry/{id} by retrying the failed job.
func retryStore(r *web.Request) *web.Response {
	if err := from(r).retry(r, r.PathValue("id")); err != nil {
		return web.Fail(err)
	}

	return web.NoContent()
}

// decode returns records with their payloads decoded, and the batch the
// job belongs to as batchId in its data, where the dashboard links it.
func decode(records []record) []record {
	for _, r := range records {
		raw, _ := r["payload"].(string)
		var p map[string]any
		if json.Unmarshal([]byte(raw), &p) != nil {
			r["payload"] = nil
			continue
		}
		if batch, _ := p["batch"].(string); batch != "" {
			if data, ok := p["data"].(map[string]any); ok {
				data["batchId"] = batch
			}
		}
		if _, ok := p["tags"].([]any); !ok {
			p["tags"] = []any{}
		}
		r["payload"] = p
	}

	return records
}

// decodeFailed decodes records as decode does, with their retries newest
// first, and as their context the log values that the job was dispatched
// with, which the framework carries in its payload.
func decodeFailed(records []record) []record {
	for _, r := range decode(records) {
		r["context"] = nil
		if p, ok := r["payload"].(map[string]any); ok && p["context"] != nil {
			r["context"] = p["context"]
		}
		var retries []retry
		if raw, _ := r["retried_by"].(string); raw != "" {
			_ = json.Unmarshal([]byte(raw), &retries)
		}
		slices.SortStableFunc(retries, func(a, b retry) int { return cmp.Compare(b.RetriedAt, a.RetriedAt) })
		if retries == nil {
			retries = []retry{}
		}
		r["retried_by"] = retries
	}

	return records
}

// input returns the named field of the request's JSON or form body, or of
// its query string.
func input(r *web.Request, name string) string {
	var body map[string]any
	if r.IsJSON() {
		if err := r.JSONInto(&body); err == nil {
			if v, ok := body[name].(string); ok {
				return v
			}
		}
	} else if err := r.ParseForm(); err == nil && r.PostForm.Get(name) != "" {
		return r.PostForm.Get(name)
	}

	return r.URL.Query().Get(name)
}

func queryInt(r *web.Request, name string, fallback int) int {
	n, err := strconv.Atoi(r.URL.Query().Get(name))
	if err != nil {
		return fallback
	}

	return n
}

func nullable(s string) any {
	if s == "" {
		return nil
	}

	return s
}

func minutes(d interface{ Minutes() float64 }) int64 {
	return int64(d.Minutes())
}
