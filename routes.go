package horizon

import (
	"net/http"

	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// Routes registers the dashboard and its API on route, under Config.Path
// and on Config.Domain. Register calls it on the web group, unless
// Config.IgnoreRoutes is set, in which case call it yourself, such as
// inside a group of your own:
//
//	route.Middleware(admin.Only{}).Group(Horizon.Routes)
//
// The routes, their names, and their paths are Laravel's Horizon's.
func (h *Horizon) Routes(route *routing.Router) {
	h.mu.Lock()
	settings := h.routes
	h.mu.Unlock()
	if settings.path == "" {
		settings.path = "horizon"
	}
	if settings.domain != "" {
		route = route.Domain(settings.domain)
	}
	route = route.Prefix("/" + settings.path).Middleware(authorize{})
	if len(h.cfg.Middleware) > 0 {
		route = route.Middleware(h.cfg.Middleware...)
	}

	route.Group(func(route *routing.Router) {
		route.Prefix("/api").Group(func(route *routing.Router) {
			// Dashboard...
			route.Get("/stats", stats).Name("horizon.stats.index")

			// Workload...
			route.Get("/workload", workload).Name("horizon.workload.index")

			// Master supervisors...
			route.Get("/masters", masters).Name("horizon.masters.index")

			// Monitoring...
			route.Get("/monitoring", monitoringIndex).Name("horizon.monitoring.index")
			route.Post("/monitoring", monitoringStore).Name("horizon.monitoring.store")
			route.Get("/monitoring/{tag}", monitoringPaginate).Name("horizon.monitoring-tag.paginate")
			route.Delete("/monitoring/{tag...}", monitoringDestroy).Name("horizon.monitoring-tag.destroy")

			// Job metrics...
			route.Get("/metrics/jobs", jobMetricsIndex).Name("horizon.jobs-metrics.index")
			route.Get("/metrics/jobs/{id...}", jobMetricsShow).Name("horizon.jobs-metrics.show")

			// Queue metrics...
			route.Get("/metrics/queues", queueMetricsIndex).Name("horizon.queues-metrics.index")
			route.Get("/metrics/queues/{id...}", queueMetricsShow).Name("horizon.queues-metrics.show")

			// Batches...
			route.Get("/batches", batchesIndex).Name("horizon.jobs-batches.index")
			route.Get("/batches/{id}", batchesShow).Name("horizon.jobs-batches.show")
			route.Post("/batches/retry/{id}", batchesRetry).Name("horizon.jobs-batches.retry")

			// Jobs...
			route.Get("/jobs/pending", jobsList(pendingJobs)).Name("horizon.pending-jobs.index")
			route.Get("/jobs/completed", jobsList(completedJobs)).Name("horizon.completed-jobs.index")
			route.Get("/jobs/silenced", jobsList(silencedJobs)).Name("horizon.silenced-jobs.index")
			route.Get("/jobs/failed", failedIndex).Name("horizon.failed-jobs.index")
			route.Get("/jobs/failed/{id}", failedShow).Name("horizon.failed-jobs.show")
			route.Post("/jobs/retry/{id}", retryStore).Name("horizon.retry-jobs.show")
			route.Get("/jobs/{id}", jobShow).Name("horizon.jobs.show")
		})

		// Catch-all...
		route.Get("/", home).Name("horizon.index")
		route.Get("/{view...}", home)
	})
}

// authorize lets only the requests that Config.Authorize allows reach the
// dashboard. Without Authorize, only the local environment may.
type authorize struct{}

func (authorize) Handle(r *web.Request, next web.Next) *web.Response {
	in := from(r)
	allowed := in.cfg.appEnv == config.Local
	if in.cfg.Authorize != nil {
		allowed = in.cfg.Authorize(r)
	}
	if !allowed {
		return web.Abort(http.StatusForbidden)
	}

	return next(r)
}
