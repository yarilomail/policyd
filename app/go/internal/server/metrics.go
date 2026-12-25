package server

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics are the Prometheus series of policyd.
type Metrics struct {
	Registry      *prometheus.Registry
	Requests      *prometheus.CounterVec
	Refusals      *prometheus.CounterVec
	BackendErrors *prometheus.CounterVec
	SQLCache      *prometheus.CounterVec
	RedisSkipped  prometheus.Counter
	Duration      *prometheus.HistogramVec
	ConnOpen      prometheus.Gauge
	ConnRefused   prometheus.Counter
}

// NewMetrics registers the series on a new registry.
func NewMetrics() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "yarilo_policyd_requests_total",
			Help: "Policy requests by direction, Postfix state and result.",
		}, []string{"direction", "state", "result"}),
		Refusals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "yarilo_policyd_refusals_total",
			Help: "Refusals by direction and the level of the limit that applied.",
		}, []string{"direction", "level"}),
		BackendErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "yarilo_policyd_backend_errors_total",
			Help: "Failed calls to a backend: redis gives the on_redis_error action, sql the global limit.",
		}, []string{"backend"}),
		SQLCache: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "yarilo_policyd_sql_cache_total",
			Help: "Limit lookups by result: hit (from the cache) or miss (a query to the database).",
		}, []string{"result"}),
		RedisSkipped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "yarilo_policyd_redis_skipped_total",
			Help: "Requests that got the on_redis_error action without a call to Redis, in redis_retry_after after a Redis failure.",
		}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "yarilo_policyd_request_duration_seconds",
			Help: "Time to answer one policy request.",
		}, []string{"direction"}),
		ConnOpen: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "yarilo_policyd_conn_open",
			Help: "Open policy connections.",
		}),
		ConnRefused: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "yarilo_policyd_conn_refused_total",
			Help: "Policy connections closed at once because conn_max were open.",
		}),
	}
	m.Registry.MustRegister(m.Requests, m.Refusals, m.BackendErrors, m.SQLCache, m.RedisSkipped, m.Duration, m.ConnOpen, m.ConnRefused,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}
