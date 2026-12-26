package platform

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	HTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_duration_seconds", Help: "HTTP latency by route.",
		Buckets: []float64{.002, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	}, []string{"method", "route", "status"})
	SSEConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "sse_connections", Help: "Open SSE streams."})
	SSEDropped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "sse_location_dropped_total", Help: "Location updates coalesced for slow SSE clients."})
	LocationUpdates = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "location_updates_total", Help: "Rider pings by result: stored, duplicate, stale, invalid, unavailable."}, []string{"result"})
	OffersAnswered = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "offers_answered_total", Help: "Offers answered by riders."}, []string{"answer"})
	OffersStreamed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "offers_streamed_total", Help: "Offers sent over SSE by what found them: push, connect, or check (the push was lost or late)."}, []string{"cause"})
	DispatchLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "dispatch_latency_seconds", Help: "From READY to accepted by a rider.",
		Buckets: []float64{.1, .25, .5, 1, 2, 3, 5, 10, 20, 30, 45, 60, 120, 300}})
	SupportAnswers = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "support_answers_total", Help: "AI support answers by source."}, []string{"source"})
)

// WorkerMetrics are served only by the worker. The API would always report zero
// for them, which looks like an idle dispatcher.
var (
	WorkerMetrics = prometheus.NewRegistry()
	worker        = promauto.With(WorkerMetrics)

	DispatchOutcomes = worker.NewCounterVec(prometheus.CounterOpts{
		Name: "dispatch_outcomes_total", Help: "Dispatch attempts by outcome."}, []string{"outcome"})
	DispatchDuration = worker.NewHistogram(prometheus.HistogramOpts{
		Name: "dispatch_attempt_duration_seconds", Help: "Time to process one dispatch message."})
	FirstOfferLatency = worker.NewHistogram(prometheus.HistogramOpts{
		Name: "dispatch_first_offer_seconds", Help: "From READY to the first offer.",
		Buckets: []float64{.025, .05, .1, .25, .5, 1, 2, 3, 5, 10, 30, 60, 300}})
	OffersExpired = worker.NewCounter(prometheus.CounterOpts{
		Name: "offers_expired_total", Help: "Offers nobody answered in time."})
	DuplicateDeliveries = worker.NewCounterVec(prometheus.CounterOpts{
		Name: "dispatch_duplicate_deliveries_total", Help: "Messages redelivered after a crash, or with nothing left to do."}, []string{"kind"})
	PublishFailures = worker.NewCounter(prometheus.CounterOpts{
		Name: "dispatch_publish_failures_total", Help: "Jobs that could not be published to Redis and were rescheduled."})
	DeadLetters = worker.NewCounter(prometheus.CounterOpts{
		Name: "dispatch_dead_letters_total", Help: "Messages moved to the dead-letter stream."})
)
