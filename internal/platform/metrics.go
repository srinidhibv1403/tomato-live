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
	DispatchOutcomes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "dispatch_outcomes_total", Help: "Dispatch attempts by outcome."}, []string{"outcome"})
	DispatchDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "dispatch_attempt_duration_seconds", Help: "Time to process one dispatch message."})
	DeadLetters = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dispatch_dead_letters_total", Help: "Messages moved to the dead-letter stream."})
	SupportAnswers = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "support_answers_total", Help: "AI support answers by source."}, []string{"source"})
)
