// Package metrics registers the Prometheus metrics shared across the API server
// and worker process. Import this package for its side effects; the vars are
// the instrumentation points.
//
// Suggested alert rules (PromQL):
//
//	# DLQ intake > 1 % of processed documents over 5 min.
//	# clamp_min avoids division-by-zero when processed rate is 0 (e.g. idle system).
//	rate(dlq_entries_total[5m]) / clamp_min(rate(docs_processed_total[5m]), 1) > 0.01
//
//	# P95 reconciler stuck duration exceeds 10 minutes
//	histogram_quantile(0.95, rate(reconciler_stuck_duration_seconds_bucket[15m])) > 600
//
//	# Single device responsible for > 50 % of failures in last hour
//	topk(1, rate(docs_failed_by_device_total[1h])) /
//	  clamp_min(sum(rate(docs_failed_by_device_total[1h])), 1) > 0.5
//
//	# Queue depth above saturation threshold (tune to your SLO)
//	queue_length > 5000
//
//	# P95 end-to-end processing latency exceeds 2 minutes
//	histogram_quantile(0.95, rate(doc_processing_latency_seconds_bucket[10m])) > 120
//
//	# P95 queue-to-done latency exceeds 1 minute (worker throughput SLO)
//	histogram_quantile(0.95, rate(doc_queue_time_seconds_bucket[10m])) > 60
//
//	# Queue lag exceeds 5 minutes — work is accumulating faster than it drains
//	queue_lag_seconds > 300
//
//	# Stream has undelivered messages — consumers are behind the producer
//	stream_consumer_lag > 100
//
//	# PEL exceeds dynamic threshold proportional to cluster concurrency
//	stream_pel_size > (sum(worker_parse_concurrency) * 30)
//
// Cardinality: DocsFailedByDevice uses device_id as a label and is wrapped in
// a limitedCounterVec that caps distinct label values at 1000. The API also
// validates X-Device-ID (1–128 chars, alphanumeric/dash/underscore/dot) before
// the value reaches this metric. The cap is defence-in-depth: if validation is
// ever relaxed, any device IDs beyond 1000 unique values are bucketed as
// "_overflow" rather than creating new Prometheus series.
package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// ReconcilerStuckSeconds tracks how long documents sat in the stream
	// before the reconciler had to re-enqueue them. Use this histogram to
	// tune RECONCILE_STALE_THRESHOLD: if the P95 is consistently below your
	// threshold you can tighten it; if it approaches the threshold, widen it.
	ReconcilerStuckSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "reconciler_stuck_duration_seconds",
		Help:    "Time between a document's enqueued_at timestamp and when the reconciler re-enqueued it.",
		Buckets: []float64{30, 60, 120, 300, 600, 900, 1800, 3600},
	})

	// DLQEntriesTotal counts every document sent to the dead-letter queue.
	// A rising rate indicates systemic failures (broken parser, bad inputs).
	DLQEntriesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "dlq_entries_total",
		Help: "Total documents permanently failed and sent to the dead-letter queue.",
	})

	// DocsProcessedTotal counts every document that completed successfully.
	DocsProcessedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "docs_processed_total",
		Help: "Total documents successfully processed.",
	})

	// DocsFailedByDevice counts permanent failures attributed to each device.
	// Query topk(5, rate(docs_failed_by_device_total[1h])) to surface the
	// highest-failure devices — candidates for bad clients or malformed inputs.
	// Cardinality is capped at 1000 distinct device IDs; any beyond that are
	// bucketed as "_overflow" (see limitedCounterVec below).
	DocsFailedByDevice = newLimitedCounterVec(
		promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "docs_failed_by_device_total",
			Help: "Permanent document failures labelled by the originating device ID.",
		}, []string{"device_id"}),
		1000,        // cap — well above any legitimate device fleet
		"_overflow", // bucket for IDs beyond the cap
	)

	// QueueLength is the approximate number of messages currently in the work
	// stream (Redis XLEN). Use as a saturation / autoscaling signal. Note that
	// XLEN counts all retained entries including already-acknowledged ones;
	// the value is an upper bound on unprocessed work, not an exact count.
	// Updated by startMetricsPoller every 30 s.
	QueueLength = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "queue_length",
		Help: "Approximate number of messages in the work stream (XLEN). Upper bound on unprocessed work.",
	})

	// QueueLagSeconds is the age in seconds of the oldest document still
	// waiting to be processed (status 'pending' or 'queued'). This is the
	// north-star queue lag metric: it grows the moment processing falls behind
	// and returns to zero when the queue drains. Set to 0 when the queue is
	// empty. Updated by startMetricsPoller every 30 s.
	// Alert: queue_lag_seconds > 300  (5 min behind SLO)
	QueueLagSeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "queue_lag_seconds",
		Help: "Age in seconds of the oldest unprocessed document (status pending or queued). 0 when queue is empty.",
	})

	// StreamConsumerLag is the exact number of messages in the Redis stream
	// that have not yet been delivered to the workers consumer group (XINFO
	// GROUPS lag field, Redis 7.0+). Unlike queue_length (XLEN), this
	// excludes already-acknowledged entries and gives an exact count of
	// undelivered work. Only set when Redis >= 7.0 (lag field returns -1 on
	// older versions). Updated by startMetricsPoller every 30 s.
	StreamConsumerLag = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "stream_consumer_lag",
		Help: "Exact number of undelivered messages in the workers consumer group (XINFO GROUPS lag). Redis 7.0+ only.",
	})

	// StreamPELSize is the total number of messages delivered to the workers
	// consumer group but not yet acknowledged (XPENDING summary Count). A value
	// that grows over time indicates consumers are stuck or processing is slower
	// than delivery. Set to 0 when all delivered messages have been acked.
	// Updated by startMetricsPoller every 30 s.
	// Alert: stream_pel_size > (sum(worker_parse_concurrency) * 30)
	StreamPELSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "stream_pel_size",
		Help: "Total pending (delivered but unacknowledged) messages in the workers consumer group PEL. Rising value = stuck consumers.",
	})

	// WorkerParseConcurrency is set once at worker startup to cap(globalLimiter) —
	// the value of MAX_PARSE_CONCURRENCY (or runtime.NumCPU() if unset).
	// Prometheus aggregates sum(worker_parse_concurrency) across instances to
	// derive total cluster parallelism for the dynamic PEL alert threshold.
	// Only set by the worker binary; never touched by the API server.
	WorkerParseConcurrency = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "worker_parse_concurrency",
		Help: "MAX_PARSE_CONCURRENCY for this worker process (cap of globalLimiter). Sum across instances = total cluster parallelism.",
	})

	// DocProcessingLatency measures end-to-end time from document creation
	// (upload) to successful completion. This is the user-facing SLO metric:
	// how long does it actually take for a submitted PDF to be done?
	// Buckets cover 100 ms to 5 minutes to capture both fast and slow paths.
	DocProcessingLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "doc_processing_latency_seconds",
		Help:    "End-to-end latency from document creation (upload) to successful completion.",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300},
	})

	// DocQueueTimeSeconds measures time from when a document was enqueued into
	// the Redis stream (enqueued_at) to successful completion. Unlike
	// DocProcessingLatency (which starts at upload/creation), this isolates
	// pure worker throughput: queue wait + parse time, without upload delay.
	// Only observed when enqueued_at is set (always true on the happy path).
	// Alert: histogram_quantile(0.95, rate(doc_queue_time_seconds_bucket[10m])) > 60
	DocQueueTimeSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "doc_queue_time_seconds",
		Help:    "Latency from Redis enqueue (enqueued_at) to successful completion. Isolates worker throughput from upload delay.",
		Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300},
	})
)

// limitedCounterVec wraps a *prometheus.CounterVec and caps the number of
// distinct label values it will ever create. Once maxCardinality unique values
// have been seen, any new value is remapped to overflowValue.
// This is defence-in-depth: the API already validates device IDs, but this
// wrapper ensures a validation gap cannot trigger Prometheus cardinality explosion.
type limitedCounterVec struct {
	vec            *prometheus.CounterVec
	mu             sync.Mutex
	seen           map[string]struct{}
	maxCardinality int
	overflowValue  string
}

func newLimitedCounterVec(vec *prometheus.CounterVec, maxCardinality int, overflowValue string) *limitedCounterVec {
	return &limitedCounterVec{
		vec:            vec,
		seen:           make(map[string]struct{}, maxCardinality+1),
		maxCardinality: maxCardinality,
		overflowValue:  overflowValue,
	}
}

// Inc increments the counter for deviceID, or for the overflow bucket if the
// cardinality cap has been reached.
func (l *limitedCounterVec) Inc(deviceID string) {
	l.mu.Lock()
	effective := deviceID
	if _, ok := l.seen[deviceID]; !ok {
		if len(l.seen) < l.maxCardinality {
			l.seen[deviceID] = struct{}{}
		} else {
			effective = l.overflowValue
		}
	}
	l.mu.Unlock()
	l.vec.WithLabelValues(effective).Inc()
}
