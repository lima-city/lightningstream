package syncer

import (
	"github.com/PowerDNS/lightningstream/lmdbenv/stats"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	lmdbCollector *stats.Collector

	metricSnapshotsLoaded = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_snapshots_generated_total",
			Help: "Number of snapshots generated",
		},
		[]string{"lmdb"},
	)
	metricSnapshotsLastTimestamp = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "lightningstream_syncer_snapshots_generated_last_unix_seconds",
			Help: "UNIX timestamp of last generated snapshot",
		},
		[]string{"lmdb"},
	)
	metricSnapshotsLastSize = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "lightningstream_syncer_snapshots_generated_last_size_bytes",
			Help: "Size of last generated snapshot in bytes",
		},
		[]string{"lmdb"},
	)
	metricSnapshotsStoreFailed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_snapshots_store_failed_attempts_total",
			Help: "Number of snapshot failed store attempts",
		},
		[]string{"lmdb"},
	)
	metricSnapshotsStoreFailedPermanently = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_snapshots_store_failed_permanently_total",
			Help: "Number of permanent snapshot store failures",
		},
		[]string{"lmdb"},
	)
	metricSnapshotsStoreCalls = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_snapshots_store_calls_total",
			Help: "Number of snapshot store calls",
		},
	)
	metricSnapshotsStoreBytes = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_snapshots_store_bytes_total",
			Help: "Number of bytes stored successfully",
		},
	)

	// Delta snapshot metrics
	metricDeltaSnapshotsSent = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_delta_snapshots_sent_total",
			Help: "Number of delta snapshots sent",
		},
		[]string{"lmdb"},
	)
	metricFullSnapshotsSent = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_full_snapshots_sent_total",
			Help: "Number of full snapshots sent",
		},
		[]string{"lmdb"},
	)
	metricDeltaChainGaps = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_delta_chain_gaps_total",
			Help: "Number of delta chain gaps detected (receiver side)",
		},
		[]string{"lmdb", "sender_instance"},
	)
	metricDeltaFullRequests = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_delta_full_requests_total",
			Help: "Number of full snapshot requests written to storage",
		},
		[]string{"lmdb", "sender_instance"},
	)
	metricDeltaFullRequestsHonored = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_syncer_delta_full_requests_honored_total",
			Help: "Number of full snapshot requests honored by sender",
		},
		[]string{"lmdb"},
	)
)

func init() {
	lmdbCollector = stats.NewCollector(false)
	prometheus.MustRegister(lmdbCollector)

	prometheus.MustRegister(metricSnapshotsLoaded)
	prometheus.MustRegister(metricSnapshotsLastTimestamp)
	prometheus.MustRegister(metricSnapshotsLastSize)
	prometheus.MustRegister(metricSnapshotsStoreFailed)
	prometheus.MustRegister(metricSnapshotsStoreFailedPermanently)
	prometheus.MustRegister(metricSnapshotsStoreCalls)
	prometheus.MustRegister(metricSnapshotsStoreBytes)

	// Delta snapshot metrics
	prometheus.MustRegister(metricDeltaSnapshotsSent)
	prometheus.MustRegister(metricFullSnapshotsSent)
	prometheus.MustRegister(metricDeltaChainGaps)
	prometheus.MustRegister(metricDeltaFullRequests)
	prometheus.MustRegister(metricDeltaFullRequestsHonored)
}
