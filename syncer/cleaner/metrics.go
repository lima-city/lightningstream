package cleaner

import (
	"github.com/prometheus/client_golang/prometheus"
)

var (
	metricListCalls = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "lightningstream_cleaner_list_calls_total",
			Help: "Number of cleaner list calls",
		},
	)
	metricListFailed = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "lightningstream_cleaner_list_failed_total",
			Help: "Number of cleaner failed list attempts",
		},
	)
	metricDeleteCalls = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_cleaner_delete_total",
			Help: "Number of cleaner delete calls",
		},
		[]string{"lmdb", "reason"},
	)
	metricDeleteFailed = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "lightningstream_cleaner_delete_failed_total",
			Help: "Number of failed cleaner delete calls",
		},
	)
	metricDeltaChainProtected = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "lightningstream_cleaner_delta_chain_protected",
			Help: "Number of snapshots protected as part of delta chain (per instance)",
		},
		[]string{"lmdb", "instance"},
	)
	metricMetaCacheSize = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "lightningstream_cleaner_meta_cache_size",
			Help: "Number of snapshot metadata entries in cache",
		},
		[]string{"lmdb"},
	)
	metricMetaLoadCalls = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_cleaner_meta_load_total",
			Help: "Number of snapshot metadata load operations",
		},
		[]string{"lmdb"},
	)
	metricMetaLoadFailed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "lightningstream_cleaner_meta_load_failed_total",
			Help: "Number of failed snapshot metadata load operations",
		},
		[]string{"lmdb"},
	)
)

func init() {
	prometheus.MustRegister(metricListCalls)
	prometheus.MustRegister(metricListFailed)
	prometheus.MustRegister(metricDeleteCalls)
	prometheus.MustRegister(metricDeleteFailed)
	prometheus.MustRegister(metricDeltaChainProtected)
	prometheus.MustRegister(metricMetaCacheSize)
	prometheus.MustRegister(metricMetaLoadCalls)
	prometheus.MustRegister(metricMetaLoadFailed)
}
