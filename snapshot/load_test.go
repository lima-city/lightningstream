package snapshot

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func BenchmarkDumpData_1M_entries(b *testing.B) {
	// Keep in mind that is basically just testing the compression speed,
	// as that is by far the bottleneck here now.
	const entries = 1_000_000
	snap := makeTestSnapshot(entries)
	var uncompressed uint64
	var compressed uint64
	b.ReportAllocs()
	b.ResetTimer()
	t := time.Now()
	for i := 0; i < b.N; i++ {
		data, st, err := DumpData(snap)
		if len(data) < 1*MB {
			b.Fatal("snapshot too small", len(data))
		}
		assert.NoError(b, err)
		uncompressed += uint64(st.ProtobufSize)
		compressed += uint64(st.CompressedSize)
	}
	dt := time.Since(t)
	b.StopTimer()
	b.ReportMetric(float64(uncompressed)/MB/dt.Seconds(), "uncompressed_MB/s")
	b.ReportMetric(float64(compressed)/MB/dt.Seconds(), "compressed_MB/s")
	b.ReportMetric(float64(b.N)/dt.Seconds(), "Mentries/s")
}

func TestLoadMetaOnly(t *testing.T) {
	// Create a snapshot with metadata
	snap := &Snapshot{
		FormatVersion: 1,
		Meta: Meta{
			LmdbTxnID:     12345,
			FromLmdbTxnID: 100, // delta snapshot
			InstanceID:    "test-instance",
		},
	}

	// Compress it
	data, _, err := DumpData(snap)
	require.NoError(t, err)

	// Test LoadMetaOnly
	meta, err := LoadMetaOnly(data)
	require.NoError(t, err)
	assert.Equal(t, int64(12345), meta.LmdbTxnID)
	assert.Equal(t, int64(100), meta.FromLmdbTxnID)
	assert.Equal(t, "test-instance", meta.InstanceID)
}

func TestLoadMetaOnlyStreaming(t *testing.T) {
	// Create a snapshot with metadata
	snap := &Snapshot{
		FormatVersion: 1,
		Meta: Meta{
			LmdbTxnID:     67890,
			FromLmdbTxnID: 0, // full snapshot
			InstanceID:    "streaming-test",
		},
	}

	// Compress it
	data, _, err := DumpData(snap)
	require.NoError(t, err)

	// Test LoadMetaOnlyStreaming
	meta, err := LoadMetaOnlyStreaming(data)
	require.NoError(t, err)
	assert.Equal(t, int64(67890), meta.LmdbTxnID)
	assert.Equal(t, int64(0), meta.FromLmdbTxnID)
	assert.Equal(t, "streaming-test", meta.InstanceID)
}

func TestLoadMetaOnlyStreaming_LargeSnapshot(t *testing.T) {
	// Create a large snapshot to ensure streaming works with truncated data
	const entries = 10_000
	snap := makeTestSnapshot(entries)
	snap.Meta.LmdbTxnID = 99999
	snap.Meta.FromLmdbTxnID = 88888
	snap.Meta.InstanceID = "large-snapshot-test"

	// Compress it
	data, _, err := DumpData(snap)
	require.NoError(t, err)

	// Ensure data is larger than maxMetaSize
	t.Logf("Compressed size: %d bytes", len(data))

	// Test LoadMetaOnlyStreaming - should work even with large snapshots
	meta, err := LoadMetaOnlyStreaming(data)
	require.NoError(t, err)
	assert.Equal(t, int64(99999), meta.LmdbTxnID)
	assert.Equal(t, int64(88888), meta.FromLmdbTxnID)
	assert.Equal(t, "large-snapshot-test", meta.InstanceID)
}

func TestLoadMetaOnlyStreaming_MatchesLoadMetaOnly(t *testing.T) {
	// Create a snapshot with full metadata
	snap := &Snapshot{
		FormatVersion: 1,
		Meta: Meta{
			LmdbTxnID:     11111,
			FromLmdbTxnID: 22222,
			InstanceID:    "consistency-test",
		},
	}

	data, _, err := DumpData(snap)
	require.NoError(t, err)

	// Both functions should return identical results
	meta1, err := LoadMetaOnly(data)
	require.NoError(t, err)

	meta2, err := LoadMetaOnlyStreaming(data)
	require.NoError(t, err)

	assert.Equal(t, meta1.LmdbTxnID, meta2.LmdbTxnID)
	assert.Equal(t, meta1.FromLmdbTxnID, meta2.FromLmdbTxnID)
	assert.Equal(t, meta1.InstanceID, meta2.InstanceID)
}
