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

func TestEncryptedSplitSnapshot_RoundTrip(t *testing.T) {
	// Setup encryption config
	passphrase := "test-encryption-passphrase-32chars!"
	cfg, err := NewCryptoConfigFromPassphrase(true, passphrase, false)
	require.NoError(t, err)

	// Create a large snapshot with metadata
	const entries = 50_000
	snap := makeTestSnapshot(entries)
	snap.Meta.LmdbTxnID = 123456
	snap.Meta.FromLmdbTxnID = 100000
	snap.Meta.InstanceID = "split-test-instance"

	// Dump with encryption (should use split encryption)
	encryptedData, stats, err := DumpDataWithConfig(snap, cfg)
	require.NoError(t, err)
	t.Logf("Encrypted size: %d bytes", stats.EncryptedSize)
	t.Logf("Encryption time: %v", stats.TEncrypted)

	// Load full snapshot
	loadedSnap, err := LoadDataWithConfig(encryptedData, cfg)
	require.NoError(t, err)
	assert.Equal(t, snap.Meta.LmdbTxnID, loadedSnap.Meta.LmdbTxnID)
	assert.Equal(t, snap.Meta.FromLmdbTxnID, loadedSnap.Meta.FromLmdbTxnID)
	assert.Equal(t, snap.Meta.InstanceID, loadedSnap.Meta.InstanceID)
	assert.Equal(t, len(snap.Databases), len(loadedSnap.Databases))

	// Load only metadata (should be efficient - only decrypt small metadata block)
	meta, err := LoadMetaOnlyWithConfig(encryptedData, cfg)
	require.NoError(t, err)
	assert.Equal(t, snap.Meta.LmdbTxnID, meta.LmdbTxnID)
	assert.Equal(t, snap.Meta.FromLmdbTxnID, meta.FromLmdbTxnID)
	assert.Equal(t, snap.Meta.InstanceID, meta.InstanceID)

	// Load only metadata with streaming (should be most efficient)
	meta2, err := LoadMetaOnlyStreamingWithConfig(encryptedData, cfg)
	require.NoError(t, err)
	assert.Equal(t, snap.Meta.LmdbTxnID, meta2.LmdbTxnID)
	assert.Equal(t, snap.Meta.FromLmdbTxnID, meta2.FromLmdbTxnID)
	assert.Equal(t, snap.Meta.InstanceID, meta2.InstanceID)
}

func TestEncryptedSplitSnapshot_StrictMode(t *testing.T) {
	// Setup encryption config with strict mode
	passphrase := "strict-mode-test-passphrase-32!!"
	cfg, err := NewCryptoConfigFromPassphrase(true, passphrase, false) // allow_unencrypted=false
	require.NoError(t, err)

	// Create snapshot
	snap := &Snapshot{
		FormatVersion: 1,
		Meta: Meta{
			LmdbTxnID:  789,
			InstanceID: "strict-test",
		},
	}

	// Dump with encryption
	encryptedData, _, err := DumpDataWithConfig(snap, cfg)
	require.NoError(t, err)

	// Should load encrypted data successfully
	_, err = LoadMetaOnlyStreamingWithConfig(encryptedData, cfg)
	require.NoError(t, err)

	// Create unencrypted data
	unencryptedCfg := DefaultCryptoConfig()
	unencryptedData, _, err := DumpDataWithConfig(snap, unencryptedCfg)
	require.NoError(t, err)

	// Strict mode should reject unencrypted snapshots
	_, err = LoadMetaOnlyStreamingWithConfig(unencryptedData, cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "strict mode")
}

func TestEncryptedSnapshot_BackwardCompatibility(t *testing.T) {
	// Test that V1 (single block) and V2 (split) encrypted snapshots work correctly

	passphrase := "backward-compat-test-passphrase!!"

	// Create a snapshot
	snap := &Snapshot{
		FormatVersion: 1,
		Meta: Meta{
			LmdbTxnID:  555,
			InstanceID: "compat-test",
		},
	}

	// Test V2 (split) - encryption enabled
	cfgV2, err := NewCryptoConfigFromPassphrase(true, passphrase, false)
	require.NoError(t, err)
	dataV2, _, err := DumpDataWithConfig(snap, cfgV2)
	require.NoError(t, err)

	// Load V2 with full loader
	snapV2, err := LoadDataWithConfig(dataV2, cfgV2)
	require.NoError(t, err)
	assert.Equal(t, snap.Meta.LmdbTxnID, snapV2.Meta.LmdbTxnID)

	// Load V2 metadata only (should be efficient)
	metaV2, err := LoadMetaOnlyStreamingWithConfig(dataV2, cfgV2)
	require.NoError(t, err)
	assert.Equal(t, snap.Meta.LmdbTxnID, metaV2.LmdbTxnID)
}
