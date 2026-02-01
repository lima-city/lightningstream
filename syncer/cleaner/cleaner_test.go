package cleaner

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/PowerDNS/lightningstream/config"
	"github.com/PowerDNS/lightningstream/snapshot"
	"github.com/PowerDNS/simpleblob/backends/memory"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mt(timeString string) time.Time {
	t, err := time.Parse("2006-01-02 15:04:05", timeString)
	if err != nil {
		panic(err)
	}
	return t
}

func snap(syncerName, instanceID, timeString string) string {
	return snapshot.Name(syncerName, instanceID, "G", mt(timeString))
}

var initialSnapshots = []string{
	// The top two are ignored, because we run a cleaner for the "test" prefix.
	snap("ignored", "old", "2020-01-01 01:00:00"),
	snap("ignored", "old", "2020-01-01 01:01:00"),
	snap("test", "a", "2020-01-30 08:00:00"),
	snap("test", "a", "2020-01-30 08:01:00"),
	snap("test", "a", "2020-01-30 08:02:00"),
	snap("test", "a", "2020-01-30 08:03:00"),
	snap("test", "old", "2020-01-01 06:00:00"),
	snap("test", "old", "2020-01-01 07:00:00"),
}

// createFullSnapshotData creates valid compressed snapshot data for a full snapshot.
// Each snapshot gets a unique TxnID based on the name hash to ensure proper ordering.
func createFullSnapshotData(t *testing.T, name string) []byte {
	// Use a simple hash of the name to generate unique TxnIDs
	var txnID int64
	for _, c := range name {
		txnID = txnID*31 + int64(c)
	}
	if txnID < 0 {
		txnID = -txnID
	}
	msg := &snapshot.Snapshot{
		FormatVersion: 1,
		Meta: snapshot.Meta{
			LmdbTxnID:     txnID,
			FromLmdbTxnID: 0, // Full snapshot
			InstanceID:    "test-instance",
		},
	}
	data, _, err := snapshot.DumpData(msg)
	require.NoError(t, err)
	return data
}

func TestWorker(t *testing.T) {
	st := memory.New()
	logger := logrus.New() // TODO: redirect to testing.T

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// We can control the clock in this test through the 'now' param
	w := New("test", st, config.Cleanup{
		Enabled:                    true,
		Interval:                   time.Minute, // not used in test
		MustKeepInterval:           10 * time.Minute,
		RemoveOldInstancesInterval: 7 * 24 * time.Hour,
	}, logger)

	addSnap := func(name string) {
		// Use valid full snapshot data so metadata can be loaded
		assert.NoError(t, st.Store(ctx, name, createFullSnapshotData(t, name)))
	}

	for _, name := range initialSnapshots {
		addSnap(name)
	}

	doRun := func(timeString string, expectedSnapshots []string) {
		// RunOnce with fake time
		now := mt(timeString)
		assert.NoError(t, w.RunOnce(ctx, now), timeString)

		// Get the new list of snapshots
		list, err := st.List(ctx, "")
		assert.NoError(t, err, timeString)

		// Check if it matches our expectations
		names := list.Names()
		sort.Strings(names)
		assert.Equal(t, expectedSnapshots, names, timeString)
	}

	// Service started later than 'a' snapshots.
	// After the initial run, nothing was changed yet, because we consider
	// the time interval since we have first seen a snapshot.
	doRun("2020-01-30 10:00:00", initialSnapshots)

	// Same one minute later
	doRun("2020-01-30 10:01:00", initialSnapshots)

	// Once 10 minutes (MustKeepInterval) pass, we see old snapshots being deleted
	doRun("2020-01-30 10:10:01", []string{
		snap("ignored", "old", "2020-01-01 01:00:00"),
		snap("ignored", "old", "2020-01-01 01:01:00"),
		//snap("test", "a", "2020-01-30 08:00:00"),
		//snap("test", "a", "2020-01-30 08:01:00"),
		//snap("test", "a", "2020-01-30 08:02:00"),
		snap("test", "a", "2020-01-30 08:03:00"),
		//snap("test", "old", "2020-01-01 06:00:00"),
		snap("test", "old", "2020-01-01 07:00:00"),
	})

	// If we add a more recent snapshot, that old one will not yet be deleted
	// on the first run in case it is being accessed.
	addSnap(snap("test", "a", "2020-01-30 10:10:50"))
	doRun("2020-01-30 10:11:00", []string{
		snap("ignored", "old", "2020-01-01 01:00:00"),
		snap("ignored", "old", "2020-01-01 01:01:00"),
		snap("test", "a", "2020-01-30 08:03:00"),
		snap("test", "a", "2020-01-30 10:10:50"),
		snap("test", "old", "2020-01-01 07:00:00"),
	})

	// But it will get deleted on the next run.
	doRun("2020-01-30 10:12:00", []string{
		snap("ignored", "old", "2020-01-01 01:00:00"),
		snap("ignored", "old", "2020-01-01 01:01:00"),
		//snap("test", "a", "2020-01-30 08:03:00"),
		snap("test", "a", "2020-01-30 10:10:50"),
		snap("test", "old", "2020-01-01 07:00:00"),
	})

	// Up until now the "old" instance snapshot was kept, even though
	// it exceeds RemoveOldInstancesInterval. This one is only deleted
	// after we explicitly mark it as loaded, and we have saved a new
	// snapshot ourselves. When this happened, SetCommitted is called by
	// the syncing code.
	w.SetCommitted(map[string]time.Time{
		"old": mt("2020-01-01 07:00:00"),
	})
	doRun("2020-01-30 10:13:00", []string{
		snap("ignored", "old", "2020-01-01 01:00:00"),
		snap("ignored", "old", "2020-01-01 01:01:00"),
		snap("test", "a", "2020-01-30 10:10:50"),
		//snap("test", "old", "2020-01-01 07:00:00"),
	})

	// Once we have indicated that a certain newer version has been committed,
	// any older versions for the stale instance will be cleaned, even if they
	// appear later.
	// But you need to wait for the MustKeepInterval before that happens, so
	// not yet here:
	addSnap(snap("test", "old", "2020-01-01 05:00:00"))
	doRun("2020-01-30 10:20:00", []string{
		snap("ignored", "old", "2020-01-01 01:00:00"),
		snap("ignored", "old", "2020-01-01 01:01:00"),
		snap("test", "a", "2020-01-30 10:10:50"),
		snap("test", "old", "2020-01-01 05:00:00"),
	})
	// But here:
	doRun("2020-01-30 10:30:01", []string{
		snap("ignored", "old", "2020-01-01 01:00:00"),
		snap("ignored", "old", "2020-01-01 01:01:00"),
		snap("test", "a", "2020-01-30 10:10:50"),
		//snap("test", "old", "2020-01-01 05:00:00"),
	})

}

// createSnapshotData creates valid compressed snapshot data with the given metadata
func createSnapshotData(t *testing.T, lmdbTxnID, fromLmdbTxnID int64) []byte {
	msg := &snapshot.Snapshot{
		FormatVersion: 1,
		Meta: snapshot.Meta{
			LmdbTxnID:     lmdbTxnID,
			FromLmdbTxnID: fromLmdbTxnID,
			InstanceID:    "test-instance",
		},
	}
	data, _, err := snapshot.DumpData(msg)
	require.NoError(t, err)
	return data
}

func TestWorker_DeltaChainProtection(t *testing.T) {
	st := memory.New()
	logger := logrus.New()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	w := New("test", st, config.Cleanup{
		Enabled:                    true,
		Interval:                   time.Minute,
		MustKeepInterval:           10 * time.Minute,
		RemoveOldInstancesInterval: 7 * 24 * time.Hour,
	}, logger)

	// Create snapshots with valid metadata:
	// - Full snapshot (TxnID=100, FromTxnID=0)
	// - Delta 1 (TxnID=150, FromTxnID=100)
	// - Delta 2 (TxnID=200, FromTxnID=150)
	// - Delta 3 (TxnID=250, FromTxnID=200)
	snapshots := []struct {
		name          string
		lmdbTxnID     int64
		fromLmdbTxnID int64
	}{
		{snap("test", "a", "2020-01-30 08:00:00"), 100, 0},   // Full
		{snap("test", "a", "2020-01-30 08:01:00"), 150, 100}, // Delta
		{snap("test", "a", "2020-01-30 08:02:00"), 200, 150}, // Delta
		{snap("test", "a", "2020-01-30 08:03:00"), 250, 200}, // Delta
	}

	for _, s := range snapshots {
		data := createSnapshotData(t, s.lmdbTxnID, s.fromLmdbTxnID)
		require.NoError(t, st.Store(ctx, s.name, data))
	}

	// First run - nothing deleted (MustKeepInterval not passed)
	now := mt("2020-01-30 10:00:00")
	require.NoError(t, w.RunOnce(ctx, now))

	list, err := st.List(ctx, "")
	require.NoError(t, err)
	assert.Len(t, list.Names(), 4, "All snapshots should still exist after first run")

	// After MustKeepInterval, the delta chain protection should keep:
	// - The full snapshot (oldest, but it's the base)
	// - All deltas that depend on it
	now = mt("2020-01-30 10:10:01")
	require.NoError(t, w.RunOnce(ctx, now))

	list, err = st.List(ctx, "")
	require.NoError(t, err)
	names := list.Names()
	sort.Strings(names)

	// All 4 snapshots should be protected because they form a delta chain
	assert.Len(t, names, 4, "All snapshots should be protected as part of delta chain")
	assert.Contains(t, names, snap("test", "a", "2020-01-30 08:00:00"), "Full snapshot should be protected")
	assert.Contains(t, names, snap("test", "a", "2020-01-30 08:01:00"), "Delta 1 should be protected")
	assert.Contains(t, names, snap("test", "a", "2020-01-30 08:02:00"), "Delta 2 should be protected")
	assert.Contains(t, names, snap("test", "a", "2020-01-30 08:03:00"), "Delta 3 should be protected")
}

func TestWorker_DeltaChainProtection_NewFullAllowsDeletion(t *testing.T) {
	st := memory.New()
	logger := logrus.New()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	w := New("test", st, config.Cleanup{
		Enabled:                    true,
		Interval:                   time.Minute,
		MustKeepInterval:           10 * time.Minute,
		RemoveOldInstancesInterval: 7 * 24 * time.Hour,
	}, logger)

	// Create initial chain:
	// - Full snapshot (TxnID=100)
	// - Delta 1 (TxnID=150)
	// - Delta 2 (TxnID=200)
	initialSnapshots := []struct {
		name          string
		lmdbTxnID     int64
		fromLmdbTxnID int64
	}{
		{snap("test", "a", "2020-01-30 08:00:00"), 100, 0},   // Full
		{snap("test", "a", "2020-01-30 08:01:00"), 150, 100}, // Delta
		{snap("test", "a", "2020-01-30 08:02:00"), 200, 150}, // Delta
	}

	for _, s := range initialSnapshots {
		data := createSnapshotData(t, s.lmdbTxnID, s.fromLmdbTxnID)
		require.NoError(t, st.Store(ctx, s.name, data))
	}

	// First run to register snapshots
	now := mt("2020-01-30 10:00:00")
	require.NoError(t, w.RunOnce(ctx, now))

	// Add a new full snapshot
	newFullName := snap("test", "a", "2020-01-30 10:05:00")
	data := createSnapshotData(t, 300, 0) // New full snapshot
	require.NoError(t, st.Store(ctx, newFullName, data))

	// Run again - new snapshot seen but protected by MustKeepInterval
	now = mt("2020-01-30 10:06:00")
	require.NoError(t, w.RunOnce(ctx, now))

	// After MustKeepInterval for the new full snapshot, old chain can be deleted
	now = mt("2020-01-30 10:16:00")
	require.NoError(t, w.RunOnce(ctx, now))

	list, err := st.List(ctx, "")
	require.NoError(t, err)
	names := list.Names()
	sort.Strings(names)

	// Only the new full snapshot should remain
	// The old full + deltas should be deleted because there's a newer full
	assert.Len(t, names, 1, "Only the new full snapshot should remain")
	assert.Contains(t, names, newFullName, "New full snapshot should be kept")
}
