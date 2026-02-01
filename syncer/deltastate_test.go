package syncer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PowerDNS/lightningstream/lmdbenv/header"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeltaStateTracker_LoadSave(t *testing.T) {
	tmpdir, err := os.MkdirTemp("", "deltastate_test_")
	require.NoError(t, err)
	defer os.RemoveAll(tmpdir)

	l := logrus.WithField("test", "deltastate")

	// Create a new tracker
	tracker := NewDeltaStateTracker(tmpdir, "test", l)
	require.NoError(t, tracker.Load())

	// Initially empty
	assert.Equal(t, header.TxnID(0), tracker.GetLastSentTxnID())
	assert.True(t, tracker.GetLastFullTime().IsZero())

	// Set some state
	tracker.SetLastSent(100, "test_snapshot.pb.zstd", true)
	require.NoError(t, tracker.Save())

	// Verify state
	assert.Equal(t, header.TxnID(100), tracker.GetLastSentTxnID())
	assert.False(t, tracker.GetLastFullTime().IsZero())

	// Create a new tracker pointing to the same directory
	tracker2 := NewDeltaStateTracker(tmpdir, "test", l)
	require.NoError(t, tracker2.Load())

	// Should have loaded the same state
	assert.Equal(t, header.TxnID(100), tracker2.GetLastSentTxnID())
}

func TestDeltaStateTracker_ShouldSendFull(t *testing.T) {
	tmpdir, err := os.MkdirTemp("", "deltastate_test_")
	require.NoError(t, err)
	defer os.RemoveAll(tmpdir)

	l := logrus.WithField("test", "deltastate")
	tracker := NewDeltaStateTracker(tmpdir, "test", l)
	require.NoError(t, tracker.Load())

	forceFullInterval := time.Hour

	// First snapshot should always be full
	assert.True(t, tracker.ShouldSendFull(10, forceFullInterval))

	// Set a previous full snapshot
	tracker.SetLastSent(100, "test.pb.zstd", true)

	// Now should be able to send delta
	assert.False(t, tracker.ShouldSendFull(150, forceFullInterval))

	// If current TxnID is less than last sent, should send full (LMDB reset)
	assert.True(t, tracker.ShouldSendFull(50, forceFullInterval))

	// If current TxnID is 0 (unknown at call time), should NOT trigger reset check
	// This allows the caller to re-check once the actual TxnID is known
	assert.False(t, tracker.ShouldSendFull(0, forceFullInterval))
}

func TestDeltaStateTracker_ForceFullInterval(t *testing.T) {
	tmpdir, err := os.MkdirTemp("", "deltastate_test_")
	require.NoError(t, err)
	defer os.RemoveAll(tmpdir)

	l := logrus.WithField("test", "deltastate")
	tracker := NewDeltaStateTracker(tmpdir, "test", l)
	require.NoError(t, tracker.Load())

	// Use a very short interval for testing
	forceFullInterval := 10 * time.Millisecond

	// Set a previous full snapshot
	tracker.SetLastSent(100, "test.pb.zstd", true)

	// Immediately should be able to send delta
	assert.False(t, tracker.ShouldSendFull(150, forceFullInterval))

	// Wait for interval to expire
	time.Sleep(15 * time.Millisecond)

	// Now should require full snapshot
	assert.True(t, tracker.ShouldSendFull(150, forceFullInterval))
}

func TestDeltaStateTracker_Reset(t *testing.T) {
	tmpdir, err := os.MkdirTemp("", "deltastate_test_")
	require.NoError(t, err)
	defer os.RemoveAll(tmpdir)

	l := logrus.WithField("test", "deltastate")
	tracker := NewDeltaStateTracker(tmpdir, "test", l)
	require.NoError(t, tracker.Load())

	// Set some state
	tracker.SetLastSent(100, "test.pb.zstd", true)
	assert.Equal(t, header.TxnID(100), tracker.GetLastSentTxnID())

	// Reset
	tracker.Reset()

	// Should be empty again
	assert.Equal(t, header.TxnID(0), tracker.GetLastSentTxnID())
	assert.True(t, tracker.GetLastFullTime().IsZero())
}

func TestDeltaStateTracker_CorruptedFile(t *testing.T) {
	tmpdir, err := os.MkdirTemp("", "deltastate_test_")
	require.NoError(t, err)
	defer os.RemoveAll(tmpdir)

	// Write corrupted JSON (using the same filename pattern as the tracker)
	err = os.WriteFile(filepath.Join(tmpdir, deltaStateFilenamePrefix+"test.json"), []byte("not valid json"), 0644)
	require.NoError(t, err)

	l := logrus.WithField("test", "deltastate")
	tracker := NewDeltaStateTracker(tmpdir, "test", l)

	// Should not error, just start fresh
	require.NoError(t, tracker.Load())
	assert.Equal(t, header.TxnID(0), tracker.GetLastSentTxnID())
}

func TestDeltaStateTracker_DeltaAfterFull(t *testing.T) {
	tmpdir, err := os.MkdirTemp("", "deltastate_test_")
	require.NoError(t, err)
	defer os.RemoveAll(tmpdir)

	l := logrus.WithField("test", "deltastate")
	tracker := NewDeltaStateTracker(tmpdir, "test", l)
	require.NoError(t, tracker.Load())

	forceFullInterval := time.Hour

	// Send a full snapshot
	tracker.SetLastSent(100, "full.pb.zstd", true)
	fullTime := tracker.GetLastFullTime()

	// Send a delta
	tracker.SetLastSent(150, "delta.pb.zstd", false)

	// TxnID should be updated
	assert.Equal(t, header.TxnID(150), tracker.GetLastSentTxnID())

	// LastFullTime should NOT be updated (was a delta)
	assert.Equal(t, fullTime, tracker.GetLastFullTime())

	// Should still allow deltas
	assert.False(t, tracker.ShouldSendFull(200, forceFullInterval))
}
