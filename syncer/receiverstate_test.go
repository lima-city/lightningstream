package syncer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/PowerDNS/lightningstream/lmdbenv/header"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReceiverStateTracker_PersistAndReload(t *testing.T) {
	// Create a temporary directory for the test
	tmpDir, err := os.MkdirTemp("", "receiverstate_test")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	logger := logrus.New()
	logger.SetLevel(logrus.DebugLevel)

	// Create a tracker and set some state
	tracker1 := NewReceiverStateTracker(tmpDir, "testdb", logger)

	tracker1.SetLastLoadedTxnID("instance-a", 100)
	tracker1.SetLastLoadedTxnID("instance-b", 200)
	tracker1.SetLastLoadedTxnID("instance-c", 300)

	// Save the state
	err = tracker1.Save()
	require.NoError(t, err)

	// Verify the file was created
	stateFile := filepath.Join(tmpDir, "_sync_receiver_state_testdb.json")
	_, err = os.Stat(stateFile)
	require.NoError(t, err, "State file should exist")

	// Create a new tracker and load the state
	tracker2 := NewReceiverStateTracker(tmpDir, "testdb", logger)
	err = tracker2.Load()
	require.NoError(t, err)

	// Verify the state was loaded correctly
	txnID, exists := tracker2.GetLastLoadedTxnID("instance-a")
	assert.True(t, exists)
	assert.Equal(t, header.TxnID(100), txnID)

	txnID, exists = tracker2.GetLastLoadedTxnID("instance-b")
	assert.True(t, exists)
	assert.Equal(t, header.TxnID(200), txnID)

	txnID, exists = tracker2.GetLastLoadedTxnID("instance-c")
	assert.True(t, exists)
	assert.Equal(t, header.TxnID(300), txnID)

	// Verify unknown instance returns false
	_, exists = tracker2.GetLastLoadedTxnID("unknown-instance")
	assert.False(t, exists)
}

func TestReceiverStateTracker_NoSaveIfNotDirty(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "receiverstate_test")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	logger := logrus.New()
	tracker := NewReceiverStateTracker(tmpDir, "testdb", logger)

	// Save without any changes - should be a no-op
	err = tracker.Save()
	require.NoError(t, err)

	// File should not exist since nothing was dirty
	stateFile := filepath.Join(tmpDir, "_sync_receiver_state_testdb.json")
	_, err = os.Stat(stateFile)
	assert.True(t, os.IsNotExist(err), "State file should not exist when nothing was set")

	// Now set something and save
	tracker.SetLastLoadedTxnID("instance-a", 100)
	err = tracker.Save()
	require.NoError(t, err)

	// File should now exist
	_, err = os.Stat(stateFile)
	assert.NoError(t, err, "State file should exist after setting and saving")
}

func TestReceiverStateTracker_GetAll(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "receiverstate_test")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	logger := logrus.New()
	tracker := NewReceiverStateTracker(tmpDir, "testdb", logger)

	tracker.SetLastLoadedTxnID("instance-a", 100)
	tracker.SetLastLoadedTxnID("instance-b", 200)

	all := tracker.GetAll()
	assert.Len(t, all, 2)
	assert.Equal(t, header.TxnID(100), all["instance-a"])
	assert.Equal(t, header.TxnID(200), all["instance-b"])

	// Verify it's a copy (modifying it doesn't affect the tracker)
	all["instance-c"] = 300
	_, exists := tracker.GetLastLoadedTxnID("instance-c")
	assert.False(t, exists)
}

func TestReceiverStateTracker_LoadMissingFile(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "receiverstate_test")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	logger := logrus.New()
	tracker := NewReceiverStateTracker(tmpDir, "testdb", logger)

	// Load should not error when file doesn't exist
	err = tracker.Load()
	assert.NoError(t, err)

	// State should be empty
	all := tracker.GetAll()
	assert.Len(t, all, 0)
}

func TestReceiverStateTracker_LoadCorruptFile(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "receiverstate_test")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	// Create a corrupt state file
	stateFile := filepath.Join(tmpDir, "_sync_receiver_state_testdb.json")
	err = os.WriteFile(stateFile, []byte("not valid json"), 0644)
	require.NoError(t, err)

	logger := logrus.New()
	tracker := NewReceiverStateTracker(tmpDir, "testdb", logger)

	// Load should not error, just start fresh
	err = tracker.Load()
	assert.NoError(t, err)

	// State should be empty
	all := tracker.GetAll()
	assert.Len(t, all, 0)
}
