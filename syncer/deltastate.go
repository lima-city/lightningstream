package syncer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/PowerDNS/lightningstream/lmdbenv/header"
	"github.com/sirupsen/logrus"
)

const (
	// deltaStateFilenamePrefix is the prefix for the file where delta state is persisted.
	// The full filename is "_sync_delta_state_{dbname}.json"
	deltaStateFilenamePrefix = "_sync_delta_state_"
)

// DeltaState tracks the state of delta snapshots for a single database.
type DeltaState struct {
	// LastSentTxnID is the LMDB TxnID of the last successfully uploaded snapshot.
	LastSentTxnID header.TxnID `json:"last_sent_txn_id"`

	// LastSentFilename is the filename of the last successfully uploaded snapshot.
	LastSentFilename string `json:"last_sent_filename"`

	// LastFullTime is the time when the last full snapshot was sent.
	// Used to determine when to force a new full snapshot.
	LastFullTime time.Time `json:"last_full_time"`
}

// DeltaStateTracker manages delta state persistence for a syncer.
type DeltaStateTracker struct {
	mu       sync.RWMutex
	state    DeltaState
	filePath string
	l        logrus.FieldLogger
}

// NewDeltaStateTracker creates a new delta state tracker.
// The state file is stored in the LMDB directory with the database name
// to ensure separate state tracking per database.
func NewDeltaStateTracker(lmdbPath string, dbName string, l logrus.FieldLogger) *DeltaStateTracker {
	// Handle both directory paths and file paths (NoSubdir mode)
	// In NoSubdir mode, lmdbPath is the path to the data file itself, not a directory.
	dir := lmdbPath
	info, err := os.Stat(lmdbPath)
	if err == nil {
		// Path exists
		if !info.IsDir() {
			// It's a file (NoSubdir mode), use the parent directory
			dir = filepath.Dir(lmdbPath)
		}
	} else if os.IsNotExist(err) {
		// Path doesn't exist yet. Could be:
		// 1. A directory that will be created (normal mode)
		// 2. A file path that will be created (NoSubdir mode)
		// Check if it looks like a file path (has an extension or known filename)
		base := filepath.Base(lmdbPath)
		if strings.Contains(base, ".") || base == "data.mdb" {
			// Looks like a file path, use parent directory
			dir = filepath.Dir(lmdbPath)
		}
		// Otherwise assume it's a directory that will be created
	} else {
		// Some other error (permission denied, etc.) - log and try parent as fallback
		l.WithError(err).WithField("path", lmdbPath).
			Warn("Could not stat LMDB path, using parent directory for delta state")
		dir = filepath.Dir(lmdbPath)
	}

	// Include database name in the filename to ensure separate state per db
	filename := deltaStateFilenamePrefix + dbName + ".json"

	return &DeltaStateTracker{
		filePath: filepath.Join(dir, filename),
		l:        l,
	}
}

// Load reads the delta state from disk.
// If the file doesn't exist or can't be parsed, returns an empty state.
func (d *DeltaStateTracker) Load() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	data, err := os.ReadFile(d.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			d.l.Debug("No existing delta state file, starting fresh")
			return nil
		}
		d.l.WithError(err).Warn("Failed to read delta state file, starting fresh")
		return nil
	}

	var state DeltaState
	if err := json.Unmarshal(data, &state); err != nil {
		d.l.WithError(err).Warn("Failed to parse delta state file, starting fresh")
		return nil
	}

	d.state = state
	d.l.WithFields(logrus.Fields{
		"last_sent_txn_id": state.LastSentTxnID,
		"last_full_time":   state.LastFullTime,
	}).Debug("Loaded delta state")

	return nil
}

// Save persists the delta state to disk.
func (d *DeltaStateTracker) Save() error {
	d.mu.RLock()
	state := d.state
	d.mu.RUnlock()

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	// Write atomically by writing to temp file and renaming
	tmpPath := d.filePath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}

	return os.Rename(tmpPath, d.filePath)
}

// GetLastSentTxnID returns the last successfully sent TxnID.
func (d *DeltaStateTracker) GetLastSentTxnID() header.TxnID {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.state.LastSentTxnID
}

// GetLastFullTime returns the time of the last full snapshot.
func (d *DeltaStateTracker) GetLastFullTime() time.Time {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.state.LastFullTime
}

// SetLastSent updates the state after a successful snapshot upload.
// If wasFull is true, LastFullTime is also updated.
func (d *DeltaStateTracker) SetLastSent(txnID header.TxnID, filename string, wasFull bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.state.LastSentTxnID = txnID
	d.state.LastSentFilename = filename
	if wasFull {
		d.state.LastFullTime = time.Now()
	}
}

// ShouldSendFull returns true if a full snapshot should be sent instead of a delta.
// This happens when:
// - No previous snapshot was sent (first run)
// - ForceFullInterval has been exceeded
// - Current TxnID is less than last sent (LMDB was reset)
func (d *DeltaStateTracker) ShouldSendFull(currentTxnID header.TxnID, forceFullInterval time.Duration) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()

	// First snapshot
	if d.state.LastSentTxnID == 0 {
		return true
	}

	// Force full interval exceeded
	if time.Since(d.state.LastFullTime) >= forceFullInterval {
		return true
	}

	// LMDB appears to have been reset (TxnID went backwards)
	// Skip this check if currentTxnID is 0 (unknown at call time - will be
	// re-checked in SendOnce after acquiring the actual TxnID)
	if currentTxnID > 0 && currentTxnID < d.state.LastSentTxnID {
		return true
	}

	return false
}

// Reset clears the delta state, forcing the next snapshot to be a full one.
func (d *DeltaStateTracker) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state = DeltaState{}
}
