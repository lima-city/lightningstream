package syncer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/PowerDNS/lightningstream/lmdbenv/header"
	"github.com/sirupsen/logrus"
)

const (
	// receiverStateFilenamePrefix is the prefix for the file where receiver state is persisted.
	// The full filename is "_sync_receiver_state_{dbname}.json"
	receiverStateFilenamePrefix = "_sync_receiver_state_"
)

// ReceiverState tracks the receiver's delta chain state for persistence across restarts.
type ReceiverState struct {
	// LastLoadedTxnIDByInstance maps sender instance IDs to the last LMDB TxnID
	// we successfully loaded from that instance. This is used to validate delta
	// chains and avoid unnecessary full snapshot recovery after restarts.
	LastLoadedTxnIDByInstance map[string]header.TxnID `json:"last_loaded_txn_id_by_instance"`
}

// ReceiverStateTracker manages receiver state persistence for a syncer.
// This allows receivers to resume delta chain validation after restarts
// without needing to fetch full snapshots.
type ReceiverStateTracker struct {
	mu       sync.RWMutex
	state    ReceiverState
	filePath string
	l        logrus.FieldLogger
	dirty    bool // tracks if state has changed since last save
}

// NewReceiverStateTracker creates a new receiver state tracker.
// The state file is stored in the LMDB directory with the database name
// to ensure separate state tracking per database.
func NewReceiverStateTracker(lmdbPath string, dbName string, l logrus.FieldLogger) *ReceiverStateTracker {
	// Handle both directory paths and file paths (NoSubdir mode)
	dir := lmdbPath
	info, err := os.Stat(lmdbPath)
	if err == nil {
		if !info.IsDir() {
			dir = filepath.Dir(lmdbPath)
		}
	} else if os.IsNotExist(err) {
		base := filepath.Base(lmdbPath)
		if strings.Contains(base, ".") || base == "data.mdb" {
			dir = filepath.Dir(lmdbPath)
		}
	} else {
		l.WithError(err).WithField("path", lmdbPath).
			Warn("Could not stat LMDB path, using parent directory for receiver state")
		dir = filepath.Dir(lmdbPath)
	}

	filename := receiverStateFilenamePrefix + dbName + ".json"

	return &ReceiverStateTracker{
		filePath: filepath.Join(dir, filename),
		l:        l,
		state: ReceiverState{
			LastLoadedTxnIDByInstance: make(map[string]header.TxnID),
		},
	}
}

// Load reads the receiver state from disk.
// If the file doesn't exist or can't be parsed, returns without error
// and uses an empty state (which will trigger full snapshot recovery on first delta).
func (r *ReceiverStateTracker) Load() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	data, err := os.ReadFile(r.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			r.l.Debug("No existing receiver state file, starting fresh")
			return nil
		}
		r.l.WithError(err).Warn("Failed to read receiver state file, starting fresh")
		return nil
	}

	var state ReceiverState
	if err := json.Unmarshal(data, &state); err != nil {
		r.l.WithError(err).Warn("Failed to parse receiver state file, starting fresh")
		return nil
	}

	// Initialize the map if it's nil (shouldn't happen but be safe)
	if state.LastLoadedTxnIDByInstance == nil {
		state.LastLoadedTxnIDByInstance = make(map[string]header.TxnID)
	}

	r.state = state
	r.l.WithField("instances", len(state.LastLoadedTxnIDByInstance)).
		Debug("Loaded receiver state")

	return nil
}

// Save persists the receiver state to disk.
// Only writes if there are changes since the last save.
func (r *ReceiverStateTracker) Save() error {
	r.mu.Lock()
	if !r.dirty {
		r.mu.Unlock()
		return nil
	}
	state := r.state
	r.dirty = false
	r.mu.Unlock()

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	// Write atomically by writing to temp file and renaming
	tmpPath := r.filePath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}

	return os.Rename(tmpPath, r.filePath)
}

// GetLastLoadedTxnID returns the last loaded TxnID for a given instance.
// Returns 0 and false if no state exists for this instance.
func (r *ReceiverStateTracker) GetLastLoadedTxnID(instance string) (header.TxnID, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	txnID, exists := r.state.LastLoadedTxnIDByInstance[instance]
	return txnID, exists
}

// SetLastLoadedTxnID records the last loaded TxnID for an instance.
func (r *ReceiverStateTracker) SetLastLoadedTxnID(instance string, txnID header.TxnID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.LastLoadedTxnIDByInstance[instance] = txnID
	r.dirty = true
}

// GetAll returns a copy of all instance TxnID mappings.
func (r *ReceiverStateTracker) GetAll() map[string]header.TxnID {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string]header.TxnID, len(r.state.LastLoadedTxnIDByInstance))
	for k, v := range r.state.LastLoadedTxnIDByInstance {
		result[k] = v
	}
	return result
}

// SetAll replaces all instance TxnID mappings with the provided map.
// Used during initialization to sync with in-memory state.
func (r *ReceiverStateTracker) SetAll(m map[string]header.TxnID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state.LastLoadedTxnIDByInstance = make(map[string]header.TxnID, len(m))
	for k, v := range m {
		r.state.LastLoadedTxnIDByInstance[k] = v
	}
	r.dirty = true
}
