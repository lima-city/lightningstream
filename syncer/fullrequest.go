package syncer

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/PowerDNS/simpleblob"
	"github.com/sirupsen/logrus"
)

const (
	// fullRequestPrefix is the prefix for full snapshot request marker files
	fullRequestPrefix = "_request_full_"

	// fullRequestMarkerTTL is how long a request marker is valid
	// After this time, the marker is considered stale and ignored
	fullRequestMarkerTTL = 30 * time.Minute

	// DefaultMaxConsecutiveGaps is the default number of consecutive delta chain
	// gaps before we start requesting full snapshots more aggressively
	DefaultMaxConsecutiveGaps = 3
)

// FullRequestManager handles full snapshot request markers in storage.
// When a receiver detects a delta chain gap, it can write a marker requesting
// the sender to send a full snapshot. Senders check for these markers and
// honor them by sending a full snapshot instead of a delta.
type FullRequestManager struct {
	st         simpleblob.Interface
	dbName     string
	instanceID string
	l          logrus.FieldLogger
}

// NewFullRequestManager creates a new full request manager.
func NewFullRequestManager(st simpleblob.Interface, dbName, instanceID string, l logrus.FieldLogger) *FullRequestManager {
	return &FullRequestManager{
		st:         st,
		dbName:     dbName,
		instanceID: instanceID,
		l:          l,
	}
}

// RequestFull writes a marker to storage requesting a full snapshot from the
// specified sender instance. The marker includes a timestamp so senders can
// ignore stale requests.
func (m *FullRequestManager) RequestFull(ctx context.Context, senderInstance string) error {
	markerName := m.markerName(senderInstance, m.instanceID)
	// Marker content is just the timestamp - this allows senders to ignore old requests
	content := []byte(time.Now().UTC().Format(time.RFC3339))

	err := m.st.Store(ctx, markerName, content)
	if err != nil {
		m.l.WithError(err).WithFields(logrus.Fields{
			"sender_instance": senderInstance,
			"marker":          markerName,
		}).Warn("Failed to write full snapshot request marker")
		return err
	}

	m.l.WithFields(logrus.Fields{
		"sender_instance": senderInstance,
		"marker":          markerName,
	}).Info("Requested full snapshot from sender due to delta chain gap")

	metricDeltaFullRequests.WithLabelValues(m.dbName, senderInstance).Inc()
	return nil
}

// CheckRequests checks if any receivers have requested a full snapshot from
// this instance. Returns true if at least one valid (non-stale) request exists.
// Also cleans up any stale markers.
func (m *FullRequestManager) CheckRequests(ctx context.Context) (bool, error) {
	prefix := m.dbName + "/" + fullRequestPrefix + m.instanceID + "_"

	blobs, err := m.st.List(ctx, prefix)
	if err != nil {
		return false, fmt.Errorf("list full request markers: %w", err)
	}

	hasValidRequest := false
	now := time.Now()

	for _, blob := range blobs {
		// Load the marker to check its timestamp
		content, err := m.st.Load(ctx, blob.Name)
		if err != nil {
			m.l.WithError(err).WithField("marker", blob.Name).
				Debug("Failed to load full request marker, ignoring")
			continue
		}

		// Parse the timestamp
		ts, err := time.Parse(time.RFC3339, string(content))
		if err != nil {
			m.l.WithError(err).WithField("marker", blob.Name).
				Debug("Failed to parse full request marker timestamp, deleting")
			_ = m.st.Delete(ctx, blob.Name)
			continue
		}

		// Check if the marker is stale
		if now.Sub(ts) > fullRequestMarkerTTL {
			m.l.WithFields(logrus.Fields{
				"marker": blob.Name,
				"age":    now.Sub(ts).Round(time.Second),
			}).Debug("Deleting stale full request marker")
			_ = m.st.Delete(ctx, blob.Name)
			continue
		}

		// Extract requester instance from marker name for logging
		requesterInstance := m.extractRequesterInstance(blob.Name)
		m.l.WithFields(logrus.Fields{
			"requester_instance": requesterInstance,
			"marker_age":         now.Sub(ts).Round(time.Second),
		}).Info("Found valid full snapshot request")

		hasValidRequest = true
	}

	return hasValidRequest, nil
}

// ClearRequests removes all full snapshot request markers for this sender.
// Should be called after successfully sending a full snapshot.
func (m *FullRequestManager) ClearRequests(ctx context.Context) error {
	prefix := m.dbName + "/" + fullRequestPrefix + m.instanceID + "_"

	blobs, err := m.st.List(ctx, prefix)
	if err != nil {
		return fmt.Errorf("list full request markers: %w", err)
	}

	for _, blob := range blobs {
		if err := m.st.Delete(ctx, blob.Name); err != nil {
			m.l.WithError(err).WithField("marker", blob.Name).
				Warn("Failed to delete full request marker")
			// Continue deleting others
		}
	}

	if len(blobs) > 0 {
		m.l.WithField("count", len(blobs)).
			Debug("Cleared full snapshot request markers after sending full")
	}

	return nil
}

// markerName generates the marker filename for a request from receiver to sender.
// Format: {dbName}/_request_full_{senderInstance}_{receiverInstance}
func (m *FullRequestManager) markerName(senderInstance, receiverInstance string) string {
	return fmt.Sprintf("%s/%s%s_%s", m.dbName, fullRequestPrefix, senderInstance, receiverInstance)
}

// extractRequesterInstance extracts the requester instance ID from a marker name.
func (m *FullRequestManager) extractRequesterInstance(markerName string) string {
	// Format: {dbName}/_request_full_{senderInstance}_{receiverInstance}
	parts := strings.Split(markerName, "_")
	if len(parts) >= 1 {
		return parts[len(parts)-1]
	}
	return "unknown"
}

// GapTracker tracks consecutive delta chain gaps per sender instance.
// Used to implement adaptive recovery behavior.
// All methods are safe for concurrent use.
type GapTracker struct {
	mu sync.Mutex

	// consecutiveGaps tracks how many consecutive gaps we've seen per sender
	consecutiveGaps map[string]int

	// maxConsecutiveGaps is the threshold after which we request a full snapshot
	maxConsecutiveGaps int

	l logrus.FieldLogger
}

// NewGapTracker creates a new gap tracker.
func NewGapTracker(maxConsecutiveGaps int, l logrus.FieldLogger) *GapTracker {
	if maxConsecutiveGaps <= 0 {
		maxConsecutiveGaps = DefaultMaxConsecutiveGaps
	}
	return &GapTracker{
		consecutiveGaps:    make(map[string]int),
		maxConsecutiveGaps: maxConsecutiveGaps,
		l:                  l,
	}
}

// RecordGap records a delta chain gap from the specified sender.
// Returns true if the gap count has exceeded the threshold and a full
// snapshot should be requested.
func (t *GapTracker) RecordGap(senderInstance string) bool {
	t.mu.Lock()
	t.consecutiveGaps[senderInstance]++
	count := t.consecutiveGaps[senderInstance]
	t.mu.Unlock()

	t.l.WithFields(logrus.Fields{
		"sender_instance":    senderInstance,
		"consecutive_gaps":   count,
		"threshold":          t.maxConsecutiveGaps,
		"request_full":       count >= t.maxConsecutiveGaps,
	}).Debug("Recorded delta chain gap")

	return count >= t.maxConsecutiveGaps
}

// RecordSuccess records a successful snapshot load from the specified sender.
// This resets the consecutive gap counter for that sender.
func (t *GapTracker) RecordSuccess(senderInstance string) {
	t.mu.Lock()
	prevCount := t.consecutiveGaps[senderInstance]
	t.consecutiveGaps[senderInstance] = 0
	t.mu.Unlock()

	if prevCount > 0 {
		t.l.WithFields(logrus.Fields{
			"sender_instance": senderInstance,
			"previous_gaps":   prevCount,
		}).Debug("Reset consecutive gap counter after successful load")
	}
}

// GetGapCount returns the current consecutive gap count for a sender.
func (t *GapTracker) GetGapCount(senderInstance string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.consecutiveGaps[senderInstance]
}
