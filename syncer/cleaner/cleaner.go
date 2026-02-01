package cleaner

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/PowerDNS/lightningstream/config"
	"github.com/PowerDNS/lightningstream/snapshot"
	"github.com/PowerDNS/lightningstream/utils"
	"github.com/PowerDNS/simpleblob"
	"github.com/samber/lo"
	"github.com/sirupsen/logrus"
)

// snapshotMetaInfo caches the delta-related metadata for a snapshot
type snapshotMetaInfo struct {
	LmdbTxnID     int64 // TxnID of this snapshot
	FromLmdbTxnID int64 // Base TxnID (0 = full snapshot, >0 = delta)
}

// IsDelta returns true if this snapshot is a delta (depends on a previous snapshot)
func (s snapshotMetaInfo) IsDelta() bool {
	return s.FromLmdbTxnID > 0
}

func New(name string, st simpleblob.Interface, cc config.Cleanup, logger logrus.FieldLogger) *Worker {
	return &Worker{
		st:               st,
		name:             name,
		prefix:           name + "__",
		l:                logger.WithField("component", "cleaner"),
		conf:             cc,
		ignoredFilenames: map[string]bool{},
		snapFirstSeen:    map[string]time.Time{},
		mu:               sync.Mutex{},
		lastByInstance:   map[string]time.Time{},
		snapshotMetaCache: map[string]snapshotMetaInfo{},
	}
}

// Worker performs a periodic cleanup of old snapshots. It cleans snapshots of
// all instances, not just itself.
type Worker struct {
	st               simpleblob.Interface
	name             string
	prefix           string
	l                logrus.FieldLogger
	ignoredFilenames map[string]bool
	snapFirstSeen    map[string]time.Time
	conf             config.Cleanup

	// mu protects lastByInstance and snapshotMetaCache
	mu sync.Mutex
	// lastByInstance tracks the last snapshot loaded by instance and
	// successfully committed to a snapshot, so that the cleaner can make safe
	// decisions about when to remove stale snapshots.
	lastByInstance map[string]time.Time
	// snapshotMetaCache caches the delta metadata for snapshots to avoid
	// re-downloading them on every cleanup run
	snapshotMetaCache map[string]snapshotMetaInfo
}

// SetCommitted records the snapshot time of the last snapshots loaded
// by instance that was subsequently incorporated in one of our own snapshots.
func (w *Worker) SetCommitted(last map[string]time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for instance, t := range last {
		w.lastByInstance[instance] = t
	}
}

// GetCommitted retrieves the snapshot time of the last snapshot loaded
// by instance that was subsequently incorporated in one of our own snapshots.
// If no snapshot was loaded for this instance, it will return a zero time.
func (w *Worker) GetCommitted(instance string) time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastByInstance[instance]
}

// getSnapshotMeta returns the cached metadata for a snapshot, or downloads
// and caches it if not available. Returns an error if the snapshot cannot be loaded.
// Uses streaming decompression with a limited buffer to avoid OOM on large snapshots.
func (w *Worker) getSnapshotMeta(ctx context.Context, filename string) (snapshotMetaInfo, error) {
	w.mu.Lock()
	if info, exists := w.snapshotMetaCache[filename]; exists {
		w.mu.Unlock()
		return info, nil
	}
	w.mu.Unlock()

	// Download and parse the snapshot metadata
	data, err := w.st.Load(ctx, filename)
	if err != nil {
		metricMetaLoadFailed.WithLabelValues(w.name).Inc()
		return snapshotMetaInfo{}, err
	}
	metricMetaLoadCalls.WithLabelValues(w.name).Inc()

	// Use streaming version to avoid OOM on large snapshots
	meta, err := snapshot.LoadMetaOnlyStreaming(data)
	if err != nil {
		return snapshotMetaInfo{}, err
	}

	info := snapshotMetaInfo{
		LmdbTxnID:     meta.LmdbTxnID,
		FromLmdbTxnID: meta.FromLmdbTxnID,
	}

	// Cache the result
	w.mu.Lock()
	w.snapshotMetaCache[filename] = info
	w.mu.Unlock()

	return info, nil
}

// clearMetaCache removes entries from the metadata cache for snapshots that
// no longer exist in storage
func (w *Worker) clearMetaCache(existingSnapshots map[string]bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for filename := range w.snapshotMetaCache {
		if !existingSnapshots[filename] {
			delete(w.snapshotMetaCache, filename)
		}
	}
	metricMetaCacheSize.WithLabelValues(w.name).Set(float64(len(w.snapshotMetaCache)))
}

func (w *Worker) Run(ctx context.Context) error {
	if !w.conf.Enabled {
		// If disabled, simply wait for the context to close
		<-ctx.Done()
		return context.Canceled
	}
	for {
		err := w.RunOnce(ctx, time.Now())
		if err != nil {
			w.l.WithError(err).Warn("Clean run failed")
		}
		if err = utils.SleepContextPerturb(ctx, w.conf.Interval); err != nil {
			return err
		}
	}
}

func (w *Worker) RunOnce(ctx context.Context, now time.Time) error {
	if !w.conf.Enabled {
		return nil
	}

	ls, err := w.st.List(ctx, w.prefix)
	metricListCalls.Inc()
	if err != nil {
		metricListFailed.Inc()
		return err
	}
	names := ls.Names()

	// Get a list of snapshots, ignoring files that are not snapshots
	var removalCandidates []snapshot.NameInfo // candidates for deletion
	seen := make(map[string]bool)
	for _, name := range names {
		if w.ignoredFilenames[name] {
			//r.l.WithField("filename", name).Debug("Ignored")
			continue
		}
		ni, err := snapshot.ParseName(name)
		if err != nil {
			w.l.WithError(err).WithField("filename", name).
				Debug("Skipping invalid filename")
			w.ignoredFilenames[name] = true
			continue
		}
		if ni.Kind != snapshot.KindSnapshot {
			continue
		}

		removalCandidates = append(removalCandidates, ni)
		seen[name] = true
	}
	nTotal := len(removalCandidates)

	// Clean old entries from the snapFirstSeen map (files that no longer appear
	// in the listing)
	var removeFromFirstSeen []string
	for name := range w.snapFirstSeen {
		if !seen[name] {
			removeFromFirstSeen = append(removeFromFirstSeen, name)
		}
	}
	for _, name := range removeFromFirstSeen {
		delete(w.snapFirstSeen, name)
	}

	const (
		doNotDelete        = false
		continueEvaluation = true
	)

	// Sort from newest to oldest, so that the first snapshot we see for an
	// instance is its most recent one.
	slices.SortFunc(removalCandidates, func(a, b snapshot.NameInfo) int {
		if a.Timestamp.After(b.Timestamp) { // 'less' in sort order if newer
			return -1
		} else if a.Timestamp.Before(b.Timestamp) {
			return 1
		}
		return 0
	})

	// Protect the newest snapshots, in case an instance is still downloading it.
	// We do not use the snapshot time, because the appearance of a snapshot can be
	// delayed due to multi-site syncing. Instead, we keep track when we have
	// first seen a snapshot in the listing, and only consider it for deletion
	// after that interval exceeds the threshold.
	seenInstances := make(map[string]bool)
	removalCandidates = lo.Filter(removalCandidates, func(ni snapshot.NameInfo, index int) bool {
		firstSeenTime, exists := w.snapFirstSeen[ni.FullName]
		if !exists {
			w.snapFirstSeen[ni.FullName] = now
			// Not setting seenInstances so that the previous newest snapshot
			// remains for at least one config Cleanup.Interval when a new one
			// just arrived.
			return doNotDelete
		}
		if now.Sub(firstSeenTime) <= w.conf.MustKeepInterval {
			seenInstances[ni.InstanceID] = true
			return doNotDelete
		}
		return continueEvaluation
	})

	// Remove older snapshots if we have seen very recent snapshots for that instance
	var tooOld []snapshot.NameInfo
	removalCandidates = lo.Filter(removalCandidates, func(ni snapshot.NameInfo, index int) bool {
		if !seenInstances[ni.InstanceID] {
			// Do not delete newest (first in list) snapshot for this instance
			seenInstances[ni.InstanceID] = true
			if now.Sub(ni.Timestamp) > w.conf.RemoveOldInstancesInterval {
				// Move to tooOld list to consider for stale instance cleanup below
				tooOld = append(tooOld, ni)
			}
			return doNotDelete
		}
		// This instance has newer snapshots that we keep.
		return continueEvaluation
	})

	// Delta chain protection: Keep at least one full snapshot per instance
	// plus all deltas that depend on it.
	//
	// First, check which instances already have a full snapshot being kept
	// (outside of removal candidates). If so, we don't need to protect the old chain.
	instanceHasKeptFull := make(map[string]bool)
	for instance := range seenInstances {
		// Find the newest snapshot for this instance that we're keeping
		// (it was filtered out earlier, so we need to check all snapshots)
		for _, name := range names {
			ni, err := snapshot.ParseName(name)
			if err != nil || ni.Kind != snapshot.KindSnapshot || ni.InstanceID != instance {
				continue
			}
			// Check if this is one we're keeping (not in removal candidates)
			isCandidate := false
			for _, rc := range removalCandidates {
				if rc.FullName == ni.FullName {
					isCandidate = true
					break
				}
			}
			if isCandidate {
				continue
			}
			// This snapshot is being kept - check if it's a full snapshot
			meta, err := w.getSnapshotMeta(ctx, ni.FullName)
			if err != nil {
				w.l.WithError(err).WithField("snapshot", ni.FullName).
					Debug("Could not load metadata for kept snapshot")
				continue
			}
			if !meta.IsDelta() {
				instanceHasKeptFull[instance] = true
				break
			}
		}
	}

	// Group remaining candidates by instance to find the delta chain base
	candidatesByInstance := make(map[string][]snapshot.NameInfo)
	for _, ni := range removalCandidates {
		candidatesByInstance[ni.InstanceID] = append(candidatesByInstance[ni.InstanceID], ni)
	}

	// For each instance, determine if we need to protect the delta chain
	protectedSnapshots := make(map[string]bool)
	for instance, candidates := range candidatesByInstance {
		// If we're already keeping a full snapshot for this instance,
		// we don't need to protect the old chain in candidates
		if instanceHasKeptFull[instance] {
			w.l.WithField("instance", instance).
				Debug("Instance already has a full snapshot being kept, not protecting old chain")
			continue
		}

		// Candidates are already sorted newest-first from the earlier sort
		// Find the most recent full snapshot
		var mostRecentFullIdx = -1
		var metaLoadFailed bool
		for i, ni := range candidates {
			meta, err := w.getSnapshotMeta(ctx, ni.FullName)
			if err != nil {
				w.l.WithError(err).WithField("snapshot", ni.FullName).
					Warn("Could not load snapshot metadata, protecting all candidates to be safe")
				// If we can't load metadata, we can't determine the delta chain.
				// Be conservative: protect all candidates to avoid breaking recovery.
				metaLoadFailed = true
				break
			}
			if !meta.IsDelta() {
				// Found a full snapshot
				mostRecentFullIdx = i
				break
			}
		}

		// If we couldn't load metadata, protect all candidates (conservative approach)
		if metaLoadFailed {
			w.l.WithField("instance", instance).
				Warn("Protecting all candidates due to metadata load failure")
			for _, ni := range candidates {
				protectedSnapshots[ni.FullName] = true
			}
			metricDeltaChainProtected.WithLabelValues(w.name, instance).Set(float64(len(candidates)))
			continue
		}

		if mostRecentFullIdx >= 0 {
			// Protect the full snapshot and all deltas that came after it
			// (which are earlier in the list since it's sorted newest-first)
			protectedCount := mostRecentFullIdx + 1
			for i := 0; i <= mostRecentFullIdx; i++ {
				protectedSnapshots[candidates[i].FullName] = true
			}
			metricDeltaChainProtected.WithLabelValues(w.name, instance).Set(float64(protectedCount))
			w.l.WithFields(logrus.Fields{
				"instance":      instance,
				"full_snapshot": candidates[mostRecentFullIdx].FullName,
				"protected":     protectedCount,
			}).Debug("Protecting delta chain")
		} else {
			// All snapshots in candidates are deltas - no full snapshot found.
			// This means the newest kept snapshot must be a delta too.
			// We need to protect the chain so receivers can recover.
			w.l.WithField("instance", instance).
				Warn("No full snapshot found in removal candidates, protecting all deltas")
			for _, ni := range candidates {
				protectedSnapshots[ni.FullName] = true
			}
			metricDeltaChainProtected.WithLabelValues(w.name, instance).Set(float64(len(candidates)))
		}
	}

	// Filter out protected snapshots
	removalCandidates = lo.Filter(removalCandidates, func(ni snapshot.NameInfo, index int) bool {
		if protectedSnapshots[ni.FullName] {
			return doNotDelete
		}
		return continueEvaluation
	})

	// Clean up the metadata cache for snapshots that no longer exist
	w.clearMetaCache(seen)

	// Everything that is still in the removalCandidates can now be deleted,
	// because we have determined there are newer snapshots for those instances,
	// we are skipping all the very recent ones, and we've protected the delta chain.
	nCleaned := 0
	nError := 0
	for _, ni := range removalCandidates {
		l := w.l.WithField("snapshot", ni.FullName)
		l.Debug("Cleaning old snapshot")
		metricDeleteCalls.WithLabelValues(w.name, "newer snapshot").Inc()
		if err := w.st.Delete(ctx, ni.FullName); err != nil {
			l.WithError(err).Warn("Could not delete old snapshot")
			metricDeleteFailed.Inc()
			nError++
			continue
		}
		nCleaned++
	}

	// Now consider the tooOld list with instances that are likely dead.
	// Removing them is only safe if recent snapshots have incorporated their
	// changes. The only safe way to determine if this is the case,
	// is to check if _this_ instance has both loaded and merged the snapshot,
	// and subsequently successfully committed a snapshot of its own.
	for _, ni := range tooOld {
		l := w.l.WithField("snapshot", ni.FullName)
		lastCommitted := w.GetCommitted(ni.InstanceID)
		if ni.Timestamp.After(lastCommitted) {
			// Newer than any snapshots we have merged and committed that
			// includes this version, so do not delete.
			l.Debug("Not cleaning stale snapshot, merge not proven yet")
			continue
		}
		metricDeleteCalls.WithLabelValues(w.name, "stale instance").Inc()
		if err := w.st.Delete(ctx, ni.FullName); err != nil {
			l.WithError(err).Warn("Could not delete old snapshot")
			metricDeleteFailed.Inc()
			nError++
			continue
		}
		l.WithField("instance", ni.InstanceID).Info(
			"Cleaning stale instance snapshot, merge proven")
		nCleaned++
	}

	w.l.WithFields(logrus.Fields{
		"cleaned": nCleaned,
		"failed":  nError,
		"total":   nTotal,
	}).Debug("Cleaning stats")

	return nil
}
