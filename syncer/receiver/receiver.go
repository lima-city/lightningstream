package receiver

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/PowerDNS/lightningstream/config"
	"github.com/PowerDNS/lightningstream/snapshot"
	"github.com/PowerDNS/lightningstream/status/healthtracker"
	"github.com/PowerDNS/lightningstream/syncer/events"
	"github.com/PowerDNS/lightningstream/syncer/hooks"
	"github.com/PowerDNS/lightningstream/utils"
	"github.com/PowerDNS/lightningstream/utils/climit"
	"github.com/PowerDNS/simpleblob"
	"github.com/c2h5oh/datasize"
	"github.com/sirupsen/logrus"
)

func New(st simpleblob.Interface, c config.Config, dbname string, l logrus.FieldLogger, inst string, ev *events.Events, h *hooks.Hooks) *Receiver {
	r := &Receiver{
		events:                 ev,
		hooks:                  h,
		st:                     st,
		c:                      c,
		lmdbname:               dbname,
		prefix:                 dbname + "__", // snapshot filename prefix
		l:                      l.WithField("component", "receiver"),
		ownInstance:            inst,
		lastNotifiedByInstance: make(map[string]snapshot.NameInfo),
		ignoredFilenames:       make(map[string]bool),
		snapshotsByInstance:    make(map[string]snapshot.Update),
		lastSeenByInstance:     make(map[string]snapshot.NameInfo),
		downloadersByInstance:  make(map[string]*Downloader),
		corruptSnapshots:       make(map[string]error),
		storageListHealth:      healthtracker.New(c.Health.StorageList, fmt.Sprintf("%s_storage_list", dbname), "list snapshots on storage backend"),
		storageLoadHealth:      healthtracker.New(c.Health.StorageLoad, fmt.Sprintf("%s_storage_load", dbname), "load a snapshot from storage backend"),

		decompressedSnapshotLimit: climit.New(
			dbname,
			"decompress",
			c.MemoryDecompressedSnapshots,
			l.WithField("token", "Decompress")),
		downloadSnapshotLimit: climit.New(
			dbname,
			"download",
			c.MemoryDownloadedSnapshots,
			l.WithField("token", "Download")),
	}

	if h.OtherUpdateSource != nil {
		r.otherUpdates = h.OtherUpdateSource()
	}

	return r
}

// Receiver monitors a storage backend, downloads updates and notifies the
// syncer.Syncer of new snapshots. When the Syncer gets around to handle a
// snapshot, it will offer the latest version available instead of the version
// that was available at the time of notification.
// It spawns per-instance Downloader goroutines to take care of the actual
// downloading.
type Receiver struct {
	events      *events.Events
	hooks       *hooks.Hooks
	st          simpleblob.Interface
	c           config.Config
	lmdbname    string
	prefix      string
	l           logrus.FieldLogger
	ownInstance string

	// Only set if hooks.OtherUpdateSource is set, may be nil
	otherUpdates <-chan snapshot.Update

	// Only accessed by Run goroutine
	lastNotifiedByInstance map[string]snapshot.NameInfo
	ignoredFilenames       map[string]bool

	// The following fields are protected by this mutex, because they
	// are accessed by multiple goroutines.
	mu                    sync.Mutex
	snapshotsByInstance   map[string]snapshot.Update
	lastSeenByInstance    map[string]snapshot.NameInfo
	downloadersByInstance map[string]*Downloader
	hasSnapshots          bool
	corruptSnapshots      map[string]error

	// Limit number of concurrent decompressed snapshots in memory
	decompressedSnapshotLimit *climit.ConcurrencyLimit
	downloadSnapshotLimit     *climit.ConcurrencyLimit

	// Health trackers
	storageListHealth *healthtracker.HealthTracker
	storageLoadHealth *healthtracker.HealthTracker
}

// Next returns the next remote snapshot.Update to process if there is one
// It is to be called by the Syncer.
func (r *Receiver) Next() (instance string, update snapshot.Update) {
	// Prioritize snapshots
	r.mu.Lock()
	for instance, update = range r.snapshotsByInstance {
		break // first is assigned to return values now
	}
	if instance != "" {
		// Consider handled
		delete(r.snapshotsByInstance, instance)
	}
	r.mu.Unlock()
	if instance != "" {
		return instance, update
	}

	// If no snapshots are ready, allow other updates (non-blocking).
	select {
	case u, ok := <-r.otherUpdates:
		if !ok {
			break // channel closed
		}
		return u.NameInfo.InstanceID, u
	default:
		// nothing available, or chan nil
	}

	return "", update
}

// HasSnapshots indicates if there are any snapshots in the storage backend
// for our prefix.
func (r *Receiver) HasSnapshots() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hasSnapshots
}

// SeenInstances returns all seen instance names.
// This includes our own instance, even if RunOnce was called with includingOwn
// set to false.
func (r *Receiver) SeenInstances() (names []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name := range r.lastSeenByInstance {
		names = append(names, name)
	}
	return names
}

// MarkCorrupt marks a snapshot as corrupt.
// We will ignore the filename in the future. This can cause a previous
// snapshot to be promoted to the latest for an instance, or for the instance
// to disappear from the SeenInstances() if this was the only remaining snapshot.
func (r *Receiver) MarkCorrupt(filename string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.corruptSnapshots[filename]; exists {
		return // already marked
	}
	r.corruptSnapshots[filename] = err
	r.l.WithField("filename", filename).WithError(err).Warn(
		"Snapshot marked as corrupt and will be ignored")
}

func (r *Receiver) Run(ctx context.Context) error {
	for {
		if err := r.RunOnce(ctx, false); err != nil {
			r.l.WithError(err).Error("Fetch error")
		}

		if err := utils.SleepContext(ctx, r.c.StoragePollInterval); err != nil {
			return err
		}
	}
}

func (r *Receiver) RunOnce(ctx context.Context, includingOwn bool) error {
	//r.l.Debug("RunOnce")
	st := r.st
	prefix := r.prefix

	// The result is ordered lexicographically
	ls, err := st.List(ctx, prefix)
	metricSnapshotsListCalls.Inc()
	if err != nil {
		metricSnapshotsListFailed.WithLabelValues(r.lmdbname).Inc()

		// Signal failure to health tracker
		r.storageListHealth.AddFailure(err)

		return fmt.Errorf("list snapshots: %w", err)
	}

	r.events.List.Publish(ls)

	// Update snapshot metrics
	// FIXME: May contain other file too now
	metricSnapshotsStorageCount.WithLabelValues(r.lmdbname).Set(float64(ls.Len()))
	metricSnapshotsStorageBytes.WithLabelValues(r.lmdbname).Set(float64(ls.Size()))

	// Signal success to health tracker
	r.storageListHealth.AddSuccess()

	names := ls.Names()

	// Update ignoredFilenames from corruptSnapshots.
	// Under normal circumstances the corruptSnapshots map should always be empty.
	r.mu.Lock()
	for filename := range r.corruptSnapshots {
		r.ignoredFilenames[filename] = true
	}
	r.mu.Unlock()

	// Create a new map of the latest snapshots by instance to replace the old map.
	// Note that this always includes our own instance, even if includingOwn is false,
	// which is important during startup in the sync loop.
	lastSeenByInstance := make(map[string]snapshot.NameInfo)
	for _, name := range names {
		if r.ignoredFilenames[name] {
			//r.l.WithField("filename", name).Debug("Ignored")
			continue
		}
		ni, err := snapshot.ParseName(name)
		if err != nil {
			r.l.WithError(err).WithField("filename", name).
				Debug("Skipping invalid filename")
			r.ignoredFilenames[name] = true
			continue
		}

		if ni.Kind != snapshot.KindSnapshot {
			continue
		}

		// Since the names are sorted alphabetically, this newer one will
		// always overwrite older ones.
		lastSeenByInstance[ni.InstanceID] = ni
	}

	now := time.Now()

	// This is safe, because it is a new map on every run
	r.events.LastSeenSnapshotByInstance.Publish(lastSeenByInstance)

	// It is safe to continue using the map after this, because the map is not
	// mutated from this point on.
	// This map is read by the Downloader.
	r.mu.Lock()
	r.lastSeenByInstance = lastSeenByInstance
	r.hasSnapshots = len(lastSeenByInstance) > 0
	r.mu.Unlock()

	for inst, ni := range lastSeenByInstance {
		//r.l.WithField("filename", ni.FullName).Debug("Considering")
		lastNotified := r.lastNotifiedByInstance[inst]
		if ni.FullName == lastNotified.FullName {
			//r.l.WithField("filename", ni.FullName).Debug("Already handled")
			continue // no change
		}

		if !includingOwn && inst == r.ownInstance {
			// Own instance. We only want these during startup.
			continue
		}

		age := now.Sub(ni.Timestamp)
		r.l.WithFields(logrus.Fields{
			"snapshot_instance": inst,
			"timestamp":         ni.TimestampString,
			"generation":        ni.GenerationID,
			"age":               age.Round(10 * time.Millisecond),
		}).Debug("New snapshot detected")

		metricSnapshotsLastReceivedTimestamp.WithLabelValues(r.lmdbname, inst).
			Set(float64(ni.Timestamp.UnixNano()) / 1e9)
		metricSnapshotsLastReceivedAge.WithLabelValues(r.lmdbname, inst).
			Observe(float64(age) / float64(time.Second))

		d := r.getDownloader(ctx, inst)
		d.NotifyNewSnapshot()
		r.lastNotifiedByInstance[inst] = ni
	}

	return nil
}

// FindHistoricalSnapshots finds historical snapshots for an instance to recover
// from a delta chain gap. It lists all snapshots, finds the most recent full snapshot,
// and returns NameInfo for that full snapshot plus all subsequent deltas in chronological order.
// The caller should load and apply these snapshots one at a time using LoadSnapshot to avoid
// holding too many memory tokens at once.
func (r *Receiver) FindHistoricalSnapshots(ctx context.Context, instance string) ([]snapshot.NameInfo, error) {
	l := r.l.WithField("snapshot_instance", instance)
	l.Info("Finding historical snapshots to recover from delta chain gap")

	// List all snapshots
	ls, err := r.st.List(ctx, r.prefix)
	if err != nil {
		return nil, fmt.Errorf("list snapshots: %w", err)
	}

	// Copy ignoredFilenames under lock to avoid data race
	r.mu.Lock()
	ignoredCopy := make(map[string]bool, len(r.ignoredFilenames))
	for k, v := range r.ignoredFilenames {
		ignoredCopy[k] = v
	}
	r.mu.Unlock()

	// Filter and parse snapshots for this instance
	var snapshots []snapshot.NameInfo
	for _, name := range ls.Names() {
		if ignoredCopy[name] {
			continue
		}
		ni, err := snapshot.ParseName(name)
		if err != nil {
			continue
		}
		if ni.Kind != snapshot.KindSnapshot {
			continue
		}
		if ni.InstanceID != instance {
			continue
		}
		snapshots = append(snapshots, ni)
	}

	if len(snapshots) == 0 {
		l.Warn("No snapshots found for instance")
		return nil, nil
	}

	// Snapshots are already sorted by name (which includes timestamp) from List()
	// They're in ascending order, so oldest first
	l.WithField("count", len(snapshots)).Debug("Found historical snapshots")

	// Download from newest to oldest to find the most recent full snapshot.
	// We use loadSnapshotMeta to avoid acquiring memory tokens during the scan.
	var fullSnapshotIdx = -1

	for i := len(snapshots) - 1; i >= 0; i-- {
		ni := snapshots[i]

		l.WithFields(logrus.Fields{
			"filename":  ni.FullName,
			"timestamp": ni.TimestampString,
			"index":     i,
		}).Debug("Checking snapshot for full/delta status")

		// Load just metadata to check if it's a full snapshot (no memory token held)
		meta, err := r.loadSnapshotMeta(ctx, ni)
		if err != nil {
			l.WithError(err).WithField("filename", ni.FullName).Warn("Failed to load snapshot metadata")
			continue
		}

		isDelta := meta.FromLmdbTxnID > 0

		if !isDelta {
			// Found a full snapshot!
			l.WithFields(logrus.Fields{
				"filename":  ni.FullName,
				"timestamp": ni.TimestampString,
			}).Info("Found full snapshot for recovery")
			fullSnapshotIdx = i
			break
		}
	}

	if fullSnapshotIdx < 0 {
		l.Warn("No full snapshot found in history")
		return nil, nil
	}

	// Return the full snapshot plus all subsequent deltas (in chronological order)
	result := snapshots[fullSnapshotIdx:]
	l.WithField("count", len(result)).Info("Found historical snapshots for recovery")
	return result, nil
}

// LoadSnapshot downloads and decompresses a single snapshot.
// The caller is responsible for calling Close() on the returned Update to release memory tokens.
func (r *Receiver) LoadSnapshot(ctx context.Context, ni snapshot.NameInfo) (snapshot.Update, error) {
	return r.loadSnapshot(ctx, ni)
}

// loadSnapshotMeta downloads a snapshot and returns just its metadata.
// This is used to check if a snapshot is full or delta without holding memory tokens.
// Uses streaming decompression with a limited buffer to avoid OOM on large snapshots.
func (r *Receiver) loadSnapshotMeta(ctx context.Context, ni snapshot.NameInfo) (*snapshot.Meta, error) {
	// Download the snapshot (we need to download to decompress and read metadata)
	data, err := r.st.Load(ctx, ni.FullName)
	if err != nil {
		r.storageLoadHealth.AddFailure(err)
		return nil, err
	}
	r.storageLoadHealth.AddSuccess()

	// Load just the metadata using streaming decompression to avoid OOM
	meta, err := snapshot.LoadMetaOnlyStreaming(data)
	if err != nil {
		r.MarkCorrupt(ni.FullName, err)
		return nil, err
	}

	return meta, nil
}

// loadSnapshot downloads and decompresses a single snapshot
func (r *Receiver) loadSnapshot(ctx context.Context, ni snapshot.NameInfo) (snapshot.Update, error) {
	// Limit number of downloaded compressed snapshots in memory
	downloadToken := r.downloadSnapshotLimit.Acquire()

	// Fetch the blob from the storage
	data, err := r.st.Load(ctx, ni.FullName)
	if err != nil {
		downloadToken.Release()
		return snapshot.Update{}, err
	}

	blobSize := datasize.ByteSize(len(data))

	// Limit number of decompressed snapshots in memory
	token := r.decompressedSnapshotLimit.Acquire()

	msg, err := snapshot.LoadData(data)
	if err != nil {
		token.Release()
		downloadToken.Release()
		r.MarkCorrupt(ni.FullName, err)
		return snapshot.Update{}, err
	}

	// Release the download token once we have decompressed
	data = nil
	downloadToken.Release()

	return snapshot.Update{
		Snapshot: msg,
		NameInfo: ni,
		BlobSize: blobSize,
		OnClose: func(u *snapshot.Update) {
			if u.Snapshot == nil {
				return
			}
			u.Snapshot = nil
			token.Release()
		},
	}, nil
}

func (r *Receiver) getDownloader(ctx context.Context, instance string) *Downloader {
	r.mu.Lock()
	defer r.mu.Unlock()

	d, exists := r.downloadersByInstance[instance]

	if exists {
		return d
	}

	d = &Downloader{
		r: r,
		l: r.l.WithFields(logrus.Fields{
			"component":         "downloader",
			"instance":          r.ownInstance,
			"snapshot_instance": instance,
		}),
		c:                 r.c,
		instance:          instance,
		lmdbname:          r.lmdbname,
		last:              snapshot.NameInfo{},
		newSnapshotSignal: make(chan struct{}, 1),
	}

	go func() {
		err := d.Run(ctx)
		if err != nil && err != context.Canceled {
			d.l.WithError(err).Warn("Run returned with an error")
		}
		d.l.Debug("Run exited")

		// Technically there is a race condition where the caller of getDownloader
		// would receive a Downloader that is in the process of exiting, but that
		// should never happen, because Downloaders are not expected to exit, unless
		// cancelled.
		r.mu.Lock()
		delete(r.downloadersByInstance, instance)
		r.mu.Unlock()
	}()

	r.downloadersByInstance[instance] = d

	return d
}
