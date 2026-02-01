# Delta/Incremental Snapshots

Delta snapshots significantly reduce bandwidth and storage usage by sending only entries that changed since the last successful snapshot upload, rather than the entire database contents.

## Table of Contents

- [Overview](#overview)
- [Requirements](#requirements)
- [Configuration](#configuration)
- [How It Works](#how-it-works)
- [Upgrade Path](#upgrade-path)
- [Monitoring](#monitoring)
- [Error Scenarios and Recovery](#error-scenarios-and-recovery)
- [Performance Considerations](#performance-considerations)
- [Limitations](#limitations)
- [Troubleshooting](#troubleshooting)

## Overview

By default, Lightning Stream sends full database snapshots on every change. For large databases (e.g., 1.5GB per shard × 64 shards), this consumes significant bandwidth and storage.

Delta snapshots solve this by:
1. Tracking the LMDB transaction ID (TxnID) of the last successful upload
2. Filtering entries to include only those modified after that TxnID
3. Marking the snapshot with `FromLmdbTxnID` so receivers know it's a delta

### Benefits

- **Reduced bandwidth**: Only changed entries are transmitted
- **Reduced storage**: Delta snapshots are typically much smaller
- **Faster uploads**: Less data to compress and transmit
- **Lower costs**: Less S3/storage API calls and data transfer

### Trade-offs

- **Requires native schema**: Only works with `schema_tracks_changes: true`
- **Delta chain dependency**: Receivers must have all deltas in sequence
- **Periodic full snapshots**: Still required to allow recovery from chain breaks

## Requirements

Delta snapshots require:

1. **Native schema mode**: `schema_tracks_changes: true` in your LMDB configuration
2. **All instances upgraded**: Every Lightning Stream instance must be upgraded before enabling
3. **Persistent state directory**: The LMDB directory must be writable for state persistence

Delta snapshots are **not compatible** with:
- Shadow database mode (`schema_tracks_changes: false`)
- The `dupsort_hack` option

## Configuration

Add to your Lightning Stream configuration:

```yaml
delta_snapshots:
  # Enable delta snapshots (default: false)
  # WARNING: Only enable after ALL instances are upgraded
  enabled: true

  # Force a full snapshot at this interval (default: 1h)
  # This ensures receivers can recover from delta chain breaks
  force_full_interval: 1h
```

### Configuration Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `enabled` | bool | `false` | Enable delta snapshot mode |
| `force_full_interval` | duration | `1h` | Maximum time between full snapshots |

### Recommended Settings

For most deployments:

```yaml
delta_snapshots:
  enabled: true
  force_full_interval: 1h
```

For high-change-rate environments where delta chain breaks are more likely:

```yaml
delta_snapshots:
  enabled: true
  force_full_interval: 30m
```

For environments with very stable connectivity:

```yaml
delta_snapshots:
  enabled: true
  force_full_interval: 4h
```

## How It Works

### Sending Delta Snapshots

1. **State Tracking**: Lightning Stream maintains a state file per database (`_sync_delta_state_{dbname}.json`) in the LMDB directory tracking:
   - `last_sent_txn_id`: The LMDB TxnID of the last successful upload
   - `last_sent_filename`: The filename of that snapshot
   - `last_full_time`: When the last full snapshot was sent

2. **Delta Decision**: Before sending, the syncer decides full vs delta based on:
   - Is this the first snapshot? → Full
   - Has `force_full_interval` elapsed since last full? → Full
   - Did LMDB TxnID go backwards (reset)? → Full
   - Otherwise → Delta

3. **Filtering**: For delta snapshots, entries are filtered using the `FilterReadDBI` hook:
   ```go
   // Only include entries where TxnID > baseTxnID
   if entry.TxnID <= baseTxnID {
       skip entry
   }
   ```

4. **Metadata**: Delta snapshots have `FromLmdbTxnID` set in their metadata, indicating the base TxnID they build upon.

### Receiving Delta Snapshots

1. **Detection**: Receiver checks if `FromLmdbTxnID > 0` to identify deltas

2. **Chain Validation**: Before applying a delta, the receiver validates:
   ```
   delta.FromLmdbTxnID <= lastLoadedTxnID[instance]
   ```
   If there's a gap (the delta's base TxnID is higher than what the receiver has), the receiver attempts automatic recovery.

3. **Automatic Historical Recovery**: When a delta chain gap is detected, the receiver automatically:
   - Lists all snapshots for the sender instance in storage
   - Downloads from newest to oldest to find the most recent full snapshot
   - Loads the full snapshot plus all subsequent deltas in chronological order
   - Applies them in sequence to restore the delta chain

4. **Application**: Deltas use the same `strategy.Update()` as full snapshots, which merges entries without deleting missing keys.

### Delta State Files

Lightning Stream maintains two state files per database for delta snapshot support:

#### Sender State: `_sync_delta_state_{dbname}.json`

Location: `${LMDB_PATH}/_sync_delta_state_{dbname}.json`

Tracks the last sent snapshot for delta calculation:
```json
{
  "last_sent_txn_id": 12345,
  "last_sent_filename": "mydb__instance1__20260130-120000-000000000__GX.pb.zstd",
  "last_full_time": "2026-01-30T12:00:00Z"
}
```

This file is:
- Written atomically (write to `.tmp`, then rename)
- Loaded on syncer startup
- Updated after each successful snapshot upload
- Safe to delete (will trigger a full snapshot on next send)

#### Receiver State: `_sync_receiver_state_{dbname}.json`

Location: `${LMDB_PATH}/_sync_receiver_state_{dbname}.json`

Tracks the last loaded TxnID from each sender instance for delta chain validation:
```json
{
  "last_loaded_txn_id_by_instance": {
    "sender-instance-1": 12345,
    "sender-instance-2": 67890
  }
}
```

This file is:
- Written atomically (write to `.tmp`, then rename)
- Loaded on syncer startup
- Updated after each successful snapshot load
- **Enables efficient restarts**: Without this file, receivers would need to fetch full snapshots after every restart
- Safe to delete (will trigger historical recovery on next delta from each sender)

For example, if you have databases named `main` and `shard`, you'll have:
- `${LMDB_PATH}/_sync_delta_state_main.json` (sender state)
- `${LMDB_PATH}/_sync_receiver_state_main.json` (receiver state)
- `${LMDB_PATH}/_sync_delta_state_shard.json` (sender state)
- `${LMDB_PATH}/_sync_receiver_state_shard.json` (receiver state)

### Why Per-Database State Files?

When multiple databases (e.g., `main` and `shard`) share the same LMDB directory, each needs independent delta state tracking. Otherwise:
- A full snapshot for `shard` would update `last_full_time`, making `main` think it recently sent a full
- This could prevent `main` from ever sending a full snapshot when needed
- Chain recovery would fail for databases that didn't actually send a full

### Automatic Historical Recovery

When a receiver detects a delta chain gap (e.g., after restart or missed snapshots), it automatically attempts to recover:

1. **List snapshots**: Fetches all snapshots for the sender instance from storage
2. **Find full snapshot**: Downloads from newest to oldest until finding a full snapshot (one where `FromLmdbTxnID == 0`)
3. **Collect deltas**: Gathers all delta snapshots newer than the full snapshot
4. **Apply in order**: Applies the full snapshot, then each delta in chronological order

This means receivers can recover from most delta chain gaps without waiting for the sender's `force_full_interval` to elapse.

## Upgrade Path

**Important**: While upgrade safety is now built-in, you should still upgrade all instances before enabling delta snapshots for best results.

### Built-in Upgrade Safety

Delta snapshots use format version 4, which includes a compatibility check. If an old receiver (format version < 4) receives a delta snapshot, it will:

1. Check the `CompatVersion` field (set to 4 for deltas)
2. Reject the snapshot with error: `"snapshot requires format version 4+, we are version 3"`
3. **Stop syncing** rather than corrupt data

This turns what would be silent data corruption into a visible error. However, receivers will be unable to sync until upgraded.

### Safe Upgrade Procedure

1. **Upgrade all instances** to the version with delta support
2. **Verify** all instances are running the new version (check logs for `FormatVersion=4`)
3. **Enable** `delta_snapshots.enabled: true` in configuration
4. **Deploy** configuration to all instances
5. **Monitor** logs for delta/full snapshot distribution

### What Happens If You Enable Too Early

If delta snapshots are enabled before all instances are upgraded:
- Old receivers will reject delta snapshots with a format version error
- Syncing will stop for those receivers
- **No data corruption** - the safety mechanism prevents incorrect application
- Upgrade the remaining instances to resolve

### Rollback Procedure

If issues occur after enabling:

1. **Disable** `delta_snapshots.enabled: false` on all instances
2. **Delete** state files: `rm ${LMDB_PATH}/_sync_delta_state_*.json` on all instances
3. **Restart** all syncers

This forces all instances to send full snapshots.

## Monitoring

### Log Messages

**Successful delta send:**
```
level=info msg="Stored snapshot" snapshot_type=delta txnID=12350 ...
```

**Successful full send:**
```
level=info msg="Stored snapshot" snapshot_type=full txnID=12345 ...
```

**Delta chain gap detected (receiver):**
```
level=warning msg="Delta chain gap detected, skipping delta snapshot (waiting for full)"
  delta_base_txn_id=12340 last_loaded_txn_id=12300 snapshot_instance=other-instance
```

**LMDB reset detected (sender):**
```
level=info msg="LMDB TxnID went backwards, sending full snapshot instead of delta"
  current_txn_id=100 base_txn_id=12345
```

### Metrics to Watch

Monitor these patterns in your logs:

| Pattern | Healthy | Concerning |
|---------|---------|------------|
| `snapshot_type=delta` frequency | Most snapshots | Very few deltas |
| `snapshot_type=full` frequency | Periodic (per `force_full_interval`) | Every snapshot |
| "Delta chain gap" warnings | Rare/never | Frequent |
| Snapshot sizes | Deltas much smaller than fulls | Deltas same size as fulls |

### Prometheus Metrics

Delta-specific metrics:

- `lightningstream_syncer_delta_snapshots_sent_total`: Number of delta snapshots sent (by lmdb)
- `lightningstream_syncer_full_snapshots_sent_total`: Number of full snapshots sent (by lmdb)
- `lightningstream_syncer_delta_chain_gaps_total`: Delta chain gaps detected on receiver side (by lmdb, sender_instance)
- `lightningstream_syncer_delta_full_requests_total`: Full snapshot requests written to storage (by lmdb, sender_instance)
- `lightningstream_syncer_delta_full_requests_honored_total`: Full snapshot requests honored by sender (by lmdb)

Existing metrics that also help monitor delta behavior:

- `lightningstream_syncer_snapshots_generated_last_size_bytes`: Compare sizes over time
- `lightningstream_syncer_snapshots_store_bytes_total`: Track total bandwidth

## Error Scenarios and Recovery

### Scenario 1: Delta Chain Break

**Symptoms:**
- Receiver logs: `"Delta chain gap or fresh start detected"`
- Data appears stale on the affected receiver (until recovery completes)

**Cause:**
- Network issues caused missed snapshots
- Receiver was down during delta uploads
- Storage cleanup removed intermediate snapshots
- Receiver state file was deleted or corrupted

**Recovery:**
- Automatic (primary): The receiver automatically fetches historical snapshots from storage, finds the most recent full snapshot, and applies it plus any subsequent deltas
- Automatic (fallback): If historical recovery fails, waits for the next full snapshot (per `force_full_interval`)
- Manual: Delete sender's `_sync_delta_state_{dbname}.json` and restart to force an immediate full snapshot

### Scenario 2: State File Corruption

**Symptoms:**
- Log warning: `"Failed to parse delta state file, starting fresh"`
- Next snapshot will be a full snapshot

**Cause:**
- Disk corruption
- Partial write (power loss during write)
- Manual editing error

**Recovery:**
- Automatic: Lightning Stream starts fresh, sends full snapshot
- No action required

### Scenario 3: LMDB Reset/Restore

**Symptoms:**
- Log: `"LMDB TxnID went backwards, sending full snapshot instead of delta"`

**Cause:**
- LMDB was restored from backup
- LMDB was recreated
- Database corruption recovery

**Recovery:**
- Automatic: Full snapshot is sent
- No action required

### Scenario 4: Mixed Version Deployment

**Symptoms:**
- Data loss on old receivers
- Missing entries that should exist
- Inconsistent data between instances

**Cause:**
- Delta snapshots enabled before all instances upgraded

**Recovery:**
1. Immediately disable delta snapshots on all senders
2. Identify affected receivers (old version)
3. Restore from backup or re-sync from a known-good source
4. Complete the upgrade of all instances
5. Re-enable delta snapshots

### Scenario 5: Persistent Delta Chain Failures

**Symptoms:**
- Receiver consistently logs delta chain gaps
- Historical recovery keeps failing (no full snapshot available)
- Data never syncs despite sender operating normally

**Cause:**
- `force_full_interval` too long
- High packet loss or network instability
- Storage backend issues
- Full snapshots getting cleaned up before receivers can use them

**Recovery:**
1. The receiver will automatically request a full snapshot from the sender after multiple consecutive gaps (default: 3)
2. Reduce `force_full_interval` (e.g., to 15-30 minutes)
3. Investigate network/storage issues
4. Consider disabling deltas for this instance pair

### Scenario 6: State File Permission Issues

**Symptoms:**
- Log warning: `"Failed to save delta state"`
- Every snapshot is a full snapshot (no delta benefit)

**Cause:**
- LMDB directory not writable
- Disk full
- Permission changes

**Recovery:**
1. Check directory permissions: `ls -la ${LMDB_PATH}/`
2. Ensure the Lightning Stream process can write to the directory
3. Check disk space: `df -h ${LMDB_PATH}`

### Scenario 7: Full Snapshot Request Mechanism

**How it works:**
When a receiver detects multiple consecutive delta chain gaps from the same sender (default threshold: 3), it writes a request marker to storage asking that sender to send a full snapshot.

**Marker location:** `{dbname}/_request_full_{sender_instance}_{receiver_instance}`

**Behavior:**
- Senders check for these markers before deciding delta vs full
- If a valid (non-stale) request exists, the sender sends a full snapshot
- After sending a full, the sender clears all request markers
- Request markers expire after 30 minutes to prevent stale requests

**Monitoring:**
- `lightningstream_syncer_delta_full_requests_total`: Requests written by receivers
- `lightningstream_syncer_delta_full_requests_honored_total`: Requests honored by senders

## Performance Considerations

### Memory Usage

Delta snapshots typically use less memory because:
- Fewer entries to serialize
- Smaller protobuf messages
- Less compression work

### CPU Usage

- Filtering adds minimal CPU overhead (simple TxnID comparison)
- Compression is faster due to smaller payloads
- Overall CPU usage typically decreases

### Storage Backend

- Fewer bytes uploaded per snapshot
- Same number of API calls (one per snapshot)
- The cleanup routine is delta-aware and will not delete snapshots that are part of an active delta chain

### Cleanup and Delta Chain Protection

The cleaner is aware of delta snapshots and automatically protects the delta chain:

1. **At least one full snapshot is always kept** per instance
2. **All deltas that depend on that full are protected** from deletion
3. **Once a new full snapshot exists**, the old chain can be deleted

This means:
- Receivers can always recover from delta chain gaps by fetching historical snapshots
- Storage doesn't grow unbounded - old chains are cleaned once a new full exists
- The cleaner downloads and caches snapshot metadata to determine full vs delta status

**Metrics for monitoring cleanup:**
- `lightningstream_cleaner_delta_chain_protected`: Number of snapshots protected per instance
- `lightningstream_cleaner_meta_cache_size`: Size of the metadata cache

### Optimal `force_full_interval`

| Scenario | Recommended Interval |
|----------|---------------------|
| Stable network, few changes | 2-4 hours |
| Normal operations | 1 hour (default) |
| High change rate | 30 minutes |
| Unreliable network | 15-30 minutes |
| Very large databases | 1-2 hours (full snapshots are expensive) |

## Limitations

1. **Native schema only**: Requires `schema_tracks_changes: true`

2. **No retroactive deltas**: Cannot convert existing full-only deployment to deltas without a sync cycle

3. **Chain dependency**: Missing a delta triggers automatic historical recovery. If that fails (e.g., no full snapshot in storage), it requires waiting for the next full snapshot.

4. **State persistence required**: Losing `_sync_delta_state_{dbname}.json` triggers a full snapshot on the sender side

5. **All-or-nothing per database**: Cannot enable deltas for specific DBIs within an LMDB

6. **No delta-to-delta compression**: Each delta is independent; we don't compress delta chains

7. **Cleanup metadata overhead**: The cleaner downloads snapshot metadata to determine full vs delta status. This is cached, but adds some storage API calls during cleanup.

## Troubleshooting

### Why am I not seeing delta snapshots?

Check these in order:

1. **Is it enabled?**
   ```yaml
   delta_snapshots:
     enabled: true  # Must be true
   ```

2. **Is native schema enabled?**
   ```yaml
   lmdbs:
     mydb:
       schema_tracks_changes: true  # Required for deltas
   ```

3. **Is the state file being written?**
   ```bash
   ls -la ${LMDB_PATH}/_sync_delta_state_*.json
   cat ${LMDB_PATH}/_sync_delta_state_mydb.json  # Replace mydb with your database name
   ```

4. **Has `force_full_interval` elapsed?**
   Check `last_full_time` in the state file.

5. **Check logs for specific reasons:**
   ```bash
   grep -E "(delta|Delta|full snapshot)" /var/log/lightningstream.log
   ```

### Why are my deltas the same size as full snapshots?

Possible causes:

1. **Everything changed**: If most entries changed, deltas will be large
2. **TxnID not tracked**: Verify native schema is properly configured
3. **State file reset**: Check if `last_sent_txn_id` is reasonable

### How do I force a full snapshot?

Option 1: Delete state file for a specific database
```bash
rm ${LMDB_PATH}/_sync_delta_state_mydb.json  # Replace mydb with your database name
# Restart syncer or wait for next sync cycle
```

Option 1b: Delete all state files
```bash
rm ${LMDB_PATH}/_sync_delta_state_*.json
# Restart syncer or wait for next sync cycle
```

Option 2: Wait for `force_full_interval`

Option 3: Temporarily disable deltas
```yaml
delta_snapshots:
  enabled: false
```

### How do I verify delta snapshots are working?

1. **Check snapshot sizes in storage:**
   ```bash
   # Using MinIO client
   mc ls myminio/bucket/mydb/ --json | jq -r '[.key, .size] | @tsv' | tail -20
   ```

2. **Check logs for snapshot types:**
   ```bash
   grep "Stored snapshot" /var/log/lightningstream.log | tail -20
   # Look for snapshot_type=delta vs snapshot_type=full
   ```

3. **Check state file:**
   ```bash
   cat ${LMDB_PATH}/_sync_delta_state_mydb.json  # Replace mydb with your database name
   ```

### How do I diagnose delta chain breaks?

1. **Find the gap:**
   ```bash
   grep -E "(Delta chain gap|fresh start detected)" /var/log/lightningstream.log
   ```

2. **Check if historical recovery was attempted:**
   ```bash
   grep "Fetching historical snapshots" /var/log/lightningstream.log
   grep "Found full snapshot for recovery" /var/log/lightningstream.log
   ```

3. **Check sender's state:**
   ```bash
   cat ${SENDER_LMDB_PATH}/_sync_delta_state_mydb.json  # Replace mydb with your database name
   ```

4. **Verify snapshots in storage:**
   List snapshots and check for gaps in TxnIDs.

5. **Check cleanup settings:**
   Ensure snapshots aren't being cleaned before receivers download them.
