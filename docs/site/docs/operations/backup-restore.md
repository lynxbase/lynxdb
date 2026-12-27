---
title: Backup and Restore
description: Create, verify, and restore online index backups to local or S3-compatible storage, and make offline copies of single-volume local deployments.
---

# Backup and Restore

Use `lynxdb backup` to take an online backup of active indexes while the server keeps running. The destination can be a local directory or an S3-compatible prefix, regardless of whether the source uses `local`, `hybrid`, or `s3_primary` storage.

For a single-volume local deployment, a stopped-server copy or an atomic filesystem snapshot is also an option. A local `data_dir` copy is **not** a complete backup of a hybrid or S3-primary deployment.

## Online index backups

Run these commands against a running server (an admin API key is required when authentication is enabled). Back up one index, inspect the completed backup, and verify it:

```bash
lynxdb backup /mnt/backups/lynxdb --index web --backup-id web-001
lynxdb backup list /mnt/backups/lynxdb
lynxdb backup verify /mnt/backups/lynxdb --backup-id web-001
```

The path is on the **server** for `backup`, `backup list` and `restore`, but on the machine running the CLI for offline `backup verify`. If the server is remote, mount or copy the backup directory to the verifying machine first. Omit `--index` to select all active indexes, or specify several names with `--index web,api`. Unavailable indexes are not included in the default selection: explicitly check the returned index list.

By default, the server flushes each selected index before pinning its committed part snapshot. Ingest and merges may continue while the immutable parts are copied; the snapshots of several indexes are pinned separately, not as one cross-index transaction. `--no-sync` skips the initial flush and can omit buffered events.

Each complete backup has a `backups/<backup-id>/backup.json` descriptor and per-index settings and manifest checkpoints. Immutable parts are shared in the target's `parts/` pool. Subsequent backups to the same target reuse unchanged parts. Do not remove individual pooled parts or apply an object lifecycle rule that deletes them independently of the backups that reference them. Use a fresh backup ID for each run, or omit `--backup-id` to let LynxDB generate one.

`backup verify` checks the stored manifests and referenced parts without contacting a running LynxDB server. A successful verification checks backup integrity, not whether the selected indexes contain all the data you intended to preserve.

### Back up to S3

Use a dedicated backup bucket or prefix, separate from the live storage prefix. Here `my-backup-bucket` is a placeholder for a bucket you already control and have configured:

```bash
lynxdb backup s3://my-backup-bucket/lynxdb/ --index web --backup-id web-s3-001
lynxdb backup list s3://my-backup-bucket/lynxdb/
lynxdb backup verify s3://my-backup-bucket/lynxdb/ --backup-id web-s3-001
```

The server needs credentials and network access to the backup bucket for backup, list and restore. Offline verification uses the verifying CLI's own S3 credentials. Supply `--endpoint`, `--region` and, when needed, `--force-path-style` for an S3-compatible service. The server commands use the configured `storage.object_store` connection settings unless overridden; offline verification does not inherit those server settings. If using the legacy `storage.s3` options, set the backup endpoint and region explicitly for a custom service. Do not place backup data under a prefix managed by live-part cleanup.

Hybrid storage can have live parts on both local and S3 storage. In S3-primary mode, the durable parts and catalog are in S3, while the local directory can still hold staged writes during an outage. A local cache is not a copy of all S3 data. Use the online backup to capture the index snapshot rather than copying the cache or independently copying live S3 objects.

### Restore an index without replacing it

```bash
lynxdb restore /mnt/backups/lynxdb --backup-id web-001 --index web --as web_restored
lynxdb sql 'SELECT count(*) AS events FROM web_restored' --format csv --no-stats
```

Choose an unused index name. Restoring to an existing index fails rather than overwriting it. The restored index uses its saved settings, including any index-specific retention override. On a scratch server, choose retention settings that will not expire the events you are checking. Compare the returned count with the backup's recorded event count and run representative queries. To restore from S3, pass the backup URI as the source instead.

An index backup is not a full server or point-in-time recovery archive. It does not contain a replayable WAL. Keep the actual server configuration, credentials and TLS material in a separate protected backup. `--include-config` opts in to exporting available auth, TLS and data-directory config files; it may contain private keys and secret configuration. Protect that backup and restore the configuration deliberately: `lynxdb restore` installs indexes, not the exported server identity or configuration.

For large backups or restores, `--concurrency` controls the copy workers, `--bandwidth-limit` limits transfer bandwidth (for example `200MB`), and `--async` returns a job ID. Use `lynxdb backup list` to check recent backup and restore jobs.

## Offline local backup

### What to Back Up

The remaining filesystem procedures assume `storage.mode: local`, with all index parts and the WAL on the data volume. If `storage.cold_local_dir` points to a different volume, a copy of `data_dir` alone is incomplete; use the online index backup or coordinate a stopped-server copy of both volumes and the configuration.

| Component | Location | Contains |
|-----------|----------|----------|
| Indexes | `<data_dir>/indexes/<index>/` | The index's `settings.json`, `MANIFEST`, `MANIFEST.end` and `.part` files |
| Local write-ahead log | `<data_dir>/wal/` | Pending WAL records when local WAL is enabled |
| API keys | `<data_dir>/auth/keys.json` | Keys, when authentication is on |
| TLS certificate | `<data_dir>/tls/` | The self-signed certificate and key, when `--tls` generated them |
| Config file | `/etc/lynxdb/config.yaml` or `~/.config/lynxdb/config.yaml` | Server configuration |
| CLI credentials | `credentials.yaml` in the user config directory of each client | Keys saved by `lynxdb login` |

`<data_dir>/lynxdb.pid` holds the PID of the running server and needs no backup.

#### Inside an index directory

```text
/var/lib/lynxdb/indexes/main/
├── 0000000000000000.part
├── 0000000000000001.part
├── MANIFEST
├── MANIFEST.end
└── settings.json
```

- A `.part` file is immutable once written. New events and merges add part files; a merge then deletes the parts it replaced.
- `MANIFEST` is an append-only log of the changes to the set of live parts. A change is visible only after its record is on disk.
- `MANIFEST.end` helps detect a manifest that lost records.
- `settings.json` records the saved sort key, timestamp fields, partition width and part dictionary setting.

When a store opens, it reads the manifest, opens every part it names, and deletes the files no record names: temporary files of writes that did not finish, and parts a merge replaced. A part file that no record names while the manifest may have lost records is moved to `lost+found/` in the index directory instead of being deleted. A manifest that names a missing or damaged part, or that is shorter than its end mark, stops the server at startup and leaves every file as it was.

Because merges delete part files while the server runs, a file-by-file copy of a running server can hold a manifest that names parts the copy lacks. Copy a stopped server, or a snapshot.

### Single-volume local procedures {#single-node-backup}

#### Stop and Copy

Stopping the server writes the events it holds in memory and closes every index:

```bash
sudo systemctl stop lynxdb

tar czf /backups/lynxdb-$(date +%Y%m%d-%H%M%S).tar.gz \
  /var/lib/lynxdb \
  /etc/lynxdb/config.yaml

sudo systemctl start lynxdb
```

The server is down for the time of the copy.

#### Filesystem Snapshot

A snapshot that captures the whole data directory at one instant (LVM, ZFS, Btrfs, cloud volume snapshots) is a consistent copy of a running server. The restored server recovers the committed part set from that instant. Uncommitted events can be absent from the copy. See [Durability](#durability).

```bash
# LVM snapshot
sudo lvcreate --snapshot --name lynxdb-snap --size 10G /dev/vg0/lynxdb
sudo mount /dev/vg0/lynxdb-snap /mnt/lynxdb-snap
tar czf /backups/lynxdb-$(date +%Y%m%d-%H%M%S).tar.gz -C /mnt/lynxdb-snap .
sudo umount /mnt/lynxdb-snap
sudo lvremove -f /dev/vg0/lynxdb-snap
```

```bash
# ZFS snapshot
sudo zfs snapshot tank/lynxdb@backup-$(date +%Y%m%d)
sudo zfs send tank/lynxdb@backup-$(date +%Y%m%d) > /backups/lynxdb-snapshot.zfs
```

The snapshot must cover the whole data directory; snapshots of separate volumes are not taken at the same instant.

#### Incremental Copies with rsync

Part files never change once written, so `rsync` copies only the parts added since the last run. Run it against a stopped server or a mounted snapshot, not the live directory:

```bash
rsync -a --delete /mnt/lynxdb-snap/ /backups/lynxdb-latest/
```

#### Backup Script

```bash
#!/bin/bash
# lynxdb-backup.sh -- stop, copy, start
set -euo pipefail

BACKUP_DIR="/backups/lynxdb"
DATA_DIR="/var/lib/lynxdb"
CONFIG="/etc/lynxdb/config.yaml"
BACKUP_FILE="${BACKUP_DIR}/lynxdb-$(date +%Y%m%d-%H%M%S).tar.gz"

mkdir -p "$BACKUP_DIR"

systemctl stop lynxdb
trap 'systemctl start lynxdb' EXIT
tar czf "$BACKUP_FILE" "$DATA_DIR" "$CONFIG"

echo "Backup complete: $BACKUP_FILE ($(du -h "$BACKUP_FILE" | cut -f1))"

# Keep the last 7 backups
ls -t "${BACKUP_DIR}"/lynxdb-*.tar.gz | tail -n +8 | xargs -r rm
```

## Durability

With the default `ingest.durability: memory`, native ingest can acknowledge events still in memory. An abrupt stop can lose them until the store commits their parts. Graceful shutdown attempts to flush outstanding writes. Successful Elasticsearch bulk items and Splunk HEC indexer acknowledgements wait for sync.

With `local_wal`, the local write-ahead log is part of the server's crash-recovery state. With `s3_durable`, that state is in the configured S3 WAL bucket and prefix; a filesystem snapshot cannot capture it. Neither WAL mode replaces a verified index backup. See [Acknowledgements and visibility](../architecture/storage.md#acknowledgements-and-visibility).

## Restoring from a local filesystem copy {#restoring-from-backup}

These commands apply only to the offline, single-volume local archives above, not to an online backup or an S3-primary server. Validate the archive in an isolated environment before replacing files on a stopped production server.

### Whole Server

```bash
sudo systemctl stop lynxdb
sudo rm -rf /var/lib/lynxdb/*
sudo tar xzf /backups/lynxdb-20260301-020000.tar.gz -C /
sudo chown -R lynxdb:lynxdb /var/lib/lynxdb
sudo systemctl start lynxdb

lynxdb status
```

### One Index

Every index lives in its own directory, so one index can be restored on its own. Copy the whole directory, from one backup:

```bash
sudo systemctl stop lynxdb
sudo rm -rf /var/lib/lynxdb/indexes/web
sudo tar xzf /backups/lynxdb-20260301-020000.tar.gz -C / var/lib/lynxdb/indexes/web
sudo chown -R lynxdb:lynxdb /var/lib/lynxdb/indexes/web
sudo systemctl start lynxdb
```

On startup the server opens the restored directory under its index name and uses the saved settings. Use a binary that supports the restored part format.

### Restore to a Different Server

```bash
scp /backups/lynxdb-20260301-020000.tar.gz new-server:/tmp/

ssh new-server
sudo tar xzf /tmp/lynxdb-20260301-020000.tar.gz -C /
sudo chown -R lynxdb:lynxdb /var/lib/lynxdb
sudo systemctl start lynxdb
```

## Testing local filesystem copies {#testing-backups}

Restore the offline archive into a scratch container and compare its counts with the source:

```bash
mkdir -p /tmp/lynxdb-restore
tar xzf /backups/lynxdb-20260301-020000.tar.gz -C /tmp/lynxdb-restore

docker run -d --name lynxdb-restore-test \
  -p 3101:3100 \
  -v /tmp/lynxdb-restore/var/lib/lynxdb:/data \
  -e LYNXDB_LISTEN=0.0.0.0:3100 \
  -e LYNXDB_DATA_DIR=/data \
  -e LYNXDB_RETENTION=0 \
  ghcr.io/lynxbase/lynxdb:latest

curl -s localhost:3101/api/v1/stats | jq .data.total_events
docker rm -f lynxdb-restore-test
```

`LYNXDB_RETENTION=0` keeps the test server from deleting partitions that have expired since the backup.

## Next Steps

- [Retention Policies](/docs/operations/retention) -- manage data lifecycle
- [Upgrading](/docs/operations/upgrading) -- safe upgrade procedures
- [Troubleshooting](/docs/operations/troubleshooting) -- diagnose issues
