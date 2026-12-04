# Restoring a Kubernetes cluster from a cold backup

This procedure recovers acknowledged, suspended sandboxes and their shared volumes when the original control plane, workers, caches and databases are unavailable. The recovery point is the last complete backup taken with writers stopped. Record the backup timestamp, cluster provisioning time, restore duration, verification duration and cutover time separately.

## Capture a consistent recovery point

1. Keep an administrative path to the source API. Drain public traffic, including gateway requests that can wake guests, and stop external automation. Suspend each running sandbox through the API. Let template builds, pending forks, deletions and snapshot publication finish. Record the source replica counts and worker selection before stopping workloads.
2. Stop the gateway, API replicas, maintenance jobs and worker daemons. Wait for their Pods to exit. Also quiesce any other writer to the volume root or bucket. Keep PostgreSQL and the storage services available to the backup client. Verify both queries below return zero. Investigate any returned work and repeat the quiesce after resolving it.
3. Record the snapshot, sandbox, template and volume inventories with the backup. Supply PostgreSQL connection settings through a protected service file or mounted credentials. Dump the complete database, including snapshot name claims, pending fork notifications, outbox rows, ownership and deletion receipts. Copy the entire CAS prefix and the complete shared volume root to independent storage.
4. Preserve the tenant credential configuration, the ordered file URL signing keys (including verification keys retained for unexpired links) and the secrets required by enabled integrations, including encryption or signing keys held outside PostgreSQL. Keep versioned deployment settings, compatible runsc and shim builds, worker architecture/CPU requirements and the exact guest and Carrier image digests available independently of the source registry. Encrypt the backup and secret copies and keep the checksum inventory in a separately trusted location.

```sql
SELECT count(*) FROM kt_sandboxes b
WHERE b.state <> 'SUSPENDED'
   OR NOT EXISTS (SELECT 1 FROM kt_snapshots s WHERE s.snapshot_id = b.active_snapshot_id)
   OR coalesce(b.payload_json->>'currentSlotId', '') <> ''
   OR coalesce(b.payload_json->>'pendingSnapshotId', '') <> ''
   OR coalesce(b.payload_json->>'pendingPersistentSnapshotId', '') <> ''
   OR b.payload_json->>'pendingPlacement' IS NOT NULL
   OR b.payload_json->>'pendingFork' IS NOT NULL;

SELECT count(*) FROM kt_templates WHERE build IS NOT NULL;
```

For an S3-compatible store, configure a source alias with read access in the backup client's private configuration. Run the following in a private backup directory. The volume command uses GNU tar with access to the shared root and permission to read ownership and extended attributes. Use the storage system's equivalent volume snapshot when it preserves the same metadata and recovery point.

```sh
umask 077
PGSERVICE=kontinue-source pg_dump --format=custom --no-owner --no-acl --file=postgres.dump
mc mirror source/kontinue objects
tar --numeric-owner --xattrs --acls --sparse -cpf volumes.tar -C "$KONTINUE_VOLUME_ROOT" .
```

Include every file and key in the backup's content checksum inventory. Check the inventory after transferring the backup. For a rehearsal that reopens the source, isolate the rehearsal cluster from public traffic, external webhook destinations and the source data services. Restoring pending webhook deliveries can replay an event already accepted after the recovery point. Receivers can deduplicate by event ID.

## Restore into independent infrastructure

1. Fence the old cluster before promoting the replacement. Provision compatible workers with the runtime and pinned images, a new Redis catalog, an empty database with the application role, an empty private bucket or prefix and an empty shared volume mounted at the configured worker path. Leave Kontinue workloads stopped. Use destination-specific credentials and trust roots for PostgreSQL, Redis, object storage, worker RPCs and kubelets. Check the Kubernetes service account permissions for this cluster.
2. Verify the trusted backup checksum inventory, then restore each data set. Apply the original tenant and signing secrets through the destination secret manager. An independent rehearsal can use a private hostname, provided the verification client can submit the original signed path and query.
3. Compare database inventories to the source. Run the snapshot integrity command before reopening traffic. Use a database account with SELECT access to the snapshot inventory and access to PostgreSQL advisory locks, and a read-only identity for the destination bucket. Set `POSTGRES_DSN` and the normal `CAS_HTTP_URL`, `CAS_S3_REGION` and CA/credential settings in the process environment. A restored filesystem CAS can use `LOCAL_CAS_ROOT` pointing at the existing directory.
4. Start the destination workers, API and gateway. Check API readiness and new worker registration. Run the guest proof below. Reopen traffic after verifying the intended recovery point, volume mount and credential continuity. Enable external event delivery only on the active deployment.

```sh
mc mirror objects destination/kontinue
tar --numeric-owner --xattrs --acls --sparse -xpf volumes.tar -C "$KONTINUE_VOLUME_ROOT"
PGSERVICE=kontinue-destination pg_restore --single-transaction --exit-on-error \
  --no-owner --no-acl -d 'service=kontinue-destination' postgres.dump
ktctl verify-snapshots --concurrency 4
```

The command holds the shared snapshot publication lock, excluding physical garbage collection during verification. It checks manifests for all enumerated PostgreSQL snapshot rows, validates page layout and reads each referenced checkpoint artifact and distinct nonzero memory chunk. It verifies the declared length and BLAKE3 digest. The reported byte count covers those objects. A missing object, unreadable manifest or digest mismatch exits with an error identifying the failed snapshot. Compare the reported snapshot count with the captured inventory. Shared volumes, application secrets, database completeness and guest execution have separate acceptance checks.

## Exercise a guest before and after backup

Set `KONTINUE_TENANT_TOKEN` in the environment. Use direct endpoints for the API and gateway. The receipt contains a sandbox access token and a signed link. Place it in a private directory outside the cluster and retain it until both copies of the fixture have been cleaned up.

```sh
umask 077
mkdir -m 700 "$DR_WORK"
python3 hack/test-disaster-recovery.py prepare \
  --api "$SOURCE_API" --gateway "$SOURCE_GATEWAY" --receipt "$DR_WORK/receipt.json" \
  --base-image "$BASE_IMAGE" --memory-mib 128

# After restoring the destination
python3 hack/test-disaster-recovery.py verify \
  --api "$DEST_API" --gateway "$DEST_GATEWAY" --receipt "$DR_WORK/receipt.json" \
  --expected-node "$DEST_WORKER" --check-signed-url
```

The harness checks the recorded snapshot and next execution generation, resumes the original Python listener and compares its PID and the SHA-256 of its random resident buffer. It reads a separate 64 KiB file from the shared volume and compares its checksum, numeric UID, GID and mode. The optional signed link check verifies the original link within its one-hour lifetime. Invoke `cleanup` with the same receipt and the appropriate API and gateway on each surviving copy of the fixture. Then remove the private receipt.

## Recorded two-cluster drill

On 2026-12-01, a two-worker arm64 Kind source and a separate one-worker Kind destination used separate Docker networks, Kubernetes control planes, storage services, volume roots, worker identities and TLS credentials. The destination started with an empty database, bucket, shared volume, Redis and worker cache. The entire source cluster stayed paused through the destination guest proof.

Restoring data into the pre-provisioned destination, starting workloads and verifying the guest took **5.56 seconds**. The guest retained its PID, 128 MiB memory checksum, file checksum, UID/GID 1000 and mode 0640. Its original signed download returned the expected bytes. A separate full scan verified 13 manifests, 105 referenced objects and 142,367,302 bytes. A same-length change to an additional fixture object failed the scan. Restoring the original bytes made it pass. The timed interval excludes backup, cluster provisioning, full inventory scan and traffic cutover. Production recovery-point and recovery-time objectives require measurements on the target storage and workload.
