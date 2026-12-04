# Kubernetes disaster recovery

## Rehearse a database writer switchover

Use an isolated cluster with a PostgreSQL primary and physical standby, a Redis primary and replica, and stable writer endpoints for both. Keep the workers, guest storage and signing keys available throughout the exercise. Record Pod UIDs, restart counts and the ready endpoints for the API and gateway Services. Direct Pod probes allow an observer to reach a process after Kubernetes withdraws it from a Service.

Export the drill tenant's `KONTINUE_TENANT_TOKEN` and set `API`, `GATEWAY` and `BASE_IMAGE` for the cluster. Create two fixtures. The first keeps its process running. The second checkpoints the process and releases its Carrier. Store their private receipts outside the cluster.

```sh
umask 077
DR_WORK=$(mktemp -d)
dr_guest() (
  action=$1
  receipt="$DR_WORK/$2.json"
  shift 2
  python3 hack/test-disaster-recovery.py "$action" --receipt "$receipt" \
    --api "$API" --gateway "$GATEWAY" --base-image "$BASE_IMAGE" "$@"
)
dr_guest prepare live --keep-running
dr_guest prepare suspended
```

1. Take a WAL position on the primary after fixture creation and wait for the standby to replay it. Verify the suspended row on the standby. Fence the old writer and close existing connections before routing the writer endpoint to the standby. While it is still read-only, expect API `/readyz` to return 503 and the API Service to withdraw its endpoint. The gateway and worker should stay ready and the live process should still answer through the gateway.
2. Promote the standby and wait for API readiness and Service endpoints. Change the live sandbox timeout through the API and read back the value on the new primary to verify a fresh durable write.
3. For a synchronized Redis switchover, issue a marker write and `WAIT` on the same client connection. Read the marker on the intended replica. Fence the primary, close existing client connections and point the writer endpoint at the replica. Before promotion, expect API, gateway and worker readiness to return 503. Check that the two Services withdraw their endpoints and all three direct `/healthz` probes stay at 200. Promote the selected replica and wait for readiness and Service recovery.
4. Run both checks within the signed links' one-hour lifetime, compare Pod UIDs and restart counts, then clean up the fixtures and private receipts.

```sh
dr_guest verify live --check-signed-url
dr_guest verify suspended --check-signed-url
dr_guest cleanup live
dr_guest cleanup suspended
```

On 2026-12-01, an arm64 Kind cluster with one gVisor worker passed this sequence against two PostgreSQL instances and two Redis instances. The live guest retained its node, lifecycle and execution number. The suspended guest resumed at the next execution. Both retained their listener PID, 8 MiB memory checksum and 64 KiB file with its original owner, group and mode. Both original signed downloads returned the expected bytes. The API, gateway and worker Pods kept their original UIDs and restart counts. This exercise fenced each writer after synchronization. Production recovery times and election behavior require a rehearsal on the target infrastructure.

### Promote a Redis replica missing recent placements

Use a separate rehearsal with a healthy PostgreSQL writer. Start a fixture with `dr_guest prepare before --keep-running`. Confirm its route and worker ownership report reached the Redis replica, and that there are warm Carriers in its worker's idle pool. Interrupt only the replica's upstream connection. Keep the original primary serving the application.

1. Run `dr_guest prepare after --keep-running` through the original primary. Run `dr_guest suspend before` to checkpoint the first fixture and update its receipt. On the disconnected replica, verify that the first route still exists, the second route is absent, and the second guest's actual Carrier still appears in the idle set. These observations establish which acknowledged catalog changes will be lost.
2. Fence the old primary, direct the writer endpoint to the disconnected replica, verify readiness withdrawal and promote it. Record the remaining TTL of the former ownership report. Wait for Service recovery.
3. Run `dr_guest verify before --gateway-first --check-signed-url`. The first guest command should wake the correct checkpoint. Run `dr_guest verify after --check-signed-url` to verify the live guest's original execution and data. Create a third live fixture, verify all three own distinct Carriers and repeat the live check after allocation. Clean up all three fixtures and receipts.

Worker reports and Redis-only reservations carry the current primary's replication history ID. On promotion, workers check local CRI inventory and publish fresh capacity. PostgreSQL retains any already-persisted assignment for replay. A pending release that encounters a different worker claim cannot authorize deletion of that claim's Pod. A deletion receipt for a tainted Pod fences its UID against subsequent activation, including after a worker daemon restart.

On 2026-12-01, the one-worker Kind cluster ran this drill with service images built from `cf8f842`. Immediately before the first gateway wake, the old ownership report still had 18.32 seconds left. The suspended sandbox resumed on that first command and advanced one execution. The live sandbox returned its original PID and RAM checksum on the first command in 0.08 seconds. Its node, lifecycle and execution number were unchanged. All three sandboxes verified their original 8 MiB memory buffers, 64 KiB files, permissions and signed downloads, and occupied distinct Carriers. The API, gateway and worker Pod UIDs and restart counts stayed unchanged. Cleanup left zero sandbox and volume rows. PostgreSQL remained available throughout this exercise. The next drill covers an already-open gateway stream.

### Protect open requests during Redis promotion

The gateway and signed file transfers acquire renewable admissions while a request uses a guest. A lagging replica can miss a whole admission. For executions placed before the cutover, the API therefore waits one admission lifetime (two minutes) from the first observation of the new writer before allowing a drain. This also covers older PostgreSQL records without a placement writer. Repaired routes keep the original placement history. Suspends can return HTTP 409 during this interval. A delete can persist its intent and finish through reconciliation. Executions first placed on the new writer can drain immediately when they have no active requests.

To exercise the case, start with a live fixture and a synchronized route, disconnect the replica, then open a streaming HTTP response through the gateway. Verify that the client is receiving bytes, the primary has one entry in `kt:admissions:<sandbox-id>` and the replica has none. Request a suspend before and after fencing the primary and promoting the replica. Expect 409 both times. Keep the client connected during these checks. An admission omitted from replication loses its lease on renewal and the gateway closes the stream. Check an independent new sandbox can suspend and resume during the interval. Retry the original suspend after the window and verify the guest and its signed volume file.

In the one-worker Kind rehearsal, `cf8f842` accepted the suspend on the promoted writer while the client was still receiving bytes. With service images built from `469e6b0`, the suspend returned 409. The last stream bytes arrived 34.63 seconds after promotion. A separate deletion remained pending and a new sandbox suspended and resumed. After the recovery window, the original sandbox suspended, woke on its first gateway command, and retained its PID, 8 MiB memory checksum and signed file. The API, gateway and worker kept their original Pod UIDs and restart counts.

## Restore a cluster from a cold backup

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

The command holds the shared snapshot publication lock, excluding physical garbage collection during verification. It checks manifests for all enumerated PostgreSQL snapshot rows. It compares the memory restore fingerprints in the catalog and manifest, or their architectures for a filesystem-only snapshot. It then validates page layout and reads each referenced checkpoint artifact and distinct nonzero memory chunk. It verifies the declared length and BLAKE3 digest. The reported byte count covers those objects. A missing object, unreadable manifest or digest mismatch exits with an error identifying the failed snapshot. Compare the reported snapshot count with the captured inventory. Shared volumes, application secrets, database completeness and guest execution have separate acceptance checks.

The PostgreSQL snapshot row contains the BLAKE3 digest of the capture manifest. Restore, prewarm, backup verification and collection check this digest before trusting the page map. Learned first-touch page order may vary independently. Preserve the digest with the database backup. Development snapshot rows created before this field existed need the digest from an independently trusted capture receipt for these operations. Hashing an unverified CAS copy would also certify any corruption already in that copy.

To rehearse a late ArenaFS release, run the following on a Linux host with FUSE access and a disposable Redis instance. The test mounts a view through the independent pager's Unix socket, reads pages in a known order, removes the shared manifest, and releases the view. It verifies that the manifest stays deleted and a second worker cache receives the read order from Redis.

```sh
KONTINUE_TEST_FUSE=1 KONTINUE_TEST_REDIS=127.0.0.1:6379 \
  go test -count=1 -run '^TestIndependentPagerReleaseSharesHintsWithoutRepublishing$' -v ./internal/node/arena
```

On 2026-12-01 an arm64 Kind node ran this test with a real FUSE mount and the cluster Redis. The second worker cache received the observed order `[2, 0]`. In the same isolated cluster the deployed collector kept all MinIO objects while a live manifest was missing, while its counts conflicted with PostgreSQL, while it referenced a different valid page of the same length, and while a new capture awaited publication. After repair and publication it reclaimed the exclusive page and retained both shared pages.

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

## Rehearse checkpoint recovery after an abrupt storage-client shutdown

Use disposable disks. Place the worker L2 store and filesystem CAS on the data disk. Keep the test controller's copy of each staged manifest and its storage URI on a separately synchronized disk. Use tmpfs for the raw capture, so replay depends on the staged objects. Run the following boundaries for both chunkers and for each storage configuration.

1. Capture a memory image containing nonzero chunks, a zero run and a short final chunk. Include a nonempty checkpoint and an empty page metadata file. When the staging callback fires, persist the receipt and its directory on the evidence disk and block the callback. Terminate the VM from the outside before it can publish a manifest or shut down.
2. Boot from the same disks, check that the target manifests are absent, and replay the receipts. Wait for every publication to return. Delete a previously committed test object. Begin replacing a different committed object and hold the upload open after the first bytes. Terminate the VM again.
3. Reboot and reconstruct each capture. Use an empty worker cache for the shared CAS cases. Compare every restored byte, check that the deletion survived, confirm the previous value of the interrupted upload, and retry the replacement to completion.

On 2026-12-01, Linux 6.6.142 x86_64 in QEMU passed both abrupt stops on ext4. The data and evidence disks used separate virtio block devices, a 600-second journal commit interval and disabled periodic dirty-page writeback. Each of the four Go/Rust and local/shared combinations reconstructed its complete 6,291,533-byte page image, checkpoint and empty metadata. Running the same first stop on revision `88bd2ca` preserved the external receipt but lost the Go local checkpoint file, and replay failed. For a production CSI volume, repeat this sequence with the intended mount options and exercise loss of the storage server separately.
