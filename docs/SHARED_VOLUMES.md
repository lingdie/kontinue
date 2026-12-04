# Qualifying a shared volume backend

Each worker and its host runsc process must see the same shared filesystem at the path configured by `kontinued --volume-root-dir`. The daemon creates one backing directory for each volume identity. Guest commands use numeric UID and GID 1000. Check directory creation, ownership initialization and access using the actual daemon and guest identities on every worker. An NFSv4 server and clients also need compatible owner mapping.

A sandbox can mount a volume read/write or read-only. Multiple sandboxes in a tenant can mount it at the same time. The API retains the volume while a sandbox or pending fork references it. A new volume with a reused public ID gets a new backing directory. Deleting a volume removes its metadata and leaves its old backing directory for operator reclamation. Shared volume contents are captured separately from the guest memory checkpoint. [Cold backup and recovery](./DISASTER_RECOVERY.md)

## Cross-node workload

Run from a client that can reach both services. Set `KONTINUE_TENANT_TOKEN` and use a guest image containing Python and ktd. The script creates a private test volume, two writers and a third read-only guest. It checks that deleting the mounted volume returns HTTP 409.

```sh
python3 hack/test-shared-volume.py \
  --api "$KONTINUE_API" --gateway "$KONTINUE_GATEWAY" --base-image "$BASE_IMAGE" \
  --files-per-writer 128 --block-kib 256
```

The default run uses normal scheduling and requires the two writers to land on different nodes. On a dedicated test cluster, adding `--cordon-first --kubeconfig "$KUBECONFIG" --context "$CONTEXT"` temporarily cordons the first writer's node until the second writer is placed. This affects scheduling for other workloads on that node during the placement interval.

Each guest writes a temporary file, sets its mode, fsyncs it, renames it, fsyncs the parent directory and reads the peer's publication for that round. The client independently generates the expected bytes and checks both returned SHA-256 digests. The third guest verifies every file's digest, owner and mode, and attempts a write that must fail with EROFS. Cleanup releases the reader and both writers, then uses a fresh mount to remove the generated files. It retains the named volume if cleanup needs operator attention.

Timing starts when the client dispatches both writer commands and ends when both have completed their reciprocal reads. It includes guest execution, checksums and synchronization. This interval excludes sandbox provisioning and the third guest's scan. This workload exercises normal operation and read-after-publication behavior. Storage capacity, crash durability, outage behavior and production tail latency require their own measurements.

## Recorded workload on 2026-12-01

Two arm64 Kind workers in the same Linux VM mounted the same export from a separate NFS-Ganesha 6.5 server over TCP. Each worker had its own client IP. Mount options included NFSv4.0, hard mounts and `lookupcache=positive`. The private export allowed only the two worker IPs. Ganesha used numeric owners and root squashing with anonymous UID/GID 1000. A file created by client root appeared as 1000:1000 on the server. Arrange the mapping and permissions for the security policy of the target storage system. [Ganesha export configuration](https://github.com/nfs-ganesha/nfs-ganesha/blob/next/src/doc/man/ganesha-export-config.rst)

| File size | Files across both writers | Total data written and read by peers | Writer interval |
| --- | ---: | ---: | ---: |
| 1 KiB | 1,024 | 1 MiB | 5.20 s |
| 256 KiB | 256 | 64 MiB | 1.32 s |
| 1 MiB | 256 | 256 MiB | 1.87 s |

The read-only guest verified every publication in all three runs. In an additional run, the NFS server process was paused for five seconds after the seventeenth file became visible. Both original writers completed all 2,048 publications of 64 KiB each, totaling 128 MiB in 15.03 seconds including the pause. The independent read-only scan passed. A suspended guest also resumed with its original RAM checksum, PID, volume file contents and signed download intact.

**NFSv4.1 compatibility remains open for this server/client pair.** On the same Linux 7.2.12 client with directory delegations enabled and the same Ganesha release, guest rename returned remote I/O error. The server recorded `NFS4ERR_OP_ILLEGAL` for `GET_DIR_DELEGATION` during that run. NFSv4.0 passed the workload on these workers. Independent physical failure domains, other NFS server versions and CSI implementations require a separate qualification.
