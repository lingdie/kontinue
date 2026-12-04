# Experimental native Sentry build

This optional build moves the gVisor state schema fingerprint to build time.
It produces a standalone Sentry for evaluation. Kontinue's image builds and
Kind setup continue to use their configured runtime.

Use a native Linux builder that can execute the target binary. The tested
configuration is the default arm64 Sentry from gVisor `release-20261116.0`
(commit `89cacadae21eca4270a8f7c79281d0426d33ac5f`), Bazel 9.3.1 and the
release's Go toolchain. Install the usual native build tools, GNU coreutils,
tar and patch. Bazel fetches dependencies. Set `BAZEL` to an absolute path
if the executable is outside PATH.

Run from this directory. Supply a version label appropriate for your runtime
bundle. Use distinct artifact digests and verify snapshot compatibility
before deployment, including upgrades and rollbacks.

```sh
curl -fL https://github.com/google/gvisor/archive/refs/tags/release-20261116.0.tar.gz -o /tmp/gvisor.tar.gz
./build.sh /tmp/gvisor.tar.gz /tmp/sentry-aot release-20261116.0-aot aot
/tmp/sentry-aot/gvisor_sentry --verify-build-schema
cat /tmp/sentry-aot/schema.txt /tmp/sentry-aot/SHA256SUMS
```

The script checks the archive digest, patches a temporary source tree, runs
the state tests and builds the verified target. It writes a new directory
and leaves the checkout and installed runtime untouched.

* `aot` (default) applies [cold cache coordination](gvisor-schema-fingerprint.patch)
  and [build-time generation](build-schema.patch).
* `graph` also applies [temporary type list reuse](reuse-type-scratch.patch).
  The existing type registry lock protects the scratch slice. Only cleared,
  bounded storage is retained after successful publication.

The Bazel target `//runsc/cmd/sentry:verified_sentry` runs a probe after
package initialization, compiles its result into the candidate and runs the
candidate again to recompute the schema independently. Publish only the
verified output. The generated value depends on the binary's registered
types and target layout. No workload template is involved. Every input
stream still undergoes the original compatibility check. Late registration
invalidates the cache and uses the dynamic path.

This assumes deterministic registration at main entry. The runtime count
check cannot detect different registries of equal size. Reassess this
assumption for conditional registration, plugins or other targets. The
ordinary upstream target remains available. Do not copy constants between
builds.

In a shared arm64 VM with 16 concurrent clients, moving the remaining
traversal to the build saved about 5% of restore CPU relative to computing
once per process. The optional scratch change reduced allocation count in
object graph loading by about 27% for two small templates. Neither result
establishes a reliable first-command P95 improvement.

The SDK comparison used 20 matched bursts per version, 16 unique IDs per
burst, two warm templates and two workers sharing one 12-vCPU VM. Each
worker admitted up to eight activations and four native restores. Timing
includes the queue and the first successful command.

| Variant | First-command P95 (ms) | Burst maximum P90 minus P10 (ms) |
|---|---:|---:|
| Unmodified rebuild | 267.56 | 115.77 |
| Compute once per process | 242.01 | 57.77 |
| Build-time fingerprint | 237.78 | 81.54 |
| Build-time fingerprint and scratch reuse | 258.13 | 106.88 |

The 95% paired bootstrap interval for the build-time variant's P95
change against the unmodified rebuild was −80.19 to +0.58 ms. Each
variant's slowest 16 requests came from just one or two bursts. The CPU
comparison ran separately with eight native restores allowed per worker
and alternating versions on the two workers. Heap profiling ran separately
again. These measurements apply to the tested build and workload.
