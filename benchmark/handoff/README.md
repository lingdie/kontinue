# Carrier handoff timing experiment

The [December 2026 stock runtime baseline](kind-20261205.zh.md) covers 640 warm requests on a fresh two-worker Kind cluster. First-command P95 was 163.17 ms immediately after refill and 199.69 ms with an additional 690 ms idle interval before each burst.

These tools measure where elapsed time goes between a public create request and the worker starting hydration. The test-only instrumentation is an unapplied patch. It adds spans and can increase overhead. It records database operation categories without SQL or arguments. Run it on a dedicated benchmark deployment.

## Repeat the stock runtime comparison

Use a dedicated local Kind deployment with two workers, the repository's default pool configuration, the local tenant, preloaded development images and the standard flight recorders. The runner needs Docker, kubectl and Python 3.11 or later. It selects the named Kind context, reads the local development credentials in memory and uses temporary loopback port forwards. It creates two templates and deletes the test sandboxes after each wave. On completion it checks all reserved IDs for absence and deletes both templates.

Run from the repository root, replacing the cluster name and choosing a new output directory each time.

```sh
out=benchmark/reports/warm-c16
python3 -B benchmark/handoff/warm.py kontinue-perf "$out"
python3 -B benchmark/handoff/warm_report.py "$out" | tee "$out/summary.txt"
```

The default run takes two warm-up waves and 20 matched pairs. Both arms wait for 20 idle Carriers per node and both snapshots in L1. One arm proceeds immediately, the other waits an extra 690 ms. That delay is outside the timer. Each wave releases 16 SDK calls together and verifies the first echo. The order is balanced and shuffled. Use the same even `--pairs` value for both commands when changing the sample size. A partial or invalid run fails validation. Keep its logs and use a new directory for retries.

`ready` measures SDK create through echo, `api` ends at create acknowledgment and `command` is the remaining elapsed time. The raw waves include warm-up. The generated `requests.csv` and `waves.csv` exclude it. Run the analysis tests with `python3 -B -m unittest discover -s benchmark/handoff`. No diagnostic patch, CPU intervention or scheduler tracing is needed for this run.

## Earlier findings with experimental Sentry on one shared 12-vCPU VM

The earlier 67.62 ms figure for the slowest 16 graph-build requests started at API create. Only 7.27 ms followed placement return. In 384 fresh instrumented requests, actual reservation return to hydration averaged **4.89 ms**, with **8.69 ms P95**. The assignment write took 3.61 ms on average, including just 0.073 ms acquiring a metadata connection. Dispatch to receipt took 0.55 ms. Before reservation, candidate and final Kubernetes node checks together took 9.78 ms of the 15.64 ms placement average. Those are caller durations including scheduling and shared waits.

Both Kind workers slowed together. Across 24 waves the correlation between the nodes' median create-to-hydration times was 0.91. A controlled CPU experiment on the same VM changed both placement and restore times. In 20 paired waves the first fixed integer loop used 503 versus 352 microseconds of guest thread CPU after idle versus brief prior computation. This difference was concentrated early in the wave. Mean SDK time through echo fell by 25.72 ms. The paired P95 interval included zero.

With the original API and worker builds, all 18 matched blocks had lower mean latency following guest computation. P95 fell from 203.00 to 170.49 ms in this replication. The spread of wave maxima did not reliably shrink. The first four native restores per node averaged 37.48 versus 30.23 ms, and the next four waited 32.26 versus 22.54 ms for admission. This queue propagates early delays. A host-only pulse had an inconclusive mean effect, including one large worker spike. The diagnostic excludes preparatory CPU and time from the request clock. It is unsuitable as a production latency fix. Guest timing cannot isolate physical frequency, core placement or hypervisor scheduling.

In 16 more matched pairs, adding 690 ms of idle time after the pool filled raised first-command P95 from 165.83 to 206.69 ms, a 40.86 ms increase (paired 95% interval 29.89 to 53.95 ms). The idle interval was outside SDK timing. In every pair the same integer loop consumed more guest thread CPU early in the wave (392 versus 550 microseconds on average over wave medians in the first 60 ms). At 90–120 ms the difference had narrowed to 7 microseconds. Placement and hydration accounted for 7.99 and 12.17 ms of the 33.97 ms mean increase. The post-placement gap contributed 1.67 ms. Recorded Pod submission spans did not overlap the native windows in this comparison. Asynchronous node work can still overlap.

Across 2,400 distinct warm requests, 149 of 150 waves reached 16 concurrent hydrations. All reached eight concurrent native restores. Report future comparisons separately by post-fill idle time. Keep admission waiting inside the SDK clock.

The four earlier diagnostic experiments kept the same experimental graph Sentry, with no prepared guests. Differences are within matched blocks. Intervals use 5,000 paired bootstrap resamples of whole blocks with seed 1616 and nearest-rank percentiles. Locally generated reports and raw data stay outside version control.

## How to read the timeline

The worker acquires an activation lane and sends readiness on a bidirectional stream **before** the API reserves a Carrier. It can already be waiting in RecvMsg while the API checks Kubernetes eligibility, reacquires the execution lock, validates the lifecycle, reserves the slot and persists the assignment. Counting the full receive duration again would double-count that work.

* `before` runs from create span start to placement span start.
* `placement` includes candidate discovery, eligibility, worker readiness, fencing and reservation. The last Redis reservation completes just before placement returns.
* `claim_to_worker` starts at the end of the successful reservation call. `gap` starts at placement return. Both end at the start of hydrate_slot.
* `save` includes pool acquisition and the database update. `finish` closes the Redis reservation. `unlock` releases the advisory lock. `transport` includes serialization, transport and scheduling from SendMsg entry to RecvMsg return. `admit` covers the remaining worker work before hydrate_slot. The local SendMsg time is nested in transport.
* The native restore queue is inside hydration. It cannot explain a delay before hydration.

These timestamps are comparable on the test nodes because both share a Linux VM. Measure clock offsets before applying this method to different machines.

## Reproduce

Use a disposable checkout of the tested revision `7fc6308`. Apply `trace.patch` there with `git apply`, test the API, worker, store and protocol packages and rebuild both Go services. The original experiment used a Go overlay with the same changes. Use the same Sentry, snapshots and deployment parameters across conditions. The client needs the SDK's wall duration through the first echo response, the create duration, and the create trace ID for each new sandbox. Join the API and worker flight recorders on that trace ID. Only export names, times and durations for this analysis.

Use two nodes, 20 idle generic Carriers per node, two L1 templates, eight random positions per template in each 16-client burst, eight activation lanes and four native restore lanes per node. Wait for a full pool, use distinct IDs and check echo output, then remove the test instances after every wave. Exclude negative block IDs (warm-up). Protocol details and results follow below.

1. Collect 24 ordinary waves on the instrumented services. Cycle the post-fill delay through 0, 230, 460, 690 and 920 ms.
2. On a dedicated VM with ftrace support, create a private trace instance named kthandoff. Use the mono clock, 8192 KiB per CPU and the sched_switch, sched_wakeup, sched_wakeup_new, sys_enter/exit_fdatasync and sys_enter/exit_fsync events. Start with tracing off. Build [probe.go](testdata/probe.go) as a standalone Linux binary. Run one persistent process in the VM. After a 570 ms delay send either quiet or pulse on stdin. Both spend another 120 ms before starting the trace and acknowledging readiness. Pulse runs ten independent integer loops and joins them before the acknowledgment. Launch the SDK wave upon readiness. Send stop after the last response, collect the JSON samples from stdout, save the instance trace as gzip and check for overflow. Pair quiet and pulse 20 times, counterbalancing order with a seeded shuffle of ten pairs in each order. Disable tracing, remove the private instance and restore the original service builds.
3. Repeat without instrumentation, tracing or the periodic probe. Build [burst.go](testdata/burst.go) separately for the host and guest. Keep both processes alive. Send both commands after the same 570 ms delay, wait for both ready replies, then launch the wave. Quiet makes both sleep. Host and guest run the loop only on the named side. Use all six permutations of the three conditions three times each, shuffled with seed 1616. No preparatory CPU time is included in SDK latency. This is a diagnostic intervention and costs additional CPU.
4. Keep the original services. Repeat the private tracing setup in step 2, using the now command on both arms to skip the 120 ms intervention. Issue waves immediately after observing a full pool or after 690 ms additional idle time. Shuffle eight pairs of each order with seed 1616. Include independent replenisher.create_carrier_pod spans in the export. Stop tracing and remove the private instance after the run.

The wave JSONL input contains block, arm, pool (two counts), rows and spans. Rows contain id, tid, node, ready and api (ms), pool, arena and prepared. Spans contain tid, name, start and end (ISO timestamps). The scheduler arm also stores the probe array in points. For the optional audit, capture VM vmstat counters (pgscan_direct, pswpin, pswpout) as pre and post and the two worker cgroup cpu.stat records as node_before and node_after. Name each trace file `<wave-file-stem>-<arm>-<block>.gz`. Use Python 3.11 or later with assertions enabled.

```sh
python3 -B test_analysis.py
python3 -B split.py aotsdk.jsonl "$OUT/previous.csv"
python3 -B split.py handoff24.jsonl "$OUT/detail.csv"
python3 -B split.py handoffpulse.jsonl "$OUT/pulse.csv"
python3 -B scheduler.py handoffpulse.jsonl "$TRACE_DIR" "$OUT/scheduler.csv"
python3 -B occupancy.py handoffpulse.jsonl "$TRACE_DIR" "$OUT/occupancy.csv"
python3 -B split.py handoffconfirm.jsonl "$OUT/confirm.csv"
python3 -B split.py handoffidle.jsonl "$OUT/idle.csv"
python3 -B scheduler.py handoffidle.jsonl "$TRACE_DIR" "$OUT/idle-scheduler.csv"
python3 -B occupancy.py handoffidle.jsonl "$TRACE_DIR" "$OUT/idle-occupancy.csv"
python3 -B audit.py handoff24.jsonl handoffpulse.jsonl handoffconfirm.jsonl handoffidle.jsonl
python3 -B report.py "$OUT"
```

The historical input is the previous four-build SDK study. Its traces only permit the placement-return approximation. The detailed phase uses the actual reservation return. Scheduler sync overlap is the union of PostgreSQL fdatasync intervals across backends clipped to each request window. It does not identify which backend committed that request. Run-queue delays are grouped by Linux task name. Several Go services share the name service. A guest thread CPU clock cannot distinguish host scheduling, core class or clock changes.
