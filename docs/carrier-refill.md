# Carrier refill and DELETE contention

The default idle target stays at `--min-idle-slots + --idle-burst-buffer`.
Matching SandboxPools replace that sum with the largest matching target,
including zero. Policy read errors still block speculative creation.

Set `--adaptive-idle-extra=N` on **all** API replicas to opt in (0 disables,
maximum 32). For unmatched nodes only, count distinct default-tier
claims and cold intents in the last ten Redis clock seconds. The threshold
is half the base target rounded down, at most 10. Measure sustained demand
over two adjacent five-second windows. Use their combined count capped
at four times the smaller count, rounded down to an even number.
Add the excess over the threshold, capped at N. Ramp idle and active
parallelism from 2/1 toward their configured ceilings in proportion to
the sum of the base deficit and extra target. Reach the ceiling by
half the base. A single isolated spike can unlock throughput without
raising the inventory target.
Replays and
newly published spares do not count. The optional Redis sorted set per
node holds at most 64 recent lifecycle IDs (slot ID for anonymous claims), expires after ten seconds of inactivity,
and needs TIME, ZADD, ZREMRANGEBYRANK, EXPIRE and ZCOUNT. Missing observations
can reduce the boost. Demand read failures use the base target. The next
event or periodic sweep lowers the target as claims expire. Existing idle
Pods are consumed naturally to avoid deleting a concurrent reservation.

Read the last reconciled target from `kontinue_carrier_idle_target` at
`/debug/carrier-metrics` with operator credentials on the reconciling
replica. Compare actual idle, starting spares, cold requests and CPU
throttling before changing startup concurrency. If starting spares stay at
the limit while the pool drains, try `--idle-refill-limit=6` and
`--active-refill-limit=4` on a test cluster first. Defaults remain 2 and 1.
These are per-node admission limits across tiers. A transition to active
does not cancel existing creates. An API process admits six spare creates
at a time out of eight total. The distributed leader recounts Kubernetes
Pods against published and claimed slots before admitting another batch.
The bounded parallel event scan shares the same leadership as sweeps and
cold extras. Disk pressure, arena pressure and worker eligibility still
gate speculative work.

DELETE normally waits up to 200 ms of backoff per contested step for
lifecycle acquisition or fenced route drain. A duplicate DELETE that
observes the same authorized lifecycle already deleting can wait up to
one second for the lifecycle lock. The owner receipt or a successful
fenced deletion is still required for HTTP success. Request cancellation interrupts waits.
A gateway may still own admission after its last response byte. Sustained
contention remains HTTP 409. A replacement lifecycle, pending fork, release
failure or metadata error is never retried by this mechanism. The original
deletion receipt and tenant checks apply. The API logs the contended stage
without recording credentials.

## Rollout

Build the patched API image and use its pinned digest in site.yaml. With
the production chart, preview then apply the following settings.

```sh
helm template kontinue deploy/production -n kontinue-system -f site.yaml \
  --set apiserver.idleRefillLimit=6,apiserver.activeRefillLimit=4,apiserver.adaptiveIdleExtra=8
helm upgrade kontinue deploy/production -n kontinue-system -f site.yaml \
  --set apiserver.idleRefillLimit=6,apiserver.activeRefillLimit=4,apiserver.adaptiveIdleExtra=8
```

For Kind, before running the normal deploy script, edit the API container
args in `deploy/04-apiserver-gateway.yaml`. Replace the two refill limits
and insert the third flag as follows. Keep 12 minimum and 8 burst slots.

```yaml
            - "--idle-refill-limit=6"
            - "--active-refill-limit=4"
            - "--adaptive-idle-extra=8"
```

To revert, set Helm values to 2, 1 and 0 in the same order, or restore
the two Kind limits and remove the third flag before reapplying the
manifest. Remove the new flag before rolling back to a pre-feature image.

With adaptation enabled, recently submitted default spares can suppress
redundant Pod lists until publication or the next sweep. They never grant a
create permit. Outstanding cold intents reduce active speculative parallelism
to a floor of one. A default cold request checks for a late idle publication
after acquiring its create permit. Disable adaptation to revert these paths.

启用自适应后，已提交的默认备用 Pod 足以覆盖缺口时可跳过重复列表查询。
发布或全量巡检后重新核对，缓存不能授权创建。冷请求占用活跃补池额度，
至少保留一路恢复能力。默认层冷请求拿到创建许可后再尝试预留新发布的槽。
将 adaptive-idle-extra 设为零可回退。


动态水位按连续两个五秒窗口的总请求数衡量持续需求，以较小窗口的四倍为限，向下取偶数。
超过基础水位一半（阈值最高 10）的部分用于扩容，受额外上限约束。
按基础缺口和扩容量之和逐步增加并发，达到半池时用满配置额度。
显式 SandboxPool 仍使用原目标，包括零。关闭自适应即可恢复固定策略。

Local concurrent DELETEs share only a wakeup signal. Followers check
authorization and lifecycle before and after the wait. If the owner fails,
one caller can retry under the distributed lock. Redis pipelines the final
activity timestamp and admission removal after proxy completion. Roll back
the API and gateway images together to restore independent lock attempts
and separate activity and admission writes. No database reset is needed.

同一副本的并发删除仅共享完成通知。等待者在等待前后独立检查权限和代际，
持有者失败后仍须获取分布式锁。网关完成转发后用一次 Redis 管道提交活跃时间
及准入清理。同步回退 API 和网关镜像即可恢复原逻辑，无需重置数据库。

Adaptive replicas batch a lone hint for 200 ms to protect foreground work.
With more than two spare starts in progress, skip this delay.
A second hint releases the batch at the next 50 ms flush. Startup concurrency
ramps faster beyond a fifth of the base deficit. When the last compatible
pull group has no idle Carrier, a request can take one FIFO turn per local
in-flight spare, bounded by two seconds or one poll interval, whichever
is shorter. Only the head probes. All callers use the normal worker offer,
eligibility, fencing and reservation path. Missing hints fall back to cold
placement. Disable adaptation to bypass this queue and batching delay.
Compare the replica counters kontinue_carrier_spare_waits_total and
kontinue_carrier_spare_wakes_total with API latency. Wakes indicate an idle
observation. They do not imply a successful reservation.

开启自适应时，在途备用槽不超过两个时单个通知聚合 200 毫秒，第二个通知使下一次 50 毫秒批处理立即处理。
基础缺口超过五分之一时加速恢复并发。最后一组兼容 worker 无空闲槽时，
按本副本看到的在途备用槽数量排队。仅队首探测，最多两秒或一个巡检周期，
取较短值。等待期间不持生命周期锁，醒来仍需正常抢占和栅栏检查。
关闭自适应即可回退。等待与唤醒计数按 API 副本统计，唤醒不保证预留成功。

If a follower first observes a running sandbox, it rechecks the same
authenticated lifecycle at the acquisition deadline. Only a transition
to Deleting earns the remaining join budget, measured from arrival.
跟随者先读到运行态时，在原争锁期限复核授权与代际。仅同代已进入删除状态
时使用从首次进入起算的剩余等待额度，其他争用仍返回冲突。

When a distributed lock stays busy beyond a local DELETE owner's last
affordable retry, followers recheck their own credentials and generation.
Only that generation can inherit the next retry time, within each caller's
original budget. Cancellation, other errors and normal completion publish
no delay. No authorization or result is shared.

外部生命周期锁持续繁忙、下一次退避将超出预算时，跟随者独立复核身份和代际，
仅同代沿用下次尝试时刻，各自仍受原期限限制。取消、其他错误和正常完成不传递
退避时间。身份判断和删除结果不共享。单独回退本项可恢复到上一提交的两个服务。

## Measurements / 压测结果

[Same-quota comparison, follow-up runs and CSV data](benchmarks/carrier-refill/README.md)
cover refill, placement and concurrent DELETE.

[同配额对照、复测与 CSV 数据](benchmarks/carrier-refill/README.md)涵盖补池、调度和并发删除。
