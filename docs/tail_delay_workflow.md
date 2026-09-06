# DS Tail Delay Workflow

Read this workflow before changing DS scheduling, assembling-delay analysis,
or QoE-allocation behavior. Routine implementation work does not require a
multi-group experiment. Use the experiment guidance when explicitly requested
or when reporting a performance claim.

## Validation Scope

- For routine code changes, build the affected target, run focused unit tests,
  and run relevant syntax or static checks.
- Network-trace group tests are optional unless the user explicitly requests
  them or the result will be used to make a performance claim.
- When running an experiment, choose enough representative groups for the
  claim. There is no fixed minimum group count.
- For DS performance comparisons, prefer both `SS` vs `SS+DS` in the same test
  batch and old `SS+DS` vs new `SS+DS` when a pre-change baseline is available.
- Use `--lock-abr-decisions` unless the change is explicitly about ABR
  decisions. This keeps each chunk bitrate fixed within a group, so QoE changes
  are attributable to transport behavior.
- Use `--abnormal-gap-sec 15` so long stalls are preserved in abnormal logs.

## Optional Experiment

From `exp/`, select groups appropriate for the investigation. For example:

```bash
./qoe_test.py bbb -m 2 --only-group 1-3 \
    --lock-abr-decisions --abnormal-gap-sec 15
```

`--only-group` accepts a single group, a range, or a comma-separated mix, such
as `5`, `1-10`, or `1,3,7-9`.

Before relying on results, rebuild the binaries after C changes:

```bash
cmake --build build --target demo_server demo_client -j 4
```

Also run:

```bash
python3 -m py_compile exp/plot/assembling_delay.py
git diff --check -- exp/plot/assembling_delay.py src/transport/xqc_weighted_stream_scheduler.c
```

## Metrics To Report

When a multi-group experiment is run, report these for `SS` and `SS+DS`:

- `assembling_delay`: mean with 95% CI, p50, p90, p95, p99.
- Tail event count above 200 ms.
- `avg_qoe`.
- QoE components: bitrate, switch penalty, rebuffering time, waste rate.

The expected claim is not only "tail delay decreased". State whether the
reduction is visible in QoE or explain why it is not, for example because ABR
decisions are locked, rebuffering is already zero, or the remaining tail occurs
after buffered playback can absorb it.

## Assembling-Delay Tail Analysis

Use the repo script to locate concrete tail samples:

```bash
python3 exp/plot/assembling_delay.py \
    exp/stats_YYYYMMDD_HHMMSS \
    --tail-threshold-ms 200 \
    --log-dir exp/xplayer_log \
    --tail-limit 80
```

For multiple per-group stats directories, run the script on all of them or
merge their CSV rows before summarizing. The tail report should include:

- group and test name.
- stream id, video id, chunk id.
- max delay and full delay list.
- `Out of order` count and download cost.
- nearest preceding `SMDP` and `CLIENT QoE Allocation` lines.

## Client Log Checklist

For every `Delay > 200ms` sample, inspect the matching client log in
`exp/xplayer_log/<group>-<mode>.log`:

- Was this `SS` or `SS+DS`?
- Was the stream split, or was allocation effectively single stream
  (`ratio=1.000` and others zero)?
- Did the allocation ratio for the same video change while the stream was
  active?
- Was `LowBufferGuard=1` active?
- How large were `Out of order`, `Cost`, and throughput?
- Did the long delay affect playback (`Rebuf`) or was it hidden by buffer?

## Server Log Checklist

Use `exp/slog.log` immediately after the run if it still corresponds to the
tail sample. Otherwise use the server delta appended to the matching
`xplayer_log` file, or preserved abnormal logs.

For the tail stream id, search:

```bash
rg -n "stream_id:<STREAM_ID>\\b|packet_lost|repair:|LOSS_DETECTION|path_id:" exp/slog.log
```

Classify the cause:

- DS split / ratio churn: the same active stream has low offsets on one path and
  later offsets on another path, and allocation/path ratio changes while the
  stream is still sending.
- Single-stream fallback issue: only one positive/sendable stream exists but DS
  still changes path-level behavior.
- Loss recovery HOL: high `Out of order`, `packet_lost`, `repair`, or long
  `loss_delay` blocks lower offsets; both `SS` and `SS+DS` may show similar
  tail.
- Application/ABR stall: long gaps in client logs without transport completion,
  or decisions delayed by ABR/SMDP computation.

Only patch DS for the first two categories. If the remaining tail is loss
recovery HOL in both `SS` and `SS+DS`, do not hide it with defensive DS code;
report it separately and consider a targeted loss-recovery or retransmission
policy change.

## Performance-Claim Checklist

A performance claim based on a DS tail-delay experiment should include:

- The selected groups and why they are representative.
- `SS+DS` assembling-delay mean/p95/p99 or `>200ms` tail count improves versus
  the relevant baseline.
- The QoE table is checked, and the answer states whether bitrate, switch
  penalty, rebuffering, or waste rate changed.
- Any remaining `Delay > 200ms` samples are classified with client and server
  evidence.
- The final response lists result directories and commands used.

These experiment items are not acceptance requirements for routine code
changes that make no measured performance claim.
