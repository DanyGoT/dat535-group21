# Problem log

This log keeps one entry per problem, newest first, with run IDs, log lines, measurements, fixes and
lessons for the report's reflection ([PROJECT.md](../../PROJECT.md), section 7).
Entries record what happened on their dates, and [README.md](../../README.md) owns the current state.

Up: [overview](overview.md) · Related: [evidence](evidence/README.md)

Entries:

| Date | Incident |
| ---- | -------- |
| 2026-11-27 | [Batched ET pushes ran Bronze and Silver out of heap](#2026-11-27--entur-started-batching-et-and-the-silver-decode-ran-out-of-heap) |
| 2026-11-27 | [Silver rebuild filled the data volume](#2026-11-27--the-silver-rebuild-filled-the-data-volume) |
| 2026-11-26 | [Deploys used up the static archive's starts](#2026-11-26--deploys-used-up-the-static-archives-daily-starts) |
| 2026-11-20 | [Data volume at 96 %](#2026-11-20--the-data-volume-reached-96--with-two-days-left) |
| 2026-11-16 | [Dashboard map took one click](#2026-11-16--the-dashboard-map-took-only-one-click) |
| 2026-11-12 | [DATEX weather added `depositionDepth`](#2026-11-12--statens-vegvesen-added-depositiondepth-to-datex-weather) |
| 2026-11-11 | [Dashboard builder memory](#2026-11-11--the-dashboard-builder-needed-more-memory-than-the-spark-job) |
| 2026-11-11 | [Travel-time periods off by 10 ms](#2026-11-11--npra-travel-time-periods-start-10-ms-after-the-boundary) |
| 2026-11-09 | [Empty DATEX delivery](#2026-11-09--failing-loudly-on-an-empty-snapshot-would-have-blocked-a-day-for-good) |
| 2026-11-07 | [Cached-data join lost matches](#2026-11-07--a-spark-bug-lost-join-matches-against-cached-data) |
| 2026-11-07 | [DATEX decode heap exhaustion](#2026-11-07--datex-silver-hung-after-running-out-of-heap) |
| 2026-11-06 | [ET deduplication changed predictions](#2026-11-06--dropping-repeated-et-states-changed-650-predictions) |
| 2026-11-05 | [Shared Spark lock blocked Bronze](#2026-11-05--a-long-silver-run-cost-us-a-day-of-bronze-and-nothing-said-so) |
| 2026-11-05 | [SX timestamp overflow](#2026-11-05--a-minimum-date-sx-timestamp-overflowed-during-utc-conversion) |
| 2026-11-04 | [Gold partition discovery](#2026-11-04--gold-must-discover-dates-from-silver-partition-paths) |
| 2026-10-29 | [DATEX writer heap exhaustion](#2026-10-29--datex-bronze-ran-out-of-heap-on-its-first-full-day) |
| 2026-10-28 | [Silver contract gaps](#2026-10-28--missing-and-malformed-real-time-data-crossed-silver-contract-boundaries) |
| 2026-10-28 | [NeTEx scope and versions](#2026-10-28--national-netex-references-need-scope-and-native-versions) |
| 2026-10-24 | [Bronze compression](#2026-10-24--bronze-parquet-was-26-larger-than-the-gzipped-input) |
| 2026-10-24 | [Bronze reader heap exhaustion](#2026-10-24--reading-bronze-payloads-killed-the-spark-driver) |
| 2026-10-24 | [Largest ET pushes marked corrupt](#2026-10-24--the-largest-et-pushes-were-marked-corrupt) |
| 2026-10-24 | [Bronze filled root disk](#2026-10-24--bronze-ran-out-of-disk-on-the-root-volume) |
| 2026-10-23 | [DATEX response assumptions](#2026-10-23--datex-did-not-behave-as-its-specification-suggested) |

Entry template:

```markdown
## YYYY-MM-DD — Short title

- **Area:** receiver / monitor / Bronze / Silver / Gold / CI/CD / VM
- **Symptom:** what we saw.
- **Evidence:** run ID, log excerpt, measurements.
- **Cause:** why it happened.
- **Fix:** what we changed (commit/PR).
- **Trade-off:** what the fix costs us, if anything.
- **Lesson:** what we take away for the design.
```

---

## 2026-11-27 — Entur started batching ET and the Silver decode ran out of heap

- **Area:** Bronze, Silver
- **Symptom:** The nightly prod run `45993521195` failed at Entur Silver for operating day
  2026-11-25 with `java.lang.OutOfMemoryError: Java heap space` in the vectorized Parquet reader,
  while decoding Bronze ET 2026-11-26 (`part-00013`, a request for 372,471,245 bytes). Gold was
  skipped. Bronze for 11-26 had succeeded.
- **Evidence:**
  - At 12:15 UTC on 11-26, right after the receiver's daily ET renewal, pushes fell from about
    4,000 a minute to 31, while bytes stayed at 130–160 MB a minute. An average push grew from
    ~30 kB to 2–6 MB, up to 19 MB. Bronze 11-26 holds 2.1 M ET rows for 148 GB of payload, against
    4.8 M rows for 152 GB on 11-25. 11-27 is batched all day, about 4,000 pushes an hour.
  - Reading that Bronze with read and Arrow batches of 8 still failed, in
    `HeapBytesDecompressor.decompress`: a Parquet page is decompressed whole, and 11-26's pages
    held about 100 pushes each (row groups of ~250 rows and 1.5 GB).
  - Main's Bronze on four batched hours (11-26, 13–16 UTC) passed in 217 s at 4.8 GB peak RSS,
    close to the limit: Parquet warned `Too much memory used`, with 0.5 GB in one page buffer.
  - `parquet.page.size.row.check.min=1` alone made it worse. Bronze on the same hours ran out of
    heap twice within 45 s, with up to 1.2 GB in one page buffer, and rewriting 400 real rows gave
    2 pages instead of 4. The second row was a 521-byte heartbeat. With
    `parquet.page.size.check.estimate` also off, the same rows gave 381 pages.
- **Cause:** Two row counts sized for small messages. Parquet checks a page's size after 100 rows
  and then extrapolates from the rows so far, so one small heartbeat postpones the next check by
  hundreds of large pushes. Silver's decode read 256 rows per Parquet batch and sent 500 per Arrow
  batch to Python, over 1 GB per task at 5 MB a push.
- **Fix:** Both Bronze writers check page size after every row (`PAGE_CHECK_EVERY_ROW` in
  [pipeline/bronze.py](../../pipeline/bronze.py)). Silver decodes 8 ET payloads per Parquet and Arrow
  batch, and DATEX 1, through one helper (`write_decoded` in
  [pipeline/silver.py](../../pipeline/silver.py)). With both, the same four hours passed Bronze
  in 272 s at 3.8 GB peak RSS, with no warning, and two of them decoded at batch 8 to 13.1 M and
  11.3 M rows. Bronze 2026-11-26 is rebuilt once, then Silver and Gold for 11-25 rerun.
- **Trade-off:** Bronze took a quarter longer on those hours (272 s against 217 s). Each Python
  decoder now holds a multi-MB XML tree, so the decode's peak RSS rose to 6.2 GB from 3.9 GB on
  the old pattern, within 7.9 GB of RAM and 4 GB of swap. One old-pattern hour (218,647 pushes)
  decoded in 107 s at batch 8 against 112 s at 256/500, to the same 5,968,531 rows.
- **Lesson:** The 2026-10-24 lesson, size batches by bytes and not rows, was applied to one
  setting. A source can change its message size without notice, so every row count on the payload
  path has to hold for the largest row. Nothing changed on our side, and the cause at Entur is
  **UNVERIFIED** ([realtime](../entur/realtime.md#pubsub-how-the-subscription-works)).

## 2026-11-27 — The Silver rebuild filled the data volume

- **Area:** VM, Silver, collector
- **Symptom:** The manual Silver rebuild's run for 2026-11-18 failed at 15:55:58 UTC with
  `No space left on device` while spilling in stage 257 (call predictions). In the same second the
  receiver failed to write one ET push (`OSError: [Errno 28]` in `_spool_body`), and the vehicle
  stream reconnected after 10 s.
- **Evidence:** The rebuild ran Entur Silver for 10-26…11-18 and DATEX Silver for 10-28…11-19,
  45 of 47 steps OK. Its decode caches had reached 69 GB for 32 UTC days, and one prediction step
  spills about 70 GB ([profile](evidence/silver-profile-2026-10-27.md)). After the failure the
  spill was gone and `/data` had 77 GB free. The other failed step, DATEX Silver 10-28, refused
  correctly: Bronze `datex-situation` lacks hours 00–10 of that day.
- **Cause:** The cleanup order removes caches older than three days, but nobody did during a
  rebuild that adds one each step.
- **Fix:** Deleted by hand all 79 cache folders of 10-25…11-16 and 11-20…23 (52 GB), keeping the
  days the next reruns read. `/data` had 128 GB free. Silver 11-18 was rerun by hand on 2026-11-28 and wrote the same
  1,868,135 stop calls. Before collection stopped that day, the caches of 11-17…19 and 11-24…25
  (18 GB) went too.
- **Trade-off:** A rerun of another day decodes its three UTC days again, about 32 min each.
- **Lesson:** Free space must cover the largest step's spill, not the daily growth. The
  collectors share the volume, so a full disk costs raw data as well as a batch run.

## 2026-11-26 — Deploys used up the static archive's daily starts

- **Area:** collector / CI/CD
- **Symptom:** No NeTEx or NSR archive for 2026-11-26. The monitor failed from about 10:15 UTC with
  `netex: last archived 31h 39m ago`.
- **Evidence:** `journalctl --user -u dat535-static` on 26 Nov: `04:15:12 ... Start request repeated
  too quickly ... Failed with result 'start-limit-hit'`. On 25 Nov the unit had started at 04:15:39
  (timer), 07:23 and 11:10 (deploys), and the deploy at 11:45 was already refused. 24 Nov looked
  the same, but that day's window closed before the next timer run.
- **Cause:** `deploy.sh` started `dat535-static.service` on every deploy to `main`. The unit allows
  `StartLimitBurst=3` per `StartLimitIntervalSec=1d`, so that a failed download retries at most twice.
  Three starts on 25 Nov kept the window open until 04:15:39 on 26 Nov, and the timer, which may
  fire anywhere in its default one-minute accuracy, fired 27 s earlier.
- **Fix:** Only the timer starts the archive. `Persistent=true` still catches up after the VM was down.
- **Trade-off:** A fresh install archives its first files at the next 04:15 UTC instead of at deploy.
- **Lesson:** A limit that protects a source must count only the starts that are meant to download.
  The loss is small: Silver takes the newest snapshot on or before the operating day, and the 25 Nov
  export already lists 26 Nov. Downloading by hand would not have helped either, since `static.py`
  skips anything within 20 h of the last download and would have skipped the next morning's file.

## 2026-11-20 — The data volume reached 96 % with two days left

- **Area:** VM
- **Symptom:** `/data` held 893 of 984 GB with 42 GB free, about two days at ~20 GB/day.
- **Evidence:** `du -sh /data/dat535/*`: landing 332 GB, prod 451 GB (Bronze 378, Silver 76),
  `silver-week-validation` 60 GB, dev 50 GB. Prod SIRI ET Bronze for 2026-10-15…24 (except 10-23)
  was still snappy at 8.7–24 GB/day, against ~8 GB/day for zstd days.
- **Cause:** Outputs from finished experiments were never removed: `silver-week-validation/bronze-backups/`
  (52 GB, the snappy ET partitions for 10-25…27 replaced by zstd rebuilds), a Silver checkpoint
  left by a killed run on 11-05 (7.4 GB), and dev Bronze from full-day tests on 10-15/16/18 (44 GB).
  Bronze written before the zstd change was never rebuilt.
- **Fix:** Deleted by hand those backups and checkpoint, plus every dated dev Bronze and dev Silver
  folder. Dev CI rebuilds its one-hour sample each run. `/data` dropped to 783 GB used, 151 GB free (84 %).
  Then rebuilt every prod Bronze day, 2026-10-15…11-19, one
  `workflow_dispatch` of `dat535-prod.yml` with `bronze_date` at a time: zstd throughout,
  current Bronze code on all days, and vehicles for 10-17…22, which landing had but Bronze lacked.
  All 36 runs succeeded between 13:27 and 20:19 UTC, about 11.5 min per day. Prod Bronze shrank
  from 378 to 285 GB, and `/data` ended at 696 GB used, 238 GB free (75 %).
- **Trade-off:** Seven hours of Spark lock. Silver days built
  before the rebuild no longer match their Bronze input until Silver is rerun.
- **Lesson:** A finished experiment's outputs are part of its cleanup. The workflow's concurrency
  group keeps one run waiting and cancels any older waiting run, so backfills are dispatched one
  at a time, each only when the workflow is idle.

## 2026-11-16 — The dashboard map took only one click

- **Area:** Gold
- **Symptom:** The first click on a stop opened it. Every later click on the map did nothing.
- **Evidence:** In a browser, the canvas holding the stop markers received no DOM events after the
  first selection, and the map had two `<canvas>` elements in its overlay pane instead of one.
- **Cause:** The markers were drawn on a canvas renderer of their own, the selection ring on
  Leaflet's default one. Adding the ring created a second full-size canvas above the markers. A
  canvas renderer only hands clicks to its own layers, and the ring is not interactive.
- **Fix:** [dashboard/app.js](../../dashboard/app.js) draws the rings on the markers' renderer.
- **Lesson:** With canvas rendering in Leaflet, every layer that shares a pane needs the same renderer.

## 2026-11-12 — Statens vegvesen added `depositionDepth` to DATEX weather

- **Area:** Silver (DATEX)
- **Symptom:** Flagged rows in `road_weather` jumped from ~800–1,050/day (Nov 5–11) to 34,937 on
  2026-11-12 and ~55,000/day from 2026-11-13 onward.
- **Evidence:** The multi-day [Silver quality report](evidence/silver-quality-2026-11.md) and
  [`silver-datex-2026-11-20.json`](evidence/silver-datex-2026-11-20.json) show 634,073 rows
  carrying `unknown_weather_quantity_depositionDepth` across Nov 12–23 (54,821 on Nov 20 alone).
- **Cause:** Upstream schema evolution: NPRA began publishing `depositionDepth` elements in
  `GetMeasuredWeatherData` around the first November snowfall.
- **Behaviour:** [`silver_datex_parse.py`](../../pipeline/silver_datex_parse.py) explicitly flags
  unrecognised weather quantities (`unknown_weather_quantity_<name>`) instead of crashing or
  silently dropping them. All 19 DATEX Silver days still published `complete, ready=true` and
  Gold's road conditions kept working without interruption.
- **Lesson:** Surfacing unknown source fields as non-blocking `dq_issue` flags (and summarizing
  them across days) turns silent upstream schema drift into an immediately visible metric. Mapping
  `depositionDepth` into its own typed column is a one-line change once its unit is verified.

## 2026-11-11 — The dashboard builder needed more memory than the Spark job

- **Area:** Gold
- **Symptom:** The first dashboard build over three Gold days peaked at 5.2 GB RSS in pandas.
  Moving the aggregation to Arrow made it worse: 7.1 GB after 35 s, then a join type error.
  The Gold Spark job that wrote the same data peaked at 2.9 GB.
- **Evidence:** `/usr/bin/time -f "%e s, %M KB"` on the VM: 114 s and 5,192,164 KB in pandas,
  35 s and 7,056,816 KB in Arrow. Input: 4.17 M `transfer_reliability` rows, each with a
  22-element histogram, about 49 MB of Parquet.
- **Cause:** Decoding all rows at once materialises every string key and every histogram. Pandas
  holds the histograms as Python objects, and a hash group-by over five string keys copies them again.
- **Fix:** [dashboard/build.py](../../dashboard/build.py) builds each of its 32 output shards from
  its own filtered scan (`pyarrow.dataset` with `hub_id in shard`). The check of run IDs and row
  counts reads only `_gold_run_id`, once per table. Peak 2.1 GB, 166 s, identical output.
- **Trade-off:** 32 scans of the same files, because hubs are spread over shards by size and
  Parquet statistics cannot skip row groups for them.
- **Lesson:** A small driver-side step is not small when it reads a fact-sized table. Bound it
  by the size of what it writes.

## 2026-11-11 — NPRA travel-time periods start 10 ms after the boundary

- **Area:** Gold
- **Symptom:** The first Gold run classed every departure near a road section as `unmeasured`.
  Not one of 316,642 found a travel-time period, although 58 % of periods had a measurement.
- **Evidence:** Gold run on 2026-11-09, `condition_levels.traffic`: `no_section` 1,305,872,
  `unmeasured` 316,642, nothing else. Silver `road_travel_time` for that day: all 58,176
  `period_start_at` values end in `:00.010` or `:05.010`.
- **Cause:** The join matched a departure's 5-minute floor to `period_start_at` exactly. NPRA's
  periods start 10 ms after the boundary.
- **Fix:** Both sides are joined on `floor(epoch / 300)` in
  [pipeline/gold.py](../../pipeline/gold.py), and the test fixture now carries the 10 ms offset.
  Rerun: free flow 164,045, slow 35,825, congested 44,269, unmeasured 72,503.
- **Trade-off:** None. Periods are unique per section and bucket.
- **Lesson:** An enrichment that returns no match for one level is a bug until shown otherwise.
  The run record's per-level coverage made this visible in one look.

## 2026-11-09 — Failing loudly on an empty snapshot would have blocked a day for good

- **Area:** Silver
- **Symptom:** Review asked that a well-formed DATEX snapshot with no content fail the day, not
  publish it empty and ready. Implemented as a contract error, it failed 2026-11-03.
- **Evidence:** One weather poll at 19:21:36 UTC, 1 KB, with `returnStatus fail`, "Delivery break"
  and no payload. It was the only one in ~12,000 polls of all five feeds, 2026-10-28 to 11-08.
- **Cause:** NPRA reports its own delivery failures as valid messages. Bronze is immutable, so
  every rerun of that day would have failed the same way.
- **Fix:** That answer is recognised and quarantined as `source_delivery_failed` in
  [pipeline/silver_datex_parse.py](../../pipeline/silver_datex_parse.py). Like a `fetch_error`
  poll it does not block the day, because the next snapshot repeats the data. Any other empty
  snapshot is still `unknown_message_shape` and fails the day.
- **Lesson:** Run a new failure rule over every day of real input before merging it. A rule that
  fails a day must leave a way for that day to pass again.

## 2026-11-07 — A Spark bug lost join matches against cached data

- **Area:** Silver
- **Symptom:** In the first run of the Silver ablation (branch `experiments/silver-ablation`)
  only 19.96 % of test calls had a stop-level history. Yet 99.6 % of their keys (line, quay, hour,
  day type) exist in the profile days. The loss was the same in every hour, and computing the same
  features again gave 43.7 %.
- **Evidence:**

  - With the profile not cached, the join gave 99.65 % every time.
  - With the profile cached, it was right the first time, while the cache fills, and then gave
    43.69 %. All 200 sampled misses exist in the cache.
  - The plan shuffles the calls into 4 partitions and reads the cache with no shuffle at all.
  - With AQE off it gave 99.65 %.
  - With AQE on and `canChangeCachedPlanOutputPartitioning=false` it gave 99.65 % three times.

- **Cause:** Spark 3.5.0 bug SPARK-45282 ("Join loses records for cached datasets"). A cached plan
  is optimised by AQE. Its real partitioning differs from what the join assumes, so matching rows
  end up in different partitions. A left join hides it, because rows are not lost and their
  columns are null.
- **Fix:** `spark.sql.optimizer.canChangeCachedPlanOutputPartitioning=false` in `create_spark`
  ([pipeline/bronze.py](../../pipeline/bronze.py)), so every job has it.

  - Entur Silver caches nothing.
  - DATEX Silver caches the quays before its spatial joins. It was rebuilt for 2026-11-02 to
    11-04, and its quay links are identical.
  - The ablation cached its profile. Only it was wrong, and it was rerun.

- **Lesson:** A grain check (rows in = rows out) does not catch a left join that finds too few
  matches, so check coverage too. What made us look was that 19.96 % looked like the 20 % sample
  rate. That was a coincidence.

## 2026-11-07 — DATEX Silver hung after running out of heap

- **Area:** Silver
- **Symptom:** DATEX Silver for 2026-11-03 stayed at stage 4, `(5 + 1) / 6`, for 27 minutes with
  the JVM and Python idle, holding the Spark lock. 2026-11-02 had taken 128 s.
- **Evidence:** `java.lang.OutOfMemoryError: Java heap space` in the thread
  `stdout writer for python`, while decompressing a payload page
  (`HeapBytesDecompressor.decompress` under `VectorizedColumnReader.readPage`). The heap was 3 GB,
  with four tasks. The day's situation snapshots are up to 27.3 MB each, 2026-11-02's up to
  25.3 MB.
- **Cause:** Each task read 4 snapshots per Parquet batch into one column buffer that grows by
  doubling, then copied them into rows for Arrow. Four tasks hold most of the heap before a page is
  decompressed. When the thread that feeds Python dies, Spark does not fail the task, and Python
  waits for input forever.
- **Fix:** `columnarReaderBatchSize` 1 for the DATEX decode (`ONE_SNAPSHOT_AT_A_TIME` in
  [pipeline/silver_datex.py](../../pipeline/silver_datex.py)). The rerun took 107 s. There are
  about 285 snapshots a day, so batching bought nothing. The hung step was stopped by hand.
- **Lesson:** Size buffers for the largest row, not the average. A Spark job can also hang instead
  of fail, so a step that holds the lock needs someone watching the clock. The nightly run's
  `flock -w` only protects the waiter.

## 2026-11-06 — Dropping repeated ET states changed 650 predictions

- **Area:** Silver
- **Symptom:** The faster decoder (each UTC day once, only changed states) reproduced every stop
  call time of 2026-10-29 exactly. But 621 of 33 M `call_prediction` rows had another predicted
  time (median 10 s off) and 29 were missing.
- **Evidence:** Compared key by key with the published run.

  - Raw messages of one AKT call. The copy at 14:14:43.8 (recorded :33.5) says 15:39:41. So does
    the copy at 14:14:44.9 (recorded :34.5). The one at 14:14:45.0 is a replay recorded at :33.7
    that says 15:39:31.
  - One INN journey. Its 01:02 message was missing because the same task had read the 03:57 one
    first.
  - After a first fix 6 remained. A TRO call's 18:47 state was dropped as a repeat of its 15:xx
    state, because that task read a piece of hour 15 and then one starting at 18:47. The states in
    between were in other tasks.

- **Cause:** Two assumptions in "keep the first copy of a state":

  1. The as-of rule drops a late replay of older data because a newer copy was seen. The newer
     copy was the repeat we dropped.
  2. A task's rows are not one unbroken run of messages. Spark packs pieces of several hourly
     files into one task, largest first, so the input can jump back or forward over hours.

- **Fix:** The decoder remembers the newest copy of each entity even when it drops it, and drops a
  replay that is older and adds no actual time (`says_something_new` in
  [pipeline/silver_parse.py](../../pipeline/silver_parse.py)). Its memory starts over wherever
  consecutive rows are more than 60 s apart, either way. Messages are at most 9.5 s apart even at
  night, and arrival order jitters by at most 0.4 s (5,776 steps back in 400,802 lines).
- **Result (2026-10-29, key by key against the published run):** No prediction, call or journey is
  missing. Vehicles and SX are identical. 2 of 33.0 M predictions differ (3 s). 100 have a later
  `available_at` (4 to 26 s in a sample). All of them are at one task boundary, 15:52:13.
- **Trade-off:** Memory does not cross a task boundary. Before 15:52:13 a task dropped an AKT
  copy (recorded 15:52:02.4) as a repeat. The next task starts fresh, so the replay at 15:52:16.9
  (recorded 15:52:01.6) is kept. The as-of rule never saw the newer copy, so the replay counts.
  Carrying memory across tasks would need ordered input or a second pass, which is not worth 102
  rows.
- **Lesson:** An optimisation that drops rows must preserve every rule downstream that reads those
  rows, and a row order the engine never promised is not an order.

## 2026-11-05 — A long Silver run cost us a day of Bronze, and nothing said so

- **Area:** Bronze, CI/CD
- **Symptom:** Prod run 74 failed in **Run Bronze** after exactly 3 h with no Spark output. SIRI and
  vehicles Bronze for 2026-11-04 were never written. It was found a day later, in an audit, because
  the status page only watches the collectors and the next night's run only does its own day.
- **Evidence:**

  - GitHub Actions run `42010536942`. `flock -w 10800` gave up at 13:25 UTC.
  - A manual 4-hour Silver validation held `/data/dat535/.spark.lock` from 10:22 to 14:19.
  - Its runner reserved the "nightly slot" until 06:00 UTC, but the 03:00 cron has started at
    08:09-10:36 UTC since October.

- **Cause:** One lock, and one job holding it longer than the others wait. GitHub delays scheduled
  runs by hours, so a slot can't be reserved around them.
- **Fix:** Run 76 reran the day by hand. Run 77 reran 2026-10-28 for the DATEX that #35 left
  empty. Silver no longer takes 4 hours ([overview.md](overview.md), section 3), which removes the
  cause. Automatic catch-up and an alert were built and rejected (#39). Rejecting them kept less
  code to explain and left reruns manual.
- **Trade-off:** A lost day shows only in the failed run's email or the next audit. After long
  manual jobs, check with `ls /data/dat535/prod/bronze/siri-et | tail`.
- **Lesson:** Long manual runs on the shared lock are themselves an operational risk. Keep them
  away from the morning, and look at the batch after them.

## 2026-11-05 — A minimum-date SX timestamp overflowed during UTC conversion

- **Area:** Silver parser and full-feed validation.
- **Symptom:** The first complete-input 2026-10-29 pilot failed after 6 h 30 min while
  decoding SX, after finishing the large ET input. No Silver day or Gold output was published.
- **Evidence:** [Failed run record](evidence/silver-2026-10-29-baseline-failed.json),
  `local-20261104T181119Z-620f6795`. Two of 4,701 closed SX envelopes contain
  `StartTime=0001-01-01T00:00:00+00:53:28`. Python parses that offset, but conversion to
  UTC would precede year 1 and raises `OverflowError`.
- **Cause:** `timestamp()` in [pipeline/silver_parse.py](../../pipeline/silver_parse.py) handled
  invalid syntax and missing offsets, but omitted this boundary case, where the input is
  representable and its UTC value is not.
- **Fix:**

  - Handle `OverflowError` with the existing invalid-timestamp policy: preserve the source
    record, set that typed value to null, and add `invalid_validity_start`.
  - The original XML remains unchanged in landing and traceable through Bronze, and its content
    hash remains intact.
  - Decode the small SX/vehicle feeds before nationwide ET to expose decoder exceptions earlier.

- **Validation:** The regression includes the actual offset and both UTC range boundaries.
  A read-only pass over all 4,701 real SX envelopes produced 5,947 situation versions and
  1,439 controls. Spark's row verifier/converter accepted every row, with exactly two
  `invalid_validity_start` flags. Full retry validation is tracked in the
  [week evidence](evidence/silver-week-2026-10-26-to-2026-11-01.md).
- **Trade-off / lesson:** A timestamp with a legal ISO offset can still be outside the
  target type after standardisation. Exercise the full small feeds before a long ET run.

## 2026-11-04 — Gold must discover dates from Silver partition paths

- **Area:** Gold, Silver consumer contract.
- **Symptom:** The first VM scorecard run failed with `UNRESOLVED_COLUMN` for
  `operating_date` while reading the saved national line reference table.
- **Evidence:** The 2026-10-26 Silver sample stores that reference date in
  `line/operating_date=2026-10-26/`, without repeating it in the Parquet columns. The first
  fixture tests passed because their files did repeat the date.
- **Cause:** Gold read a single partition directory without declaring the table root, so
  Spark did not discover the partition key. Fact files and reference files need not have
  the same physical representation of a partition column.
- **Fix:** Declare `basePath` for each Silver table read in
  [pipeline/gold_scorecard.py](../../pipeline/gold.py) (now `gold.py`), so Spark recovers the partition
  date. The regression fixture now omits the physical date column. No Silver files were changed.
- **Validation:** All 5 Gold tests passed. The VM run reconciled 76,186 journeys and
  1,855,992 calls into 3,953 line/day rows. See the
  [example run record](evidence/gold-2026-10-26-sample.json).
- **Trade-off / lesson:** A partition key is part of the dataset contract, even when it is
  absent from individual files. Test consumers against the physical files as well as
  convenient in-memory fixtures.

## 2026-10-29 — DATEX Bronze ran out of heap on its first full day

- **Area:** Bronze, VM
- **Symptom:** The scheduled prod run failed in **Run Bronze DATEX** after ~35 s with
  `java.lang.OutOfMemoryError: Java heap space` while writing `datex-situation/date=2026-10-28`.
  SIRI and vehicles Bronze for the same day had succeeded (issue #35).
- **Evidence:**

  - GitHub Actions run `40849746177` (prod, schedule). Parquet logged
    `InternalParquetRecordWriter: Too much memory used`.
  - Every situation line is one snapshot of ~26.6M characters, twelve per hour file.
  - 2026-10-28 had 13 hour files, because DATEX was deployed at 11:30 UTC. They are 339 MB
    gzipped, and the job coalesces them into 3 write tasks of ~50 snapshots each.
  - The same code on the same day on the VM failed again after 37 s.

- **Cause:** Parquet first measures how much a writer has buffered after
  `parquet.page.size.row.check.min` = 100 rows, for pages and row groups alike. A task with
  fewer rows than that keeps all of them in one page until it closes. That is ~1.3 GB of snapshots
  per task, three tasks at once, plus the JSON parser's copies of each line, against a 4 GB heap.
  The dev workflow only ever ingests one hour (12 snapshots), so this first showed on the first
  full day in prod.
- **Fix:** The DATEX write in [pipeline/bronze_datex.py](../../pipeline/bronze_datex.py) sets
  `parquet.page.size.row.check.min` to 1, so the writer measures from the first row and writes a
  page per snapshot. On the VM the same day took 55 s with the 4 GB heap, and it also passes with
  2 GB. All five feeds ran in 60 s with no bad rows.
- **Trade-off:** The writer measures its buffers after every row. With ~150–300 rows per feed
  and day that costs nothing. [`bronze.py`](../../pipeline/bronze.py) keeps the default, because
  ET rows are mostly small and it has run daily without this problem.
- **Lesson:** Parquet's memory control counts rows before it counts bytes, so a column of
  uniformly huge values defeats it. Run a new source's Bronze on a full real day before it is
  scheduled, not only the dev workflow's single hour.

## 2026-10-28 — Missing and malformed real-time data crossed Silver contract boundaries

- **Area:** Silver, readiness and regression coverage.
- **Evidence:** The review of PR #34 found these, and each was reproduced before the fix:

  - 120 corrupt envelopes spanning every required hour published `ready=true`.
  - A vehicle's available dated alias left its operating date null.
  - A known cancellation with no call history produced no sample.
  - A GraphQL error-array payload raised `AttributeError`.

- **Cause:** Hour presence was treated as sufficient coverage without gating all source
  contract failures. Journey lookup and prediction sampling assumed a particular ID/call
  shape, while the vehicle decoder assumed every transport payload was an object.
- **Fix:** See the Silver tests
  ([pipeline/tests/test_silver.py](../../pipeline/tests/test_silver.py)).

  - Gate all Bronze envelope/vehicle shape failures.
  - Resolve explicit dated aliases.
  - Preserve cancellation targets without call versions and retain their journey evidence.
  - Decode transport errors before accessing data objects.

- **Validation:** Offline regressions cover strict/partial runs with all hours present,
  preservation of the previous marker, both ID forms, cancellation before any call update,
  cutoff timing, error arrays and unexpected envelope shapes.
- **Trade-off / lesson:** Strict source-contract failures require repair or an explicit
  exploratory run, even if only one envelope is affected. Field-level quality flags remain
  nonfatal. Test combined missing/error states rather than only valid messages and isolated
  parser fields.

## 2026-10-28 — National NeTEx references need scope and native versions

- **Area:** Silver, reference data.
- **Symptom:** A parser keyed only by calendar-assignment ID rejected FIN. Choosing shared
  calendars from filenames left SKY/RUT references unresolved. An operator join also found
  multiple versions of the same ID in the national archive.
- **Evidence:** `netex/date=2026-10-26`:

  - FIN assignment `Cal2026102644412-Jan_Fri_01-X` repeats for different `DayTypeRef` values.
  - `SKY_arbergsdalen_sande.xml` contains a `FlexibleLine`.
  - VIL/VYX fixed lines reference definitions in flexible shared files.
  - `KOL:Operator:312` appears at versions 6 and 1551.

- **Fix:** Preserve assignment selectors, inspect the XML line type, resolve fallback date
  rules in their own shared-file scope, and select the highest numeric reference version.
  Conflicting values at the same version still fail before a fact join.
- **Validation:** The complete national plan produced 76,186 journeys and 1,855,992 calls.
  The 1,879 missing quay mappings remained flagged. Offline regressions cover each case.
  Run record: [Silver sample evidence](evidence/silver-2026-10-26-sample.json).
- **Trade-off / lesson:** Two-pass line parsing and scoped dictionaries cost extra XML
  reads, but avoid deleting valid services or silently multiplying facts. Native IDs alone
  do not always identify an exported child relation.

## 2026-10-24 — Bronze Parquet was 2.6× larger than the gzipped input

- **Area:** Bronze, VM
- **Symptom:** A day of ET took ~8.5 GB in landing (gzip) but ~22 GB in prod Bronze. At that
  rate the 984 GB data volume would have been full by mid-November.
- **Evidence:** `du` on `/data/dat535/prod/bronze/siri-et/date=2026-10-19..22` showed
  19.9–24.1 GB per day. One hour (`siri-et/date=2026-10-22/hour=08`, 589 MB gzipped) was written
  three ways on the VM:

  - snappy gave 1,621 MB in 126 s.
  - gzip gave 626 MB.
  - zstd gave 558 MB in 129 s.

- **Cause:** Bronze stores each push as one string of up to ~16M characters. Snappy is built for
  speed and barely compresses large XML, while zstd finds the repetition.
- **Fix:** `spark.sql.parquet.compression.codec=zstd` in `create_spark`
  ([pipeline/bronze.py](../../pipeline/bronze.py)).
- **Trade-off:** None measured. The write time is the same, and a day takes ~14 GB less.
- **Lesson:** A default that is right for typical tables with small columns can be wrong for ours
  with huge strings. Measure the layer's size against its input.

## 2026-10-24 — Reading Bronze payloads killed the Spark driver

- **Area:** Bronze, Silver, VM
- **Symptom:** Summing `length(payload)` over one hour of Bronze ET ended with the driver JVM gone
  (`Java heap space`, then `Connection refused` from py4j).
- **Evidence:** Same hour as in the entry above, `local[4]`, `spark.driver.memory=3g`.

  - The default `columnarReaderBatchSize` (4096) crashed.
  - 256 took 23 s and 64 took 21 s.
  - The hour holds 207,380 pushes and 10.8 G characters. The largest push is 15.9 M.

- **Cause:** The vectorized Parquet reader decodes 4096 rows per batch. With multi-MB strings
  and four tasks at once, the batches alone exceed the heap.
- **Fix:** `spark.sql.parquet.columnarReaderBatchSize=256` in `create_spark`
  ([pipeline/bronze.py](../../pipeline/bronze.py)), so Silver inherits it.
- **Trade-off:** None measurable at this size.
- **Lesson:** Silver will read every payload, so size reader batches by bytes, not rows.

## 2026-10-24 — The largest ET pushes were marked corrupt

- **Area:** Bronze
- **Symptom:** Every prod Bronze run reported 1–2 `corrupt` ET rows.
- **Evidence:** The two on 2026-10-22 (hour 21) had raw lines of 21,557,914 and 22,773,516
  characters. In a test, Spark 3.5.0 read a 19,999,000-character string and marked a
  20,000,100-character one corrupt.
- **Cause:** Spark 3.5's JSON reader uses Jackson 2.15, which caps strings at 20,000,000
  characters by default. Overriding Jackson's global default did nothing, because Spark builds its
  own constraints from the reader option `maxStringLen`.
- **Fix:** `.option("maxStringLen", 2**31 - 1)` on every JSON read of landing in
  [pipeline/bronze.py](../../pipeline/bronze.py) and
  [pipeline/bronze_datex.py](../../pipeline/bronze_datex.py), with a regression test. A DATEX
  situation snapshot (~28.6 M characters) would otherwise always be corrupt.
- **Trade-off:** None. Rerun old days to reclassify their rows.
- **Lesson:** "corrupt" rows deserve a look even when there are only two. They were the
  biggest messages, likely full snapshots after a re-subscribe.

## 2026-10-24 — Bronze ran out of disk on the root volume

- **Area:** Bronze, VM
- **Symptom:** The scheduled prod Bronze run failed after ~3.5 minutes with
  `java.io.IOException: No space left on device`.
- **Evidence:**

  - GitHub Actions run `40076009618` (prod, schedule).
  - Spark log:
    `SparkOutOfMemoryError: error while calling spill() on UnsafeExternalSorter : No space left on device`.
  - VM disks: root `/dev/vda1` 38 GB (81 % used, 7.4 GB free), data volume `/data` 984 GB.
  - A leftover `/tmp/blockmgr-*` from an earlier crashed run held 988 MB.

- **Cause:** `df.write.partitionBy("date")` makes Spark sort rows by the partition column
  before writing, even though `date` was a single constant per run. With ~200 GB of ET lines
  per day the sort spills to `spark.local.dir`, which defaults to `/tmp` on the small root disk.
- **Fix:** Bronze writes each day straight into `siri-<feed>/date=<day>` with overwrite
  instead of using `partitionBy`. No sort, no spill. Readers of the feed root still get `date`
  through partition discovery. Moving `spark.local.dir` to `/data` was rejected. `/data` is a
  network-mounted volume, so spilling there trades a full-disk failure for slow network I/O, and
  the spill would still cost a full extra write of the day.
- **Trade-off:** Lost atomic replacement of a day. Overwriting a path deletes it before the
  write starts, so a failed rerun leaves the day missing until it is rerun. Bronze can always
  be rebuilt from the immutable landing zone. With `partitionBy` and dynamic overwrite the old
  partition survived a failed run.
- **Lesson:** Spark operations that look free, such as `partitionBy` on a constant, can trigger
  hidden sorts and shuffles. Check the physical plan and where spills land. Silver will need real
  shuffles, so local spill space must be planned for, not left at the default.

## 2026-10-23 — DATEX did not behave as its specification suggested

- **Area:** collector (DATEX)
- **Symptom:** The poller was designed around conditional GET (`If-Modified-Since`, 304) and
  gzip, as NPRA's spec describes for "some" services.
- **Evidence:** One GET per feed from the VM showed no `Last-Modified` and no `Content-Encoding`
  on any of the five feeds. A situation snapshot is 28.6 MB. Two GETs 20 s apart returned
  byte-identical travel time and weather snapshots.
- **Cause:** The spec is generic, and our services support neither.
- **Fix:** Fixed intervals per feed, set from measured sizes and NPRA's cadence. Change is
  detected by hashing the body, where identical bytes mean no change. A fake-server test also
  found that `http.client`'s `read(n)` returns short instead of raising when a server closes
  early, so the poller ([collector/datex.py](../../collector/datex.py)) now checks
  `Content-Length` itself.
- **Trade-off:** Every poll downloads the full snapshot. That is ~8.8 GB/day, nearly all of it
  situations.
- **Lesson:** Verify a source against real responses before designing around its documentation.
