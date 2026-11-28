# Evidence

Run records and reports from real VM executions support the numbers cited in the docs.
The week log records failures, fixes and resource measurements.

Up: [system overview](../overview.md) · Related: [problem log](../problems.md),
[Silver](../../pipeline/silver.md#evidence-and-measurements),
[Gold](../../pipeline/gold-example.md#validated)

The November 2026 scheduled prod records and Silver quality report reflect the current schema-2
Entur Silver and schema-1 DATEX Silver code. Earlier October records are kept as historical
before/after evidence (schema 1, prior to operating-date derivation and implausible-delay flags).

The one-off scripts that produced the measurements below are on the
[`experiments/evidence`](https://github.com/DanyGoT/dat535-group21/tree/experiments/evidence/docs/report/evidence) branch. Main keeps only their records.

## Scheduled prod runs and Silver quality, 2026-11

Extracted from scheduled GitHub Actions prod artifacts (`prod-bronze-runs-143`,
`prod-silver-runs-143`, workflow run `45402302399`).

| File | Shows |
| ---- | ----- |
| [`silver-quality-2026-11.md`](silver-quality-2026-11.md) | 20-day Entur Silver funnel, plan coverage, quarantine drop (4.04M → 0–3/day), `dq_issue` totals, top `actual == aimed` operators, and 19-day DATEX quality (including `depositionDepth` schema drift) |
| [`bronze-2026-11-20.json`](bronze-2026-11-20.json), [`bronze-datex-2026-11-20.json`](bronze-datex-2026-11-20.json) | Complete weekday Bronze runs (`gh-44895514041-1`): 4.93M ET, 3.2k SX, 2.11M vehicles, 0 bad rows, all 5 DATEX feeds |
| [`silver-2026-11-20.json`](silver-2026-11-20.json) | Complete schema-2 Entur Silver (`gh-45014021086-1`): 1.88M stop calls, 96.86 % reporting share, 0 quarantined, 1h 2m |
| [`silver-datex-2026-11-20.json`](silver-datex-2026-11-20.json) | Complete schema-1 DATEX Silver (`gh-44895514041-1`): 2,931 situations, 65,935 weather rows, 58,176 travel-time periods, 0 quarantined, 2m 05s |

## Bronze reruns, 2026-10-15 to 11-19

Collected on 2026-11-26 from every Entur Bronze run record on the VM.

| File | Shows |
| ---- | ----- |
| [`bronze-reruns-2026-11-26.json`](bronze-reruns-2026-11-26.json) | 89 runs over 36 days, every day built at least twice (84 by Actions, 5 local), weeks apart and across code changes: every rerun of a day and dataset (98 pairs) wrote the same row count |

## Transfer join, 2026-11-23

Run on 2026-11-26 with `transfer_pairs.py` against a copy of prod Silver.

| File | Shows |
| ---- | ----- |
| [`transfer-pairs-2026-11-23.json`](transfer-pairs-2026-11-23.json) | 1.96M arrivals and 1.98M departures: a join on hub alone compares 663M pairs, Gold's 15-minute bucket join 19.9M (33x fewer), of which 11.9M lie within 15 min; Gold keeps 4.47M observed connections |

## The final state of a call, 2026-11-24

Run on 2026-11-26 with `latest_benchmark.py` against a copy of one decoded
prod ET day, on a laptop with Silver's Spark settings (local[4], 4 GB driver, 32 partitions).

| File | Shows |
| ---- | ----- |
| [`latest-benchmark-2026-11-24.json`](latest-benchmark-2026-11-24.json) | Silver's `max_by` against a `row_number` window, three runs each: both keep the same 2.58M of 140M call versions, both plans reduce to 11.6M rows before the shuffle, medians 332 s and 325 s, and both spill about 9 GB to disk while sorting |

## Where a Silver day goes, 2026-10-27

Profiled on 2026-11-26 with `silver_profile.py`, from the Spark status API
of the rebuild's run for that day.

| File | Shows |
| ---- | ----- |
| [`silver-profile-2026-10-27.md`](silver-profile-2026-10-27.md), [record](silver-profile-2026-10-27.json) | 68 min: decoding one UTC day 47 %, `call_prediction` 26 % with 70 GB spilled from four shuffles of 140M versions, references broadcast, no skew, 32 partitions too few only for `call_prediction` |

## What Silver's ET window misses, 2026-11-24

Run on 2026-11-26 with `late_data.py` against the same decoded day.

| File | Shows |
| ---- | ----- |
| [`late-data-2026-11-24.json`](late-data-2026-11-24.json) | Call versions of one UTC day by operating day: 99.1 % for that day, 0.8 % for the next, 0.09 % for the day before. 15,840 (0.011 %) belong to no window that reads it, all announcements for later days, none with an actual time, 222 early cancellations |

## Rush-hour ingest, 2026-11-12 and 15

Run on 2026-11-20 with `rush_hour.py` against prod Bronze and Silver, plus the
panel's Prometheus history. Read-only, outside the pipeline.

| File | Shows |
| ---- | ----- |
| [`rush-hour-ingest-2026-11.md`](rush-hour-ingest-2026-11.md) | Why the ingest rate peaks: running journeys, restatements per journey, bytes each |
| [`rush-hour-2026-11-12.json`](rush-hour-2026-11-12.json), [`-15`](rush-hour-2026-11-15.json) | Per hour and codespace: ET messages, journey restatements, calls, bytes, planned journeys; vehicle reports |
| [`rush-hour-panel-2026-10-16-to-11-19.json`](rush-hour-panel-2026-10-16-to-11-19.json) | Uncompressed bytes landed per hour and feed, from Prometheus |

## Gold over every Silver day, 2026-10-26 to 11-26

| File | Shows |
| ---- | ----- |
| [`gold-2026-10-26-to-11-26.md`](gold-2026-10-26-to-11-26.md) | The schema-4 rebuild of all 32 days: run IDs, totals and runtimes per day, and the late shares, connection holds, road-condition differences and countdown accuracy in the report |
| [`gold-dashboard-2026-11-countdown.png`](gold-dashboard-2026-11-countdown.png) | The countdown view over the 32 days |

## Gold with road data, 2026-11-05, 08 and 09

Run on 2026-11-11 with schema-2 [`gold.py`](../../../pipeline/gold.py) against prod Silver
(Entur schema 2 and DATEX, all `complete, ready=true`), written to a separate output root.

| File | Shows |
| ---- | ----- |
| [`gold-2026-11-05.json`](gold-2026-11-05.json), [`-08`](gold-2026-11-08.json), [`-09`](gold-2026-11-09.json) | Run records: Silver and DATEX run IDs, four table sizes, totals, condition coverage, runtime |
| [`gold-dashboard-2026-11-transfers.png`](gold-dashboard-2026-11-transfers.png) | Dashboard over the three days: transfers from bus 42 at Lysaker |
| [`gold-dashboard-2026-11-roads.png`](gold-dashboard-2026-11-roads.png) | Late departures under road conditions, matched on mode and hour |
| [`gold-dashboard-2026-11-mobile.png`](gold-dashboard-2026-11-mobile.png) | A transfer's chance by spare minutes and hour at 390 px |

## Complete day, 2026-10-29

These records come from the first scorecard job, before it became [`gold.py`](../../../pipeline/gold.py).
This operating day was validated end to end on 2026-11-05.
Both publication records say `complete`, `ready=true`.

| File | Shows |
| ---- | ----- |
| [`silver-2026-10-29.json`](silver-2026-10-29.json) | Input coverage, table counts, issues and runtime |
| [`gold-2026-10-29.json`](gold-2026-10-29.json) | Gold totals reconciled against that Silver run |
| [`gold-line-scorecard-2026-10-29.md`](gold-line-scorecard-2026-10-29.md) | Generated scorecard report, top 25 reported lines |
| [`gold-dashboard-2026-10-29.png`](gold-dashboard-2026-10-29.png), [mobile](gold-dashboard-2026-10-29-mobile.png) | The first scorecard viewer showing that day |

## Bounded sample, 2026-10-26

The first sample used the full national plan and a few real-time messages.
Both archived records say `partial`, `ready=false`.
These sample artifacts do not describe the current prod marker for that date.

| File | Shows |
| ---- | ----- |
| [`silver-2026-10-26-sample.json`](silver-2026-10-26-sample.json) | Silver run record of the sample |
| [`gold-2026-10-26-sample.json`](gold-2026-10-26-sample.json) | Gold run record of the sample |
| [`gold-line-scorecard-2026-10-26-sample.md`](gold-line-scorecard-2026-10-26-sample.md) | Generated sample scorecard |

## Getting a full day through Silver

The one-off validation did not complete all seven requested operating days.

| File | Shows |
| ---- | ----- |
| [`silver-week-2026-10-26-to-2026-11-01.md`](silver-week-2026-10-26-to-2026-11-01.md) | Historical full-day validation log |
| [`silver-2026-10-29-baseline-failed.json`](silver-2026-10-29-baseline-failed.json) | Failed first full-day attempt |
| [`silver-et-decode-2026-10-29.json`](silver-et-decode-2026-10-29.json) | Unscoped three-day ET decoding measurements |
| [`silver-et-decode-scoped-2026-10-29.json`](silver-et-decode-scoped-2026-10-29.json) | ET decoding after early filtering of other operating days |
| [`silver-et-scope-equivalence-2026-11-05.json`](silver-et-scope-equivalence-2026-11-05.json) | Early-filter equivalence check |
| [`silver-decode-cpu-profile-2026-11-04.json`](silver-decode-cpu-profile-2026-11-04.json) | Small CPU profile of decoder steps |
