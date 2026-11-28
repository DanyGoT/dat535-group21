# System overview

A guided tour with code and evidence for the report and presentation.
Gold describes past days: a line scorecard, a stop map, observed and nearby-stop transfer chances,
delay gained or recovered between stops and late departures under road conditions, shown in a
static dashboard. Predictive departure-risk ML is intentionally out of scope (future work).

Up: [README](../../README.md) · Related: [evidence](evidence/README.md), [problem log](problems.md)

**Keep it current:** update this file in the same PR as any core component change.
Snippets omit code only where marked with `...`.

## The project in one paragraph

Collectors preserve Entur's transport feeds, timetable and stops, plus NPRA's road data.
Spark builds Bronze, Silver and Gold on one VM. Gold describes past performance.

```mermaid
flowchart LR
    E[Entur SIRI ET/SX<br/>push] --> R[receiver.py]
    V[Entur vehicles<br/>websocket] --> W[vehicles.py]
    N[NPRA DATEX<br/>poll] --> D[datex.py]
    T[Entur NeTEx + NSR<br/>daily zip] --> S[static.py]
    R & W & D --> L[(Landing<br/>raw, immutable)]
    S --> L
    L --> B[Bronze<br/>payload unchanged + evidence]
    B --> SE[Silver Entur<br/>journeys, stop calls, predictions]
    B --> SD[Silver DATEX<br/>situations, weather, travel times]
    L -. plan and stops .-> SE
    SE --> G[Gold<br/>scorecard, stops, transfers, line-stop, segments, conditions]
    SD --> G
    G --> DB[Static dashboard]
```

### Words you need

| Word | Meaning |
| ---- | ------- |
| SIRI ET | Aimed, expected and actual times per journey, our main feed |
| SIRI SX | Disruption messages for passengers |
| NeTEx, NSR | Timetable and stop register |
| DATEX | NPRA's format for road events, weather and travel times |
| Quay | One platform or stop position within a stop place |
| Operating day | The day a journey belongs to, which can precede its UTC observation day |
| Stop call | One journey at one stop position on one operating day |
| Grain | What one row represents |

A 00:30 night bus can belong to the previous operating day.

### The numbers

These are scale estimates. Some original collection measurements are undated.
The reduction is consistent with the archived complete-day
[2026-10-29 run](evidence/silver-2026-10-29.json), not a daily guarantee.

| Measure | Value |
| ------- | ----- |
| Machine | One VM, 4 vCPU, 7.9 GB RAM, 984 GB data disk, Spark 3.5.0 in local mode |
| Collected per weekday | 8.9 GB SIRI ET, 1.3 GB vehicles, 0.8 GB DATEX, 0.3 GB timetable and stops |
| Scale of ET | 4.8 M messages a day, 160 GB of XML text, about 280 M call versions |
| Plan | 76,000 journeys and 1.86 M stop calls a day, 101,000 quays |
| Reduction | 280 M call versions become 1.87 M stop calls |

Collection sizes are compressed landing data, with gzip for messages and ZIP for static archives.
[Storage](../system/storage.md#what-a-day-costs) owns capacity figures and their measurement dates.

## 1. Collection: nobody keeps the raw history

Collectors keep payloads unchanged in hourly gzip files or daily static zips.

| Service | Source and transport | Volume |
| ------- | -------------------- | ------ |
| [`receiver.py`](../../collector/receiver.py) | SIRI ET/SX pushes through a reverse SSH tunnel | 4.8 M messages/day |
| [`vehicles.py`](../../collector/vehicles.py) | GraphQL websocket | 620,000 messages/day |
| [`datex.py`](../../collector/datex.py) | Five NPRA feeds, polled every 2.5 min to 6 h | Situations alone download 8.2 GB/day |
| [`static.py`](../../collector/static.py) | NeTEx and NSR, one zip each per day | 330 MB/day |

Hourly files give a bounded unit to close, compress, count and rerun.
Readers skip open `*.part` files. The streaming collectors share
[`hourly.py`](../../collector/hourly.py), which never reopens a closed hour.

```python
# collector/hourly.py
def finalize(part):
    """hour=HH.jsonl.part -> hour=HH.jsonl.gz. Never overwrites a closed file."""
    base = part.with_name(part.name[: -len(".part")])
    final = base.with_name(base.name + ".gz")
    ...
    # Write .gz.tmp, then rename: a reader never sees half a .gz.
    tmp = final.with_name(final.name + ".tmp")
    with open(part, "rb") as src, open(tmp, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
            shutil.copyfileobj(src, gz, 1 << 20)
        raw.flush()
        os.fsync(raw.fileno())
    os.rename(tmp, final)
    ...
```

Atomic rename exposes the complete compressed file. Each line wraps the untouched payload.

```json
{"received_at": "2026-11-05T08:00:00.153Z", "endpoint": "vehicles", "payload": "<raw XML or JSON>"}
```

Entur retains at most 48 h of past timetable days. Its documented historical ET source is
processed BigQuery data, without a raw SIRI archive. Landing can rebuild downstream tables,
but the sources cannot reconstruct a missed day of raw message history.

More: [landing contract](../system/architecture.md#landing-zone),
[Entur sources](../entur/sources.md#why-archive-timetables-and-stops),
[DATEX sources](../datex/sources.md#feeds), [collector code](../../collector/).

## 2. Bronze: load first, interpret later

[`bronze.py`](../../pipeline/bronze.py) keeps one landing line per Parquet row.
Unreadable lines remain labelled evidence.

```python
# pipeline/bronze.py, read_landing
# The line format is ours (collector/), so nothing is inferred.
columns = [StructField(name, kind) for name, kind in fields]
schema = StructType(columns + [StructField("_bronze_raw_line", StringType())])
return (
    spark.read.schema(schema)
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_bronze_raw_line")
    .option("encoding", "UTF-8")
    .option("maxStringLen", MAX_STRING_LEN)
    .json([str(f) for f in files])
)

# pipeline/bronze.py, ingest_feed
missing_field = col("received_at").isNull() | col("endpoint").isNull() | col("payload").isNull()
status = (
    when(col("_bronze_raw_line").isNotNull(), "corrupt")
    .when(missing_field, "incomplete")
    .when(col("endpoint") != feed, "wrong_endpoint")
    .otherwise("ok")
)
```

Rows add source file, hour, payload SHA-256 and size, status and run ID.
Run records count files, rows, errors and hour coverage.

| Decision | Evidence |
| -------- | -------- |
| zstd over Snappy | 2026-10-22 08 UTC input wrote 1,621 MB Snappy or 558 MB zstd in 126 s or 129 s |
| Reader batch 256 | 2026-10-24 test killed a 3 GB driver at 4096. Batch 256 read the hour in 23 s |
| Lift `maxStringLen` | ET reaches 22.8M characters and DATEX 28.6M. Jackson's 20M default marked them corrupt |
| Write the day directly | `partitionBy` on a constant sorted the whole day and filled the root disk on 2026-10-24 |
| Page size checked after every row | DATEX filled the heap with 26.6M-character snapshots on 2026-10-29, and batched ET from 2026-11-26 did too until Parquet's size estimate was also off |

A check on 2026-11-06 matched Bronze rows to landing lines on every checked feed.
The only collection dip it found was 2026-10-21, 15–17 UTC.
Prod run 78 restored 2026-10-23 Bronze, with 4,808,892 ET, 4,605 SX and 643,233 vehicle rows.

On 2026-11-20, all 36 prod Bronze days from 2026-10-15 to 2026-11-19 were rebuilt with zstd and
current Bronze code, also backfilling vehicle Bronze from 2026-10-17 onward
([problem log](problems.md#2026-11-20--the-data-volume-reached-96--with-two-days-left)).

[`bronze_datex.py`](../../pipeline/bronze_datex.py) also counts poll outcomes, distinct snapshots
and the longest successful-poll gap.

More: [Bronze methodology](../pipeline/methodology.md#bronze-load-first-interpret-later),
[storage](../system/storage.md#what-a-day-costs),
[Bronze code](../../pipeline/bronze.py), [DATEX Bronze](../../pipeline/bronze_datex.py).

## 3. Silver for Entur: where trust is built

Silver keeps unreported planned calls, final reported states and past knowledge.
Keys below are within date partitions. Calls, journeys and references use operating dates.
Vehicles and SX use UTC observation dates.

| Table | One row is | Key |
| ----- | ---------- | --- |
| `stop_call` | Final reported call or unreported planned call | `journey_id, call_order` |
| `journey` | Final journey state, including plan-only journeys | `journey_id` |
| `call_prediction` | Call state at a fixed arrival/departure cutoff | Call key, `event, reference, lead_minutes` |
| `vehicle_position` | One position report | `codespace, vehicle_id, last_updated_at` |
| `sx_situation` | One disruption revision | `participant_id, situation_id, version_key` |
| `quay`, `stop_place`, `line`, `operator` | One reference entity | `id` |
| `dated_journey` | Dated alias mapped to a journey | `dated_journey_id` |
| `quarantine` | Unreadable message or unusable identity | No asserted unique key |

Prediction cutoffs are 1, 5, 10, 20 and 30 minutes before planned or final actual time.

### Decode each day once, keep only what changed

An operating day reads three UTC days. [`silver.py`](../../pipeline/silver.py) caches their decoded
rows in `silver/_decoded/` until Bronze or the decoder changes.
In one measured hour, 98 % of `RecordedCall`s, 54 % of call versions and 96 % of journey versions
repeated. [`parse_et`](../../pipeline/silver_parse.py) skips repeated states.

```python
# pipeline/silver_parse.py, parse_et
for call_index, call in enumerate(calls):
    raw_order = call.findtext("Order")
    state = hash((call.tag, tuple((child.tag, child.text) for child in call)))
    actuals = 0
    if call.find("ActualArrivalTime") is not None:
        actuals += 1
    if call.find("ActualDepartureTime") is not None:
        actuals += 2
    if not says_something_new(last, (op, jid, raw_order), state, recorded, actuals):
        continue
    ...
```

The decoder remembers dropped copies and resets across input gaps.
The [2026-10-29 comparison](problems.md#2026-11-06--dropping-repeated-et-states-changed-650-predictions)
found a task-boundary limit. Of 33.0 M predictions, 2 moved by 3 s and 100 received a later
`available_at`. Rows leave Python through Arrow's `mapInArrow`.

### Every version gets an operating day

[`normalize_journeys`](../../pipeline/silver.py) records the chosen date source.

```python
# pipeline/silver.py, normalize_journeys
date_source = (
    F.when(date.isNotNull(), "framed")
    .when(mapped_date.isNotNull(), "alias")
    .otherwise(F.col("derived_date_source"))
)
joined = (
    issues(joined, ("operating_date_derived", derived))
    .withColumn("date_source", date_source)
    .withColumn(
        "operating_date",
        F.coalesce("operating_date", "_mapped_date", "derived_operating_date"),
    )
    .drop("derived_operating_date", "derived_date_source")
)
```

Precedence is explicit `framed` day, plan `alias`, date inside the ID, then the Oslo date of the
first aimed time. The last two are flagged because they are derived.
Before this, the earlier processing quarantined about 4.4 M rows as unknown identities.
83 % were trains of another day, and extra journeys never reached the tables.
The archived [2026-10-29 record](evidence/silver-2026-10-29.json) counts 4,441,088 unresolved
versions across its three-day input window, rather than per UTC input day.

### The final state of a call

[`latest`](../../pipeline/silver.py) prefers a row with an actual arrival or departure,
then producer time, receipt time and deterministic tie-breakers. It is one `max_by` aggregate
rather than a ranking window, for clarity rather than speed. We expected it to be faster,
because it keeps one version per call before the shuffle. On a full day (140 M call versions,
2.58 M calls) a `row_number` window does the same in Spark 3.5. Its plan also keeps one row
per call before the shuffle, so both move 11.6 M rows, keep the same versions and run equally
fast ([benchmark](evidence/latest-benchmark-2026-11-24.json)).

```python
# pipeline/silver.py
def latest(df, key, actual_first=False):
    """One row per key: the newest by producer time, then arrival time, then tie-breakers."""
    F = functions()
    order = []
    if actual_first:
        arrived = F.col("actual_arrival_at").isNotNull()
        departed = F.col("actual_departure_at").isNotNull()
        order.append(arrived | departed)
    if "recorded_at" in df.columns:
        order.append(F.col("recorded_at"))
    order += [F.col("received_at"), F.col("payload_sha256"), F.col("entity_index")]

    # max_by compares the struct field by field; null is smallest, so a missing time loses.
    values = [c for c in df.columns if c not in key]
    newest = F.max_by(F.struct(*values), F.struct(*order))
    return (
        df.groupBy(*key)
        .agg(newest.alias("_latest"))
        .select(*key, "_latest.*")
        .select(*df.columns)
    )
```

### The denominator: planned but never reported

[`merge_plan`](../../pipeline/silver.py) preserves the union of planned and reported keys.
An unreported call is unknown.

```python
# pipeline/silver.py, merge_plan
merged = rt.withColumn("has_realtime", F.lit(True)).join(planned, key, "full")
...
status = (
    F.when(~F.col("has_realtime"), "no_realtime")
    .when(~F.col("has_plan"), "realtime_only")
    .otherwise("matched")
)
```

The [2026-10-29 run](evidence/silver-2026-10-29.json) had 1,802,968 matched calls,
52,423 planned but unreported and 14,308 reported but unplanned.

Without NeTEx the unreported ones are invisible. A separate
[2026-10-23 sample](../pipeline/silver.md#planned-journeys-unseen-in-et-2026-10-23)
found up to 8 % of planned journeys absent from ET.
That measures a reporting gap, not an 8 % punctuality bias.

### What was known, when

[`asof_intervals`](../../pipeline/silver.py) admits a version only after both timestamps.
Late replays cannot undo newer knowledge.

```python
# pipeline/silver.py, asof_intervals
# Known only once both the producer stamped it and we received it.
df = (
    df.filter(F.col("recorded_at").isNotNull() & F.col("received_at").isNotNull())
    .withColumn("available_at", F.greatest("recorded_at", "received_at"))
)
...
# Drop a late replay of older data: it must beat everything seen before it.
knowledge = Window.partitionBy(*key).orderBy("available_at")
seen = knowledge.rowsBetween(Window.unboundedPreceding, Window.currentRow)
df = (
    df.withColumn("_best_seen", F.max("_priority").over(seen))
    .filter(F.col("_priority") == F.col("_best_seen"))
    .drop("_priority", "_best_seen")
)
return df.withColumn("next_available_at", F.lead("available_at").over(knowledge))
```

Joining `available_at <= cutoff < next_available_at` avoids expanding every version against every cutoff.
The `actual` reference is retrospective. Planned departure-risk features must use planned cutoffs.

### Flag, don't delete and publish last

[`issues`](../../pipeline/silver.py) records field failures without removing the row.

```python
# pipeline/silver.py
def issues(df, *rules):
    """Append the name of every (name, condition) rule that holds to dq_issue. Rows are kept."""
    F = functions()
    hits = F.array(*[F.when(condition, F.lit(name)) for name, condition in rules])
    new = F.filter(hits.cast("array<string>"), lambda x: x.isNotNull())
    old = F.coalesce(F.col("dq_issue"), empty_issues())
    return df.withColumn("dq_issue", F.sort_array(F.array_distinct(F.concat(old, new))))
```

Tables are staged, declared keys checked and issues counted before publication.
Quarantine has no uniqueness check. Source-contract failures block strict publication.
A successful strict run publishes `latest.json` with `status=complete, ready=true` last.
Ordinary failures preserve prior partitions. A killed process may need manual recovery.

One ferry journey had all 8 calls stamped 9 h early, caught by `implausible_departure_delay`.
`actual_departure_equals_aimed` records equality, which does not prove punctuality or copying.

More: [Silver contracts](../pipeline/silver.md#reading-safely),
[identifiers](../entur/identifiers.md#keys),
[20-day Silver quality report](evidence/silver-quality-2026-11.md),
[evidence](evidence/README.md), [Silver code](../../pipeline/silver.py).

## 4. Silver for DATEX: the road, joined by place and time

Typed road tables and quay links support future Gold products.
All use UTC observation dates. Keys below are within each partition.

| Table | One row is | Key |
| ----- | ---------- | --- |
| `road_situation` | One situation-record version | `record_id, version, version_at` |
| `road_situation_interval` | One applicable span | Situation key + `start_at` |
| `road_weather` | One station measurement | `site_id, measurement_at` |
| `road_travel_time` | One section and 5-minute period | `section_id, period_start_at` |
| `weather_site`, `road_section` | One reference plus daily behaviour | `id` |
| `quay_road_situation`, `quay_road_section` | Road item within 500 m of sampled geometry | Quay ID + road item key |
| `quay_weather_site` | Quay's nearest usable station | `quay_id` |
| `datex_quarantine` | Unreadable poll, failed delivery or unusable identity | No asserted unique key |

The [full contracts](../pipeline/silver.md#roads) distinguish sampled road geometry from
distance to a complete road line. They also describe the current DATEX
[schema-stamp mismatch](../pipeline/silver.md#schema-compatibility).

### What the data taught us

All feeds had polls across all 24 hours on 2026-11-05.
[Source findings](../datex/content.md#when-things-appear-what-the-gaps-mean) explain the gaps.

| Finding | Measurement |
| ------- | ----------- |
| New road-event versions cluster in working hours | 8–11/hour at night, 49–76/hour at 08–16 local |
| Recurring windows matter | 42 % of records apply only in recurring windows |
| Travel times have gaps | 26–43 % measured at night, 60–65 % by day |
| Weather includes stale or suspect values | Oldest unchanged station reading was 1.6 years old |

Of 202 travel-time sections, 55 never reported that day. Nineteen weather stations never
updated. Suspect readings included -39.9 °C and constant 80.3 mm/h rain.
These are source-data limitations, not evidence that the collector missed those polls.

### Applying a road event only when it applies

[`active_intervals`](../../pipeline/silver_datex_parse.py) expands recurring windows.
Treating `overallStartTime..overallEndTime` as continuous would put night works in rush hour.
Applicable days without a time mean the whole local day.

```python
# pipeline/silver_datex_parse.py, active_intervals
# Yesterday's window can reach into today; it belongs to the weekday it starts on.
for offset in (-1, 0, 1):
    local_day = day + timedelta(days=offset)
    if period["days"] and WEEKDAYS[local_day.weekday()] not in period["days"]:
        continue
    # Days without a time of day mean the whole local day (midnight to midnight).
    clock_from = wall_clock(period["time_from"] or "00:00:00")
    clock_to = wall_clock(period["time_to"] or "00:00:00")
    begin = datetime.combine(local_day, clock_from, OSLO)
    finish = datetime.combine(local_day, clock_to, OSLO)
    if finish <= begin:  # crosses midnight
        finish = datetime.combine(local_day + timedelta(days=1), clock_to, OSLO)
    begin_utc = begin.astimezone(timezone.utc)
    finish_utc = finish.astimezone(timezone.utc)
    spans.append((max(low, begin_utc), min(high, finish_utc)))
```

### Joining by place without comparing everything

[`near`](../../pipeline/silver_datex.py) compares neighbouring grid cells before measuring distance.
A full comparison of 100,000 quays with 100,000 road points would need 10 billion distances.

```python
# pipeline/silver_datex.py, near
around = F.array(F.lit(-1), F.lit(0), F.lit(1))
# Each quay in its own cell and its 8 neighbours.
q = (
    quays.withColumn("_d_lat", F.explode(around))
    .withColumn("_d_lon", F.explode(around))
    .withColumn("_cell_lat", F.floor(F.col("quay_latitude") / 0.01) + F.col("_d_lat"))
    .withColumn("_cell_lon", F.floor(F.col("quay_longitude") / 0.02) + F.col("_d_lon"))
    .drop("_d_lat", "_d_lon")
)
p = (
    points.withColumn("_cell_lat", F.floor(F.col("latitude") / 0.01))
    .withColumn("_cell_lon", F.floor(F.col("longitude") / 0.02))
)
distance = haversine_m(
    F.col("quay_latitude"), F.col("quay_longitude"), F.col("latitude"), F.col("longitude")
)
return (
    q.join(p, ["_cell_lat", "_cell_lon"])
    .withColumn("distance_m", distance)
    .filter(F.col("distance_m") <= radius_m)
    .groupBy("quay_id", *key)
    .agg(F.round(F.min("distance_m"), 1).alias("distance_m"))
)
```

[`utm33_to_wgs84`](../../pipeline/silver_datex_parse.py) projects UTM 33 metres to latitude/longitude.
[Tests](../../pipeline/tests/test_silver_datex.py) match four `pyproj` reference coordinates
at six decimal places. They do not establish centimetre accuracy.

Recorded full-day cost is 116 s, from 500 MB Bronze to about 7 MB of tables.
The measurement date is unrecorded.

More: [DATEX content](../datex/content.md#in-silver),
[Silver contracts](../pipeline/silver.md#roads),
[DATEX Silver code](../../pipeline/silver_datex.py).

## 5. Gold: answering a question

[`gold.py`](../../pipeline/gold.py) reads one day of ready Entur Silver and the same UTC day of
DATEX Silver and publishes seven tables. Every count is additive, so the
[dashboard](../../dashboard/README.md) sums days instead of averaging rates.

| Table | One row is | Question |
| ----- | ---------- | -------- |
| `line_scorecard` | Line × day | Which lines run on time or cancel? |
| `stop_reliability` | Hub × local hour | Where and when do departures leave late? |
| `transfer_reliability` | Hub × arriving line × departing line × hour | Will my connection hold? |
| `line_stop_delays` | Hub × line × arrival or departure × trip end × hour | How late does this line arrive or leave here? |
| `segment_delay` | Line × hub × next hub × hour | Where is delay gained, and where recovered? |
| `departure_conditions` | Mode × hour × weather, surface, situation and traffic level | Do late departures go with road conditions? |
| `countdown_accuracy` | Line × reference × lead time | How far was the departure time shown from the actual one? |

The departure tables share one definition of a timed departure, and late means 3 minutes or more:

```python
# pipeline/gold.py, scored_departure
# A terminal call can have an actual departure even where boarding is forbidden.
boarding = F.coalesce(F.col("for_boarding"), F.lit(True))
return (
    F.col("has_realtime")
    & ~cancelled_call()
    & boarding
    & F.col("actual_departure_at").isNotNull()
    & F.col("aimed_departure_at").isNotNull()
    & delay.isNotNull()
    & ~F.isnan(delay)
    & ~F.array_contains("dq_issue", "departure_before_arrival")
    & ~F.array_contains("dq_issue", "implausible_departure_delay")
)
```

Transfers are observed rather than modelled. Each arrival at a hub is paired with the first
departure of every other line aimed 0–15 minutes later. A range join would compare every arrival
with every departure at the hub, so it becomes an equi-join on 15-minute buckets. On 2026-11-23
that compares 19.9 million candidate pairs instead of the 663 million a join on hub alone would
([record](evidence/transfer-pairs-2026-11-23.json)):

```python
# pipeline/gold.py, build_transfers
# Equi-join on 15-minute buckets: a departure up to 15 min after an arrival in bucket k
# lies in bucket k or k+1.
bucket = F.floor(F.col("a_at") / MAX_SLACK_S)
arrivals = arrivals.withColumn("_bucket", F.explode(F.array(bucket, bucket + 1)))
departures = departures.withColumn("_bucket", F.floor(F.col("b_at") / MAX_SLACK_S))
within_slack = (F.col("b_at") - F.col("a_at")).between(0, MAX_SLACK_S)
other_line = F.col("from_line_id") != F.col("to_line_id")
pairs = (
    arrivals.join(departures, ["operating_date", "hub_id", "_bucket"])
    .filter(within_slack & other_line)
)

# Keep only the first departure per arrival and (line, destination).
arrival = ["a_journey", "a_order", "to_line_id", "to_destination_id"]
rest = [c for c in pairs.columns if c not in arrival]
first = F.min_by(F.struct(*rest), F.struct("b_at", "b_journey"))
pairs = pairs.groupBy(*arrival).agg(first.alias("_first")).select(*arrival, "_first.*")
```

Gold stores a histogram of the gap change, departure delay minus arrival delay in minutes. A
connection with *b* spare minutes held when the change was at least −b, so one histogram answers
every b. Road conditions come from DATEX Silver's quay links: the nearest station within 10 km,
situations active within 500 m and the travel-time period on sections within 500 m.

Countdown accuracy reuses Silver's as-of table: `call_prediction` holds what was known 1–30
minutes before each call's planned and actual time, so Gold only compares it with the actual
departure of the same timed departures:

```python
# pipeline/gold.py, build_countdown
# Positive: the vehicle left before the time shown, so a traveller trusting it could miss it.
error = F.col("predicted_at").cast("double") - F.col("actual_departure_at").cast("double")
floored = F.floor(error / 60)
minute = F.least(F.greatest(floored, F.lit(ERROR_LOW)), F.lit(ERROR_HIGH))
histogram = F.array(*[
    F.sum(F.when(F.col("_minute") == m, 1).otherwise(0))
    for m in range(ERROR_LOW, ERROR_HIGH + 1)
])
return (
    shown.join(departures, call)
    .withColumn("_minute", minute)
    .groupBy(*KEYS["countdown_accuracy"])
    .agg(F.count("*").alias("predictions"), histogram.alias("error_counts"))
)
```

The scorecard is Spark SQL: counts per line read best as a query. The departure rules stay
DataFrame columns, so the query counts the same departures as the other three tables:

```python
# pipeline/gold.py, build_scorecard
calls = (
    calls.withColumn("scored", scored_departure())
    .withColumn("cancelled", cancelled_call())
)
return calls.sparkSession.sql(
    SCORECARD_SQL,
    calls=calls,
    journeys=journeys,
    lines=lines,
    operators=operators,
    unknown=UNKNOWN_LINE,
    late=LATE_S,
)
```

```sql
-- pipeline/gold.py, SCORECARD_SQL (call grain)
count_if(scored) AS scored_departures,
count_if(scored AND departure_delay_s >= {late}) AS late_departures,
percentile_approx(IF(scored, departure_delay_s, NULL), array(0.5D, 0.9D), 10000)
    AS delay_percentiles
```

Before publishing, one more query (`TOTALS_SQL`) sums the seven tables: scorecard totals must equal
Silver's rows, the map and conditions tables must split exactly the scorecard's timed and
late departures, the line delays must hold the same timed departures and cancellations, and no
countdown lead time may hold more predictions than there are timed departures.

Over all 32 days, 2026-10-26 to 11-26 ([run record](evidence/gold-2026-10-26-to-11-26.md)),
each day took 61–123 s. Nationally, a connection held 51 % of the time with no spare minute and
83 % with three. Matched on mode and hour, departures near congested road sections were late
8.8 points more often than near free-flowing ones. Heavy precipitation added 4.3 and incidents
3.4. Proximity is not causation. A minute before a vehicle left, the time shown was within a
minute of its actual departure 89 % of the time, ten minutes before 50 %.

![Transfer explorer at Lysaker stasjon](evidence/gold-dashboard-2026-11-transfers.png)

The NPRA travel-time periods start 10 ms after each 5-minute boundary, which at first matched no
departure. See the [problem log](problems.md#2026-11-11--npra-travel-time-periods-start-10-ms-after-the-boundary).

Departure-risk ML prediction is intentionally out of scope (future work). A separate ablation
experiment on `2026-11-04` (branch `experiments/silver-ablation`) showed that Entur history and
live estimates carry almost all predictive signal, with DATEX and SX changing AUC by at most
0.0005.

More: [Gold contract](../pipeline/gold-example.md), [Gold scope & future work](../pipeline/gold.md),
[evidence](evidence/README.md), [Gold code](../../pipeline/gold.py), [dashboard](../../dashboard/README.md).

## 6. Running it

Both workflows use the VM's self-hosted runner.

| Trigger | Behaviour |
| ------- | --------- |
| Push to any branch except `main`, or manual dev dispatch | Tests, yesterday's 08 UTC Bronze sample, partial Silver and partial Gold |
| Push to `main` | Approved deployment, tests and collector installation |
| Prod schedule or manual dispatch | Bronze, both Silver jobs and Gold, without deployment tests or approval |
| Daily cron `0 3 * * *` | Yesterday's Bronze and DATEX Silver; Entur Silver and Gold for two days ago |

GitHub starts the scheduled run hours late: at 09:20–10:50 UTC around 2026-11-11 and at
10:40–13:20 UTC from 2026-11-19 to 26.
Both workflows upload run-record artifacts and render a concise per-layer Markdown table to the
Actions step summary via [`pipeline/summary.py`](../../pipeline/summary.py). If DATEX Silver is
missing for an operating day, Gold still publishes the six Entur tables and records
`departure_conditions` as skipped in `latest.json`. The dashboard builds on demand from ready
prod Gold days (`dashboard/build.py --all-ready`).
Dev writes `/data/dat535/dev` and prod writes `/data/dat535/prod`.
Spark steps and pipeline tests share `flock /data/dat535/.spark.lock`.

A rerun builds only the layers it names. `-f bronze_date=YYYY-MM-DD` reruns Bronze, and
`-f silver_gold_date=YYYY-MM-DD` reruns both Silver jobs and Gold on the Bronze already there:

```yaml
# .github/workflows/dat535-prod.yml, job env
RUN_BRONZE: ${{ github.event_name == 'schedule' || inputs.bronze_date != '' || inputs.silver_gold_date == '' }}
RUN_SILVER_GOLD: ${{ github.event_name == 'schedule' || inputs.silver_gold_date != '' || inputs.bronze_date == '' }}
```

Rewriting Bronze gives it a new run ID, and every Silver day built from it then points at a
superseded run. Ensure Entur's three required Bronze days exist before rerunning Silver.

The monitor checks collection and disk every 2 minutes, with pushes on overall health changes.
It does not cover batch failures. Reruns and disk cleanup remain manual.
Local pipeline tests need Java 8/17 plus [`requirements-dev.txt`](../../requirements-dev.txt)
(which includes `pyspark==3.5.0`, `pyarrow` and `pandas`).

More: [dev workflow](../../.github/workflows/dat535-dev.yml),
[prod workflow](../../.github/workflows/dat535-prod.yml),
[runbook](../../collector/README.md#everyday-commands),
[storage](../system/storage.md#memory).

## 7. Decisions worth defending

| Decision | Why | Cost |
| -------- | --- | ---- |
| Collect raw ourselves | BigQuery contains processed ET rather than raw message history | Always-on VM |
| Preserve landing and Bronze payloads | Downstream bugs can be fixed by rerunning | Disk capacity |
| Stop-call grain | Reusable journey-position facts | Separate prediction history |
| Flag field failures | Quality remains measurable | Consumers must interpret flags |
| Python XML parsing in Spark tasks | Standard-library parser shared across decoders | 32 min per UTC day, half of a Silver run ([profile](evidence/silver-profile-2026-10-27.md)) |
| One Spark job at a time | Fit 7.9 GB RAM | Long runs block other jobs |
| As-of predictions | Countdown accuracy uses only what was known at each lead time | A second table per call, reference and lead time |

Each Spark API is used where it fits. Spark SQL computes declarative aggregates: Gold's
scorecard and reconciliation totals. The DataFrame API composes rules from shared column
expressions: Silver's joins, deduplication with `max_by`/`min_by` aggregates, Gold's departure definition, transfers and road
conditions. `mapInArrow` runs the Python XML decoders over Bronze rows in Arrow batches
(`silver.py` `decode_day`, `silver_datex.py` `decode`). The RDD API
(`parallelize(...).mapPartitions` in `silver.py` `run`) parses NeTEx and NSR zip members, because
the input is a list of member names, not rows.

An earlier undated estimate put landing plus Bronze at 19.5 GB/weekday before cleanup.
The [storage baseline](../system/storage.md#what-a-day-costs) gives about 20.5 GB/day before
substantial Silver. Neither is a measurement of today's full pipeline growth.

The [four-hour Silver incident](problems.md#2026-11-05--a-long-silver-run-cost-us-a-day-of-bronze-and-nothing-said-so)
shows the operational cost of sharing one lock.

More: [methodology](../pipeline/methodology.md), [storage](../system/storage.md),
[problem log](problems.md), [shared Spark setup](../../pipeline/bronze.py).
