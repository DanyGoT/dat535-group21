# Gold dashboard

A static page over published Gold days: a map of hubs coloured by late departures, a transfer
explorer ("with N spare minutes, how often did this connection hold?"), an estimated transfer
between two nearby stops by line and time of day, a map of where delay is gained or recovered
between stops, a comparison of late departures under road conditions, and how far the departure
time shown 1–30 minutes ahead was from the actual one. Definitions are in the
[Gold contract](../docs/pipeline/gold-example.md).

| File | Role |
| ---- | ---- |
| [`build.py`](build.py) | Reads Gold Parquet and run markers, checks lineage and totals, writes `dist/` |
| [`index.html`](index.html), [`app.js`](app.js), [`style.css`](style.css) | The page, copied into `dist/` |

## Build

On the VM, after `pipeline/gold.py` has published each day:

```sh
flock -n /data/dat535/.spark.lock ~/spark-env/bin/python dashboard/build.py --output-dir /data/dat535/prod \
  --all-ready
```

Use `--all-ready` to package every complete, ready schema-4 Gold day, or repeat `--date YYYY-MM-DD`
for a chosen subset.

It needs pandas and pyarrow from `~/spark-env`, no Spark. It holds the Spark lock anyway, so no
Gold rerun replaces tables mid-build and no Spark job competes for memory: three days took 170 s
and peaked at 2.1 GiB RSS, and all 32 days took 30 minutes. `dist/` (309 MB for 32 days, 54 MB
gzipped) is generated and not tracked in git.

## View

Open `dist/index.html` in a browser, or serve the folder from any static host:

```sh
uv run --no-project python -m http.server -d dashboard/dist 8799
```

The page loads Leaflet from cdnjs, the font from Google Fonts and map tiles from
openstreetmap.org. Data comes from Entur and Statens vegvesen under NLOD, aggregated by this
project.
