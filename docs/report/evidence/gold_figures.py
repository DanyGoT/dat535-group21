"""One-off: per-day Gold runs and the report's Gold figures, with the dashboard's arithmetic.

Run on the VM with ~/spark-env: python gold_figures.py DAY [DAY ...]
Produced gold-2026-10-26-to-11-26.md for 2026-10-26 to 11-26.
"""
import datetime
import json
import sys
from pathlib import Path

import numpy as np
import pyarrow.dataset as ds

ROOT = Path("/data/dat535/prod/gold")
days = sys.argv[1:]
markers = {d: json.loads((ROOT / "_runs" / f"operating_date={d}" / "latest.json").read_text()) for d in days}
assert all(m["schema_version"] == 4 and m["ready"] for m in markers.values())


def table(name, columns, ds_days=None):
    parts = [ds.dataset(ROOT / name / f"operating_date={d}", format="parquet") for d in (ds_days or days)]
    return ds.dataset(parts).to_table(columns=columns).to_pandas()


# One row per day, from the run markers.
for d, m in markers.items():
    t = m["totals"]
    road = "yes" if m["datex_status"] == "complete" else "skipped"
    late = 100 * t["late_departures"] / t["scored_departures"]
    print(f"| {d} {datetime.date.fromisoformat(d):%a} | `{m['run_id']}` | {t['scored_departures']:,} | {late:.1f} % | "
          f"{t['transfer_connections']:,} | {t['countdown_predictions']:,} | {road} | {m['elapsed_s']:.0f} s |")

# Late share by day type, from the markers.
groups = {}
for d, m in markers.items():
    wd = datetime.date.fromisoformat(d).weekday()
    g = groups.setdefault("weekday" if wd < 5 else ("saturday" if wd == 5 else "sunday"), [0, 0, 0])
    g[0] += m["totals"]["scored_departures"]
    g[1] += m["totals"]["late_departures"]
    g[2] += 1
for k, (n, late, c) in groups.items():
    print(f"late {k}: {100 * late / n:.1f} % over {c} days")
n = sum(m["totals"]["scored_departures"] for m in markers.values())
late = sum(m["totals"]["late_departures"] for m in markers.values())
print(f"late all: {100 * late / n:.1f} %, {n} timed departures")

# By mode.
sc = table("line_scorecard", ["mode", "scored_departures", "late_departures"])
by = sc.groupby("mode")[["scored_departures", "late_departures"]].sum()
by["share"] = (100 * by["late_departures"] / by["scored_departures"]).round(1)
print(by.sort_values("share", ascending=False).to_string())

# Transfers, national gap histogram (minutes -11..+10): app.js held(counts, spare) = counts[11 - spare:].
gaps = np.zeros(22, dtype=np.int64)
for d in days:
    t = ds.dataset(ROOT / "transfer_reliability" / f"operating_date={d}", format="parquet").to_table(
        columns=["gap_change_counts"])
    gaps += np.stack(t.column("gap_change_counts").to_numpy(zero_copy_only=False)).sum(axis=0)
known = gaps.sum()
print("held with spare 0..10:", " ".join(f"{s}:{100 * gaps[11 - s:].sum() / known:.1f}" for s in range(11)),
      f"(known {known})")

# Segments between hubs.
seg = table("segment_delay", ["timed_segments", "gained_1_min_plus", "recovered_1_min_plus"]).sum()
print(f"segments: {seg.timed_segments} timed, gained 1+ min {100 * seg.gained_1_min_plus / seg.timed_segments:.1f} %,"
      f" recovered 1+ min {100 * seg.recovered_1_min_plus / seg.timed_segments:.1f} %")

# Road conditions, matched on mode and hour as app.js matched(): reference strata need 30+ departures.
cond_days = [d for d, m in markers.items() if "departure_conditions" in m["tables"]]
cond = table("departure_conditions", ["mode", "hour", "precipitation", "road_surface", "road_situation", "traffic",
                                      "scored_departures", "late_departures"], cond_days)
print(f"conditions over {len(cond_days)} days")
for factor, ref in [("traffic", "free_flow"), ("precipitation", "dry"), ("road_surface", "above_zero"),
                    ("road_situation", "none")]:
    s = cond.groupby([factor, "mode", "hour"])[["scored_departures", "late_departures"]].sum()
    R = s.loc[ref]
    R = R[R["scored_departures"] >= 30]
    out = []
    for level in s.index.get_level_values(0).unique():
        if level in (ref, "unknown"):
            continue
        L = s.loc[level].join(R, rsuffix="_ref", how="inner")
        w = L["scored_departures"]
        diff = (w * (L["late_departures"] / w - L["late_departures_ref"] / L["scored_departures_ref"])).sum() / w.sum()
        share = s.loc[level]["scored_departures"].sum() / s["scored_departures"].sum()
        out.append(f"{level} {100 * diff:+.1f} ({100 * share:.1f} % of departures)")
    print(f"{factor} vs {ref}: " + ", ".join(out))

# Countdown, all modes: error bins floor((shown - actual) / 60), -10..+10; within a minute is bins -1 and 0.
cd = table("countdown_accuracy", ["reference", "lead_minutes", "error_counts"])
counts = np.stack(cd.pop("error_counts").to_numpy())
cd["later"], cd["within"], cd["earlier"] = counts[:, :9].sum(1), counts[:, 9:11].sum(1), counts[:, 11:].sum(1)
g = cd.groupby(["reference", "lead_minutes"])[["later", "within", "earlier"]].sum()
g["n"] = g.sum(axis=1)
for col in ("later", "within", "earlier"):
    g[col] = (100 * g[col] / g["n"]).round(1)
print(g.to_string())
print("gold elapsed_s:", min(m["elapsed_s"] for m in markers.values()), max(m["elapsed_s"] for m in markers.values()))
