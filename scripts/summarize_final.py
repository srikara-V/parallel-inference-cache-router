#!/usr/bin/env python3
"""Print final-experiment tables: mean and min-max across seeds."""

import csv
import sys
from collections import defaultdict
from pathlib import Path

TIME_SCALE = 0.1
POLICIES = [
    "full",
    "full-no-replication",
    "full-no-packing",
    "prefix-only",
    "least-loaded",
    "round-robin",
]


def load_rows(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def fnum(row, key):
    return float(row.get(key) or 0)


def stats(values):
    if not values:
        return None
    return sum(values) / len(values), min(values), max(values)


def fmt_num(triple, digits=0):
    if triple is None:
        return "—"
    mean, lo, hi = triple
    if digits == 0:
        return f"{mean:,.0f} [{lo:,.0f}–{hi:,.0f}]"
    return f"{mean:.{digits}f} [{lo:.{digits}f}–{hi:.{digits}f}]"


def fmt_sec(triple):
    if triple is None:
        return "—"
    mean, lo, hi = triple
    return f"{mean:.2f} [{lo:.2f}–{hi:.2f}]"


def group(rows, pred):
    buckets = defaultdict(list)
    for row in rows:
        if pred(row):
            buckets[(row["setting"], row["policy"])].append(row)
    return buckets


def table(title, buckets, settings, policies):
    lines = [f"## {title}", ""]
    lines.append(
        "| setting | policy | n | dup/req | token hit | "
        "p99 wall s | p99 sim s | makespan wall s | makespan sim s | replicas/tree |"
    )
    lines.append("|---|---|---|---|---|---|---|---|---|---|")
    for setting in settings:
        for policy in policies:
            items = buckets.get((setting, policy), [])
            if not items:
                continue
            dup = stats([fnum(r, "duplicate_prefill") / max(fnum(r, "requests"), 1) for r in items])
            hit = stats([fnum(r, "token_hit_rate") for r in items])
            p99 = stats([fnum(r, "p99_ns") / 1e9 for r in items])
            span = stats([fnum(r, "mean_makespan_ns") / 1e9 for r in items])
            rpt = stats([fnum(r, "replicas") / max(fnum(r, "trees"), 1) for r in items])
            p99_sim = None if p99 is None else tuple(v / TIME_SCALE for v in p99)
            span_sim = None if span is None else tuple(v / TIME_SCALE for v in span)
            lines.append(
                f"| {setting} | {policy} | {len(items)} | {fmt_num(dup)} | {fmt_num(hit, 3)} | "
                f"{fmt_sec(p99)} | {fmt_sec(p99_sim)} | {fmt_sec(span)} | {fmt_sec(span_sim)} | "
                f"{fmt_num(rpt, 2)} |"
            )
    lines.append("")
    return "\n".join(lines)


def main():
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "results/sweep/final_runs.csv")
    rows = load_rows(path)
    out = [
        f"# Final experiment summary from `{path}`",
        "",
        "Mean [min–max] across seeds. Wall-clock seconds are at `time_scale=0.1`. "
        "Simulated seconds are wall-clock / 0.1.",
        "",
    ]

    ablation_settings = [f"fanout={fan},per_seq=4ms" for fan in (2, 8, 16)]
    ablation_policies = ["full", "full-no-replication", "full-no-packing"]
    out.append(table(
        "1. Ablation policies",
        group(rows, lambda r: r["setting"] in ablation_settings and r["policy"] in ablation_policies),
        ablation_settings,
        ablation_policies,
    ))

    fan4 = ["fanout=4,per_seq=4ms"]
    base = ["full", "prefix-only", "least-loaded", "round-robin"]
    out.append(table(
        "2. Fan-out 4",
        group(rows, lambda r: r["setting"] in fan4 and r["policy"] in base),
        fan4,
        base,
    ))

    decode_settings = [
        f"fanout={fan},per_seq={per}"
        for fan in (8, 16)
        for per in ("1ms", "4ms", "8ms")
    ]
    out.append(table(
        "3. Decode-cost robustness",
        group(rows, lambda r: r["setting"] in decode_settings and r["policy"] in base),
        decode_settings,
        base,
    ))

    arrival_settings = [f"arrival={name},per_seq=4ms" for name in ("low", "medium", "high")]
    arrival_rows = [r for r in rows if r["setting"] in arrival_settings]
    if arrival_rows:
        out.append(table(
            "4. Arrival rate",
            group(arrival_rows, lambda r: r["policy"] in base),
            arrival_settings,
            base,
        ))
    else:
        out.append("## 4. Arrival rate")
        out.append("")
        out.append("Not run.")
        out.append("")

    text = "\n".join(out)
    print(text)
    summary = path.with_name("final_summary.md")
    summary.write_text(text)
    print(f"wrote {summary}", file=sys.stderr)


if __name__ == "__main__":
    main()
