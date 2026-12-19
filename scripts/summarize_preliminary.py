#!/usr/bin/env python3
"""Aggregate preliminary sweep CSV into normalized summary tables."""
import csv
import re
import sys
from collections import defaultdict
from pathlib import Path

FANOUTS = (2, 8, 16)
POLICIES = ("full", "prefix-only", "least-loaded", "round-robin")

METRICS = [
    ("token_hit_rate", ".3f", None),
    ("duplicate_prefill", ",.0f", None),
    ("replica_prefill", ",.0f", None),
    ("wasted_duplicate_prefill", ",.0f", None),
    ("dup_per_request", ",.0f", "duplicate_prefill"),
    ("dup_per_tree", ",.0f", "duplicate_prefill"),
    ("replicas", ",.0f", None),
    ("replicas_per_request", ".2f", "replicas"),
    ("replicas_per_tree", ".2f", "replicas"),
    ("joins", ",.0f", None),
    ("p99_ns", ",.0f", None),
    ("mean_makespan_ns", ",.0f", None),
]


def load_rows(path: Path):
    with path.open() as f:
        reader = csv.DictReader(f)
        return list(reader)


def fanout(setting: str) -> int:
    m = re.search(r"fanout=(\d+)", setting)
    return int(m.group(1)) if m else 0


def fnum(row, key, default=0.0):
    v = row.get(key, "") or default
    return float(v)


def normalize_row(row):
    dup = fnum(row, "duplicate_prefill")
    rep = fnum(row, "replica_prefill")
    wasted = fnum(row, "wasted_duplicate_prefill")
    if rep == 0 and wasted == 0 and dup > 0:
        wasted = dup
    reqs = int(fnum(row, "requests"))
    trees = int(fnum(row, "trees"))
    if trees == 0:
        trees = int(row.get("_trees_guess") or 0)
    if reqs == 0:
        reqs = int(row.get("_reqs_guess") or 0)
    replicas = fnum(row, "replicas")
    row = dict(row)
    if row.get("replica_prefill", "") == "":
        row["replica_prefill"] = 0
    if row.get("wasted_duplicate_prefill", "") == "":
        row["wasted_duplicate_prefill"] = wasted if wasted else dup
    row["dup_per_request"] = dup / reqs if reqs else 0
    row["dup_per_tree"] = dup / trees if trees else 0
    row["replicas_per_request"] = replicas / reqs if reqs else 0
    row["replicas_per_tree"] = replicas / trees if trees else 0
    if rep == 0 and "replica_prefill" not in row:
        row["replica_prefill"] = 0
    return row


def aggregate(rows):
    groups = defaultdict(list)
    for row in rows:
        fo = fanout(row["setting"])
        if fo not in FANOUTS:
            continue
        groups[(row["policy"], fo)].append(normalize_row(row))

    out = {}
    for key, items in groups.items():
        stats = {}
        for name, _, _ in METRICS:
            vals = [float(r.get(name) or 0) for r in items]
            stats[name] = (sum(vals) / len(vals), min(vals), max(vals))
        stats["n"] = len(items)
        out[key] = stats
    return out


def fmt_triple(stat, spec):
    mean, lo, hi = stat
    if "," in spec:
        return f"{mean:{spec}} [{lo:{spec}}–{hi:{spec}}]"
    return f"{mean:{spec}} [{lo:{spec}}–{hi:{spec}}]"


def print_table(agg, title):
    print(title)
    hdr = (
        "| fan-out | policy | n | token_hit_rate | duplicate | replica_prefill | wasted_dup | "
        "dup/req | dup/tree | replicas | rep/req | rep/tree | joins | p99_ns (mean) | makespan |"
    )
    sep = "|" + "|".join(["---"] * 15) + "|"
    print(hdr)
    print(sep)
    for fo in FANOUTS:
        for policy in POLICIES:
            stat = agg.get((policy, fo))
            if not stat:
                continue
            cells = [
                str(fo),
                policy,
                str(stat["n"]),
                fmt_triple(stat["token_hit_rate"], ".3f"),
                fmt_triple(stat["duplicate_prefill"], ",.0f"),
                fmt_triple(stat["replica_prefill"], ",.0f"),
                fmt_triple(stat["wasted_duplicate_prefill"], ",.0f"),
                fmt_triple(stat["dup_per_request"], ",.0f"),
                fmt_triple(stat["dup_per_tree"], ",.0f"),
                fmt_triple(stat["replicas"], ",.0f"),
                fmt_triple(stat["replicas_per_request"], ".2f"),
                fmt_triple(stat["replicas_per_tree"], ".2f"),
                fmt_triple(stat["joins"], ",.0f"),
                fmt_triple(stat["p99_ns"], ",.0f"),
                fmt_triple(stat["mean_makespan_ns"], ",.0f"),
            ]
            print("|" + "|".join(cells) + "|")
    print()


def main():
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "results/sweep/preliminary_runs.csv")
    rows = load_rows(path)
    for row in rows:
        fo = fanout(row["setting"])
        row["_trees_guess"] = 5 if fo == 16 else 10
    agg = aggregate(rows)
    print_table(agg, f"## Summary from `{path}` (mean [min–max] across seeds)")
    print(
        "Normalized dup/replica columns use CSV `requests` and `trees` when present; "
        "otherwise fan-out 2/8 assume 10 trees and fan-out 16 assumes 5 (legacy preliminary)."
    )


if __name__ == "__main__":
    main()