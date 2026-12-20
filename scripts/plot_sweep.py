#!/usr/bin/env python3
"""Plot mean sweep metrics against fan-out, one line per policy."""

import csv
import os
import sys
from collections import defaultdict

POLICIES = [
    "full",
    "full-no-replication",
    "full-no-packing",
    "prefix-only",
    "least-loaded",
    "round-robin",
]
COLORS = {
    "full": "#1f4e79",
    "full-no-replication": "#2e75b6",
    "full-no-packing": "#9dc3e6",
    "prefix-only": "#c45911",
    "least-loaded": "#548235",
    "round-robin": "#7030a0",
}
PLOTS = [
    ("duplicate_prefill", "Duplicate prefill vs max fan-out", "duplicate prefill tokens"),
    ("p99_ns", "p99 latency vs max fan-out", "p99 latency (s)"),
    ("mean_makespan_ns", "Tree makespan vs max fan-out", "mean tree makespan (ms)"),
]


def parse_setting(setting):
    fan, per_seq = None, None
    for part in setting.split(","):
        if part.startswith("fanout="):
            fan = int(part.split("=", 1)[1])
        elif part.startswith("per_seq="):
            per_seq = part.split("=", 1)[1]
    return fan, per_seq


def load_rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def means(rows, metric):
    buckets = defaultdict(list)
    per_seqs = []
    for row in rows:
        fan, per_seq = parse_setting(row["setting"])
        if fan is None:
            continue
        if per_seq not in per_seqs:
            per_seqs.append(per_seq)
        value = float(row[metric])
        if metric == "p99_ns":
            value /= 1e9
        elif metric.endswith("_ns"):
            value /= 1e6
        buckets[(per_seq, row["policy"], fan)].append(value)
    out = {}
    for key, values in buckets.items():
        out[key] = sum(values) / len(values)
    fans = sorted({fan for _, _, fan in buckets})
    return per_seqs, fans, out


def svg_plot(title, ylabel, fans, series):
    width, height = 720, 420
    left, right, top, bottom = 70, 20, 40, 50
    plot_w = width - left - right
    plot_h = height - top - bottom
    ys = [y for points in series.values() for _, y in points]
    ymin, ymax = (min(ys), max(ys)) if ys else (0, 1)
    if ymin == ymax:
        ymax = ymin + 1
    pad = 0.08 * (ymax - ymin)
    ymin = max(0, ymin - pad)
    ymax = ymax + pad
    xmin, xmax = min(fans), max(fans)
    if xmin == xmax:
        xmax = xmin + 1

    def x_of(fan):
        return left + (fan - xmin) / (xmax - xmin) * plot_w

    def y_of(val):
        return top + (1 - (val - ymin) / (ymax - ymin)) * plot_h

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="{width/2}" y="24" text-anchor="middle" font-size="16">{title}</text>',
        f'<line x1="{left}" y1="{top}" x2="{left}" y2="{top+plot_h}" stroke="#333"/>',
        f'<line x1="{left}" y1="{top+plot_h}" x2="{left+plot_w}" y2="{top+plot_h}" stroke="#333"/>',
        f'<text x="{width/2}" y="{height-12}" text-anchor="middle" font-size="12">max fan-out</text>',
        f'<text x="16" y="{height/2}" text-anchor="middle" font-size="12" transform="rotate(-90 16 {height/2})">{ylabel}</text>',
    ]
    for fan in fans:
        x = x_of(fan)
        parts.append(f'<text x="{x}" y="{top+plot_h+18}" text-anchor="middle" font-size="11">{fan}</text>')
    for i in range(5):
        val = ymin + (ymax - ymin) * i / 4
        y = y_of(val)
        parts.append(f'<line x1="{left}" y1="{y}" x2="{left+plot_w}" y2="{y}" stroke="#eee"/>')
        parts.append(f'<text x="{left-8}" y="{y+4}" text-anchor="end" font-size="11">{val:.3g}</text>')
    legend_y = top + 8
    for policy in POLICIES:
        points = series.get(policy, [])
        if not points:
            continue
        color = COLORS[policy]
        path = " ".join(
            f"{'M' if i == 0 else 'L'}{x_of(fan):.1f},{y_of(val):.1f}"
            for i, (fan, val) in enumerate(points)
        )
        parts.append(f'<path d="{path}" fill="none" stroke="{color}" stroke-width="2"/>')
        for fan, val in points:
            parts.append(f'<circle cx="{x_of(fan):.1f}" cy="{y_of(val):.1f}" r="3.5" fill="{color}"/>')
        parts.append(f'<rect x="{left+plot_w-168}" y="{legend_y}" width="10" height="10" fill="{color}"/>')
        parts.append(f'<text x="{left+plot_w-152}" y="{legend_y+10}" font-size="11">{policy}</text>')
        legend_y += 16
    parts.append("</svg>")
    return "\n".join(parts)


def main():
    csv_path = sys.argv[1] if len(sys.argv) > 1 else "results/sweep/runs.csv"
    out_dir = sys.argv[2] if len(sys.argv) > 2 else os.path.dirname(csv_path) or "."
    only_per_seq = sys.argv[3] if len(sys.argv) > 3 else None
    os.makedirs(out_dir, exist_ok=True)
    rows = load_rows(csv_path)
    for metric, title, ylabel in PLOTS:
        per_seqs, fans, values = means(rows, metric)
        for per_seq in per_seqs:
            if only_per_seq and per_seq != only_per_seq:
                continue
            series = {}
            for policy in POLICIES:
                points = []
                for fan in fans:
                    key = (per_seq, policy, fan)
                    if key in values:
                        points.append((fan, values[key]))
                series[policy] = points
            name = f"{metric}_vs_fanout_perseq_{per_seq}.svg"
            path = os.path.join(out_dir, name)
            with open(path, "w") as f:
                f.write(svg_plot(f"{title} ({per_seq})", ylabel, fans, series))
            print(path)


if __name__ == "__main__":
    main()
