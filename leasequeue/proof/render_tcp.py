"""Regenerate the README chart from a verified report, using only the standard library."""
import argparse
import json
from pathlib import Path

from .check_tcp import check


def chart(report):
    audit = check(report, check_source=True)
    sizes = report["workload"]["batches"]
    height = 126 + 54 * len(sizes)
    items = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 900 {height}" role="img">',
        '<title>Durable admission throughput and p99 acknowledgement latency by batch size</title>',
        f'<rect width="900" height="{height}" rx="12" fill="#f4f7fa"/>',
        '<g font-family="system-ui, sans-serif" fill="#102c45" font-size="16">',
        '<text x="24" y="34" font-size="21" font-weight="700">LeaseQueue over loopback TCP</text>',
        f'<text x="876" y="34" text-anchor="end">{audit["jobs"]:,} jobs · {audit["requests"]:,} requests</text>',
        '<text x="24" y="68" font-weight="600">Batch</text>',
        '<text x="117" y="68" font-weight="600">Acknowledged jobs/s</text>',
        '<text x="519" y="68" font-weight="600">p99 per request (ms)</text>',
    ]
    for index, size in enumerate(sizes):
        y = 104 + 54 * index
        items.append(f'<text x="24" y="{y}" font-weight="600">{size}</text>')
    rows = [report["medians"][str(s)] for s in sizes]
    for x, color, values, fmt in [
        (117, "#006d77", [r["acknowledged_jobs_per_second"] for r in rows], ",.0f"),
        (519, "#b5481c", [r["ack"]["p99_ms"] for r in rows], ".2f"),
    ]:
        for index, value in enumerate(values):
            y = 104 + 54 * index
            width = 255 * value / max(values)
            items.append(f'<rect x="{x}" y="{y-18}" width="{width:.2f}" height="23" rx="3" fill="{color}"/>')
            items.append(f'<text x="{x+width+10:.2f}" y="{y}">{value:{fmt}}</text>')
    items.append(f'<text x="24" y="{height-19}" fill="#3a5266" font-size="14">Medians across trials · Preformed batches · Both bar scales start at zero · Worker completion is measured separately</text>')
    return "\n".join(items + ["</g>", "</svg>"]) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.suffix.lower() != ".svg" or args.report.resolve() == args.output.resolve():
        parser.error("choose a distinct .svg output")
    output = chart(json.loads(args.report.read_bytes()))
    args.output.write_text(output, encoding="utf-8")
