"""Inventory of a generated export: files, sizes, row counts, compression, schemas.

Reads ONLY directory listings and Parquet footers (metadata), never row data, and
never writes anything into the export folder (the raw exports are evidence).

Usage (inside the spark container):
    python /home/jovyan/work/tools/inventory.py /home/jovyan/data/dev
"""
from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq


def family(rel: Path) -> str:
    """Group a file into the export 'family' it belongs to, by folder layout and name."""
    parts = rel.parts
    if parts[0] == "clickstream":
        if parts[1].startswith("year="):
            return "clickstream / legacy  (year=/month=)"
        if rel.name.startswith("mb-"):
            return "clickstream / platform (ingest_date=, mb- files)"
        if "resend" in rel.name:
            return "clickstream / platform (ingest_date=, resend files)"
        return "clickstream / platform (ingest_date=, part- files)"
    if parts[0] == "orders":
        return "orders (export_date=)"
    return "/".join(parts[:-1]) or "."


def main(root: Path) -> None:
    stats = defaultdict(lambda: {"files": 0, "bytes": 0, "rows": 0, "parts": set(),
                                 "codecs": set(), "sample": None})
    others = []
    for p in sorted(root.rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(root)
        if p.suffix != ".parquet":
            others.append(p)
            continue
        md = pq.read_metadata(p)
        s = stats[family(rel)]
        s["files"] += 1
        s["bytes"] += p.stat().st_size
        s["rows"] += md.num_rows
        if len(rel.parts) > 2:
            s["parts"].add("/".join(rel.parts[1:-1]))
        if md.num_row_groups:
            s["codecs"].add(md.row_group(0).column(0).compression)
        if s["sample"] is None:
            s["sample"] = p

    print(f"# Inventory of {root}\n")
    print(f"{'family':52} {'partitions':>10} {'files':>7} {'rows':>11} {'MB':>8} {'avg KB/file':>11}  codec")
    tot_f = tot_b = 0
    for fam, s in stats.items():
        tot_f += s["files"]; tot_b += s["bytes"]
        print(f"{fam:52} {len(s['parts']):>10} {s['files']:>7} {s['rows']:>11,} "
              f"{s['bytes'] / 1e6:>8.2f} {s['bytes'] / s['files'] / 1e3:>11.1f}  {','.join(sorted(s['codecs']))}")
    print(f"{'TOTAL parquet':52} {'':>10} {tot_f:>7} {'':>11} {tot_b / 1e6:>8.2f}")

    print("\n# Partition folders (first / last) per family")
    for fam, s in stats.items():
        ps = sorted(s["parts"])
        if ps:
            print(f"- {fam}: {ps[0]}  ...  {ps[-1]}")

    print("\n# Orders: rows per export folder")
    per_export = defaultdict(int)
    for p in sorted((root / "orders").rglob("*.parquet")):
        per_export[p.parent.name] += pq.read_metadata(p).num_rows
    for k, v in per_export.items():
        print(f"  {k}: {v:,}")

    # Group EVERY file by its exact stored schema: one sample file per family would
    # hide drift (e.g. a column changing type part-way through the history).
    print("\n# Distinct stored schemas per family (every file checked, from Parquet footers)")
    for fam in stats:
        groups = defaultdict(list)
        for p in sorted(root.rglob("*.parquet")):
            if family(p.relative_to(root)) == fam:
                sch = pq.read_schema(p)
                groups[tuple((f.name, str(f.type)) for f in sch)].append(p.relative_to(root))
        print(f"\n## {fam}: {len(groups)} distinct schema(s)")
        for i, (sch, files) in enumerate(groups.items(), 1):
            print(f"  schema {i}: {len(files)} file(s), first {files[0]}, last {files[-1]}")
            for name, typ in sch:
                print(f"    {name:16} {typ}")

    print("\n# Non-Parquet files")
    for p in others:
        with open(p, encoding="utf-8") as f:
            lines = f.read().splitlines()
        print(f"- {p.relative_to(root)}: {len(lines) - 1:,} data rows")
        print(f"    header: {lines[0]}")
        for ln in lines[1:3]:
            print(f"    e.g.:   {ln}")


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else "/home/jovyan/data/dev"))
