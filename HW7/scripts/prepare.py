#!/usr/bin/env python3
"""Select the source batch from HW6 silver and create the answers Iceberg table."""
from __future__ import annotations

import argparse
import csv
from datetime import date
import hashlib
import json
from pathlib import Path

from common import CATALOG_DB, HW7, answer_schema, catalog, log


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog-db", type=Path, default=CATALOG_DB)
    p.add_argument("--source-table", default="silver.vacancies")
    p.add_argument("--table", default="hw7.answers")
    p.add_argument("--count", type=int, default=150)
    p.add_argument("--output-dir", type=Path, default=HW7 / "data")
    args = p.parse_args()
    if args.count < 150:
        p.error("--count must be at least 150")
    cat = catalog(args.catalog_db)
    source = cat.load_table(args.source_table)
    rows = source.scan(selected_fields=("vacancy_id", "vacancy_id_number", "publication_date", "name", "description")).to_arrow().to_pylist()
    ordered = sorted(rows, key=lambda r: (r["publication_date"] or date.min,
                                         int(r["vacancy_id_number"])), reverse=True)
    seen, unique = set(), []
    for row in ordered:
        if row["description"] not in seen:
            seen.add(row["description"])
            unique.append(row)
    selected = unique[:args.count]
    if len(selected) != args.count:
        raise ValueError(f"Only {len(selected)} distinct descriptions in silver")
    if len({int(r["vacancy_id_number"]) for r in selected}) != len(selected):
        raise ValueError("Selected vacancy IDs are not unique")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    batch = args.output_dir / "batch.jsonl"
    with batch.open("w", encoding="utf-8") as stream:
        for row in selected:
            if not isinstance(row["description"], str) or not isinstance(row["name"], str):
                raise ValueError("Selected name/description is null or not a string")
            record = {"vacancy_id": int(row["vacancy_id_number"]), "name": row["name"], "description": row["description"]}
            stream.write(json.dumps(record, ensure_ascii=False) + "\n")
    with (args.output_dir / "selection.csv").open("w", encoding="utf-8", newline="") as stream:
        fields = ["position", "vacancy_id", "publication_date", "description_chars", "description_sha256"]
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for i, row in enumerate(selected, 1):
            writer.writerow(dict(position=i, vacancy_id=int(row["vacancy_id_number"]),
                                 publication_date=row["publication_date"], description_chars=len(row["description"]),
                                 description_sha256=hashlib.sha256(row["description"].encode()).hexdigest()))
    namespace = tuple(args.table.split(".")[:-1])
    cat.create_namespace_if_not_exists(namespace)
    if cat.table_exists(args.table):
        target = cat.load_table(args.table)
        if target.schema().as_arrow() != answer_schema().as_arrow():
            raise ValueError(f"Existing {args.table} has an unexpected schema")
    else:
        target = cat.create_table(args.table, schema=answer_schema())
    summary = dict(source_table=args.source_table, source_snapshot_id=source.current_snapshot().snapshot_id,
                   catalog_name="hw6", catalog_db=str(args.catalog_db.resolve()),
                   source_rows=len(rows), distinct_descriptions=len(unique), selected_rows=len(selected),
                   sorting=["publication_date DESC NULLS LAST", "vacancy_id_number DESC"],
                   deduplication="exact description equality; keep first after sorting",
                   first_vacancy_id=int(selected[0]["vacancy_id_number"]),
                   last_vacancy_id=int(selected[-1]["vacancy_id_number"]),
                   first_publication_date=str(selected[0]["publication_date"]),
                   last_publication_date=str(selected[-1]["publication_date"]),
                   batch_sha256=hashlib.sha256(batch.read_bytes()).hexdigest(),
                   answers_table=args.table, answers_metadata_location=target.metadata_location)
    (args.output_dir / "selection_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    log("prepared", **summary)


if __name__ == "__main__":
    main()
