#!/usr/bin/env python3
"""Convert a JSON array file (e.g. data/mds.json) to CSV following Assignment #2 Note #1.

Rules (Note #1):
- Nested JSON objects are flattened using dot notation (e.g. address.street).
- JSON arrays are formatted as comma-separated values (and quoted in CSV, e.g. "90, 88, 95").
- Booleans are written as lowercase "true"/"false".
"""

import csv
import json
import sys
from pathlib import Path


def flatten_record(obj, parent_key=""):
    """Recursively flatten nested dicts with dot notation and join lists with ', '."""
    items = {}
    for key, value in obj.items():
        full_key = f"{parent_key}.{key}" if parent_key else key

        if isinstance(value, dict):
            items.update(flatten_record(value, full_key))
        elif isinstance(value, list):
            items[full_key] = ", ".join(str(v) for v in value)
        elif isinstance(value, bool):
            items[full_key] = "true" if value else "false"
        elif value is None:
            items[full_key] = ""
        else:
            # Replace any embedded newlines so Hadoop TextInputFormat never splits a row
            items[full_key] = str(value).replace("\r\n", " ").replace("\n", " ").replace("\r", " ")
    return items


def json_to_csv(input_path: Path, output_path: Path) -> int:
    with input_path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if isinstance(data, dict):
        data = [data]

    flat_rows = [flatten_record(record) for record in data]

    # Collect all column names while preserving first-seen order
    fieldnames = list(dict.fromkeys(k for row in flat_rows for k in row.keys()))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(flat_rows)

    return len(flat_rows)


if __name__ == "__main__":
    in_file = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data/mds.json")
    out_file = Path(sys.argv[2]) if len(sys.argv) > 2 else Path("data/mds.csv")

    count = json_to_csv(in_file, out_file)
    print(f"Converted {count} records: {in_file} -> {out_file}")
