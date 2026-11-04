"""Export telemetry intervals within the recorded traffic-run window."""

import csv
import json
import re
from pathlib import Path

# Change this to your Karaf log location.
KARAF_LOG = Path(
    "/home/rames/tools/opendaylight/karaf-0.24.0/data/log/karaf.log"
)

RESULTS = Path("/home/rames/projects/qos-routing/results/trex")
WINDOW_FILE = RESULTS / "g4-traffic-window.json"
OUTPUT_FILE = RESULTS / "telemetry.csv"

window = json.loads(WINDOW_FILE.read_text())
start_ms = int(window["start_ms"])
end_ms = int(window["end_ms"])

if end_ms <= start_ms:
    raise SystemExit("Traffic-window end must be after its start.")

fields = [
    "observedAtMillis",
    "portId",
    "intervalSeconds",
    "txMbps",
    "rxMbps",
    "txUtilizationPercent",
    "rxUtilizationPercent",
]

pattern = re.compile(r"PortMeasurement\[([^\]]+)\]")
rows = []

with KARAF_LOG.open(encoding="utf-8", errors="replace") as source:
    for line in source:
        match = pattern.search(line)
        if not match:
            continue

        row = dict(
            item.strip().split("=", 1)
            for item in match.group(1).split(",")
        )

        if not all(field in row for field in fields):
            continue

        sample_end_ms = int(row["observedAtMillis"])
        interval_ms = round(float(row["intervalSeconds"]) * 1000)

        if interval_ms <= 0:
            continue

        # Approximate interval boundaries using the observation timestamp.
        sample_start_ms = sample_end_ms - interval_ms

        # Exclude intervals crossing either traffic-window boundary.
        if start_ms <= sample_start_ms and sample_end_ms <= end_ms:
            rows.append({field: row[field] for field in fields})

if not rows:
    raise SystemExit(
        "No complete telemetry intervals found. "
        "Check the Karaf log path and traffic-window.json."
    )

rows.sort(key=lambda row: (
    int(row["observedAtMillis"]),
    row["portId"],
))

with OUTPUT_FILE.open("w", encoding="utf-8", newline="") as destination:
    writer = csv.DictWriter(destination, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)

print(f"Traffic window: {(end_ms - start_ms) / 1000:.3f} seconds")
print(f"Exported {len(rows)} measurements")
print(f"Saved: {OUTPUT_FILE}")