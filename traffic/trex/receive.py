import json
import socket
import time
from pathlib import Path

from config.scenario import build_flows
from profiles.services import payload_header, plan_flow

BASE = Path(__file__).resolve().parent
RESULTS = BASE.parents[1] / "results/trex"
RESULTS.mkdir(parents=True, exist_ok=True)

flow = next(f for f in build_flows() if f["flow_id"] == 1)
plan = plan_flow(flow, duration_s=20.0)
expected_header = payload_header(flow)

packets = 0
total_bytes = 0
first = last = None

with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    sock.bind((flow["dst_ip"], plan["dst_port"]))
    sock.settimeout(60)

    print(
        f"Listening on {flow['dst_ip']}:{plan['dst_port']}",
        flush=True,
    )

    while True:
        try:
            data, peer = sock.recvfrom(65535)
        except socket.timeout:
            if packets == 0:
                raise RuntimeError("No matching packets arrived")
            break

        if (
            peer[0] != flow["src_ip"]
            or not data.startswith(expected_header)
        ):
            continue

        now = time.monotonic()

        if first is None:
            first = now
            # Finish after two seconds without another matching packet.
            sock.settimeout(2)

        last = now
        packets += 1
        total_bytes += len(data)

result = {
    "flow_id": flow["flow_id"],
    "received_packets": packets,
    "received_payload_bytes": total_bytes,
    "receive_span_s": last - first,
}

output = RESULTS / "flow1-rx.json"
output.write_text(json.dumps(result, indent=2))

print(json.dumps(result, indent=2), flush=True)
print(f"Saved: {output}", flush=True)