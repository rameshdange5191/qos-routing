import contextlib
import json
import os
import signal
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
RESULTS = BASE.parents[1] / "results/trex"
TREX = Path("/home/rames/tools/trex/v3.08")

sys.path.insert(
    0,
    str(TREX / "automation/trex_control_plane/interactive"),
)

from trex.astf.api import ASTFClient, TRexError

from config.scenario import build_flows
from profiles.services import build_profile, plan_flow

flow = next(f for f in build_flows() if f["flow_id"] == 1)
plan = plan_flow(flow, duration_s=20.0)

pid_path = RESULTS / "g1-engine.pid"
window_path = RESULTS / "traffic-window.json"

# Remove the previous run's window so a failed run cannot reuse it.
window_path.unlink(missing_ok=True)

if not pid_path.exists():
    raise RuntimeError("Start start_trex.py on g1 first")

engine_pid = int(pid_path.read_text())
client = ASTFClient(
    server="127.0.0.1",
    sync_timeout=2,
    async_timeout=2,
)

try:
    print("Connecting to TRex...", flush=True)

    for attempt in range(15):
        try:
            client.connect()
            break
        except TRexError:
            if attempt == 14:
                raise
            time.sleep(1)

    client.reset()

    config = json.loads((BASE / "config/g1.yaml").read_text())
    dst_mac = config[0]["port_info"][0]["dest_mac"]

    client.set_service_mode(enabled=True)
    client.set_l2_mode(port=0, dst_mac=dst_mac)
    client.set_service_mode(enabled=False)

    profile = build_profile([flow], duration_s=20.0)
    client.load_profile(profile)
    client.clear_stats()

    print(
        f"Sending service {flow['service']}, subscriber "
        f"{flow['subscriber']}: {flow['src_ip']} → {flow['dst_ip']}",
        flush=True,
    )

    # The profile contains one session with its own 20-second workload.
    start_ms = time.time_ns() // 1_000_000
    window = {
        "start_ms": time.time_ns() // 1_000_000,
        "end_ms": None,
    }
    window_path.write_text(json.dumps(window, indent=2))

    client.start(mult=1, duration=25, client_mask=1)
    client.wait_on_traffic(timeout=40)

    window["end_ms"] = time.time_ns() // 1_000_000
    window_path.write_text(json.dumps(window, indent=2))

    stats = client.get_stats(skip_zero=False)
    counters = stats["traffic"]["client"]

    output = RESULTS / "flow1-tx.json"
    output.write_text(json.dumps({
        "flow": flow,
        "plan": plan,
        "stats": stats,
    }, indent=2))

    print(f"Reported sent packets: {counters['udps_sndpkt']}")
    print(f"Reported sent payload bytes: {counters['udps_sndbyte']}")
    print(f"Saved: {output}")

finally:
    with contextlib.suppress(Exception):
        client.disconnect()

    with contextlib.suppress(ProcessLookupError):
        os.killpg(engine_pid, signal.SIGTERM)

    pid_path.unlink(missing_ok=True)