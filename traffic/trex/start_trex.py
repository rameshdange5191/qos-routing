import json
import os
import subprocess
from pathlib import Path

from config.scenario import build_flows

BASE = Path(__file__).resolve().parent
RESULTS = BASE.parents[1] / "results/trex"
TREX = Path("/home/rames/tools/trex/v3.08")

RESULTS.mkdir(parents=True, exist_ok=True)

flow = next(f for f in build_flows() if f["flow_id"] == 1)
iface = f"{flow['src_host']}-eth0"


def ip_json(*args):
    output = subprocess.check_output(["ip", "-j", *args], text=True)
    return json.loads(output)


src_mac = ip_json("link", "show", "dev", iface)[0]["address"]

neighbors = ip_json(
    "neigh", "show", "to", flow["dst_ip"], "dev", iface
)
dst_mac = next(
    (entry["lladdr"] for entry in neighbors if "lladdr" in entry),
    None,
)

if dst_mac is None:
    raise RuntimeError(
        f"No MAC entry for {flow['dst_ip']}; check Mininet's static ARP table"
    )

config = [{
    "version": 2,
    "port_limit": 2,
    "interfaces": [iface, "dummy"],
    "low_end": True,
    "low_end_core": min(os.sched_getaffinity(0)),
    "limit_memory": 512,
    "port_bandwidth_gb": 1,
    "port_info": [
        {"src_mac": src_mac, "dest_mac": dst_mac},
        {"src_mac": dst_mac, "dest_mac": src_mac},
    ],
}]

# JSON syntax is also accepted by the YAML configuration parser.
config_path = BASE / "config/g1.yaml"
config_path.write_text(json.dumps(config, indent=2))

log_path = RESULTS / "g1-engine.log"

with log_path.open("w") as log:
    process = subprocess.Popen(
        [
            str(TREX / "t-rex-64"),
            "-i", "--astf",
            "--software",
            "--no-scapy-server",
            "--no-termio",
            "--no-key",
            "--prefix", "qos-g1",
            "--cfg", str(config_path),
            "-c", "1",
        ],
        cwd=TREX,
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )

(RESULTS / "g1-engine.pid").write_text(str(process.pid))

print(f"Started TRex launcher: PID {process.pid}")
print(f"Interface: {iface}, destination MAC: {dst_mac}")
print(f"Engine log: {log_path}")