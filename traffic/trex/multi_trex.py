import argparse
import contextlib
import json
import math
import os
import signal
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from config.scenario import HOSTS, SUBSCRIBERS
from profiles.services import build_profile, payload_header, plan_flow

BASE = Path(__file__).resolve().parent
RESULTS = BASE.parents[1] / "results/trex"


def load_flows(path):
    flows, seen = [], set()

    for line_no, line in enumerate(
        Path(path).read_text().splitlines(), 1
    ):
        fields = line.split("#", 1)[0].split()

        if not fields:
            continue

        if len(fields) != 4:
            raise ValueError(
                f"Line {line_no}: expected "
                "source destination service subscriber"
            )

        src, dst, service, subscriber = fields
        src = src.lower()
        dst = dst.lower()
        service = service.upper()
        subscriber = int(subscriber)

        if src not in HOSTS or dst not in HOSTS or src == dst:
            raise ValueError(
                f"Line {line_no}: invalid source/destination"
            )

        contract = SUBSCRIBERS.get(subscriber, {}).get(service)

        if contract is None:
            raise ValueError(
                f"Line {line_no}: no contract for "
                f"service {service}, subscriber {subscriber}"
            )

        key = src, dst, service, subscriber

        if key in seen:
            raise ValueError(
                f"Line {line_no}: duplicate stream {key}"
            )

        seen.add(key)

        flows.append({
            "flow_id": len(flows) + 1,
            "src_host": src,
            "dst_host": dst,
            "src_ip": HOSTS[src]["ip"],
            "dst_ip": HOSTS[dst]["ip"],
            "service": service,
            "subscriber": subscriber,
            **contract,
        })

    if not flows:
        raise ValueError("Input file contains no streams")

    return flows


def save(name, value):
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / name).write_text(json.dumps(value, indent=2))


def receive_flow(flow, duration):
    plan = plan_flow(flow, duration)
    header = payload_header(flow)
    udp = plan["transport"] == "UDP"

    total = 0
    packets = 0
    first = last = None

    socket_type = (
        socket.SOCK_DGRAM if udp else socket.SOCK_STREAM
    )

    with socket.socket(socket.AF_INET, socket_type) as sock:
        sock.setsockopt(
            socket.SOL_SOCKET, socket.SO_REUSEADDR, 1
        )
        sock.bind((flow["dst_ip"], plan["dst_port"]))
        sock.settimeout(60)

        if not udp:
            sock.listen()

        print(
            f"READY flow={flow['flow_id']} "
            f"{plan['transport']} "
            f"{flow['dst_ip']}:{plan['dst_port']}",
            flush=True,
        )

        if udp:
            while True:
                try:
                    data, peer = sock.recvfrom(65535)
                except socket.timeout:
                    if first is None:
                        raise RuntimeError(
                            f"Flow {flow['flow_id']}: "
                            "no packets received"
                        )
                    break

                if (
                    peer[0] != flow["src_ip"]
                    or not data.startswith(header)
                ):
                    continue

                now = time.monotonic()

                if first is None:
                    first = now
                    sock.settimeout(
                        max(3.0, 3 * plan["period_s"])
                    )

                last = now
                total += len(data)
                packets += 1

        else:
            conn, peer = sock.accept()

            with conn:
                if peer[0] != flow["src_ip"]:
                    raise RuntimeError(
                        f"Unexpected peer: {peer}"
                    )

                conn.settimeout(
                    max(10.0, 3 * plan["period_s"])
                )

                # TCP can split the identity header across reads.
                prefix = bytearray()

                while total < plan["payload_bytes"]:
                    remaining = plan["payload_bytes"] - total
                    data = conn.recv(min(65536, remaining))

                    if not data:
                        raise RuntimeError(
                            f"Flow {flow['flow_id']}: "
                            "incomplete TCP upload"
                        )

                    if len(prefix) < len(header):
                        needed = len(header) - len(prefix)
                        prefix.extend(data[:needed])

                        if not header.startswith(prefix):
                            raise RuntimeError(
                                "Unexpected QOS1 identity"
                            )

                    now = time.monotonic()

                    if first is None:
                        first = now

                    last = now
                    total += len(data)

                # Required by the existing ASTF client program.
                conn.sendall(b"OK")

    result = {
        "flow": flow,
        "transport": plan["transport"],
        "received_payload_bytes": total,
        "receive_span_s": last - first,
    }

    if udp:
        result["received_packets"] = packets

    save(f"flow{flow['flow_id']}-rx.json", result)
    print(json.dumps(result), flush=True)


def ip_json(*args):
    output = subprocess.check_output(
        ["ip", "-j", *args], text=True
    )
    return json.loads(output)


def send(flows, args):
    if len({f["dst_ip"] for f in flows}) != 1:
        raise ValueError(
            "This version requires one destination "
            "per source host"
        )

    trex = Path(args.trex)

    sys.path.insert(
        0,
        str(
            trex
            / "automation/trex_control_plane/interactive"
        ),
    )

    from trex.astf.api import ASTFClient, TRexError

    iface = args.iface or f"{args.host}-eth0"

    src_mac = ip_json(
        "link", "show", "dev", iface
    )[0]["address"]

    dst_ip = flows[0]["dst_ip"]

    neighbors = ip_json(
        "neigh", "show", "to", dst_ip, "dev", iface
    )

    dst_mac = next(
        (
            entry["lladdr"]
            for entry in neighbors
            if "lladdr" in entry
        ),
        None,
    )

    if dst_mac is None:
        raise RuntimeError(
            f"No static ARP entry for {dst_ip} "
            f"on {iface}"
        )

    host_index = sorted(HOSTS).index(args.host)
    async_port = 4500 + 2 * host_index
    sync_port = 4501 + 2 * host_index
    cores = sorted(os.sched_getaffinity(0))

    config = [{
        "version": 2,
        "port_limit": 2,
        "interfaces": [iface, "dummy"],
        "low_end": True,
        "low_end_core": cores[host_index % len(cores)],
        "limit_memory": 512,
        "port_bandwidth_gb": 1,
        "zmq_pub_port": async_port,
        "zmq_rpc_port": sync_port,
        "port_info": [
            {"src_mac": src_mac, "dest_mac": dst_mac},
            {"src_mac": dst_mac, "dest_mac": src_mac},
        ],
    }]

    save(f"{args.host}-engine.yaml", config)

    process = None
    rules = []

    client = ASTFClient(
        server="127.0.0.1",
        sync_port=sync_port,
        async_port=async_port,
        sync_timeout=2,
        async_timeout=2,
    )

    try:
        for flow in flows:
            plan = plan_flow(flow, args.duration)

            if plan["transport"] == "TCP":
                # ASTF owns this TCP connection.
                # Prevent the host kernel sending competing RSTs.
                rule = [
                    "-o", iface,
                    "-p", "tcp",
                    "-s", flow["src_ip"],
                    "-d", flow["dst_ip"],
                    "--dport", str(plan["dst_port"]),
                    "--tcp-flags", "RST", "RST",
                    "-m", "comment",
                    "--comment", f"qos-trex-{os.getpid()}",
                    "-j", "DROP",
                ]

                subprocess.run(
                    [
                        "iptables", "-w",
                        "-I", "OUTPUT", "1",
                        *rule,
                    ],
                    check=True,
                )

                rules.append(rule)

        log_path = RESULTS / f"{args.host}-engine.log"
        config_path = RESULTS / f"{args.host}-engine.yaml"

        with log_path.open("w") as log:
            process = subprocess.Popen(
                [
                    str(trex / "t-rex-64"),
                    "-i", "--astf", "--software",
                    "--no-scapy-server",
                    "--no-termio", "--no-key",
                    "--prefix", f"qos-{args.host}",
                    "--cfg", str(config_path),
                    "-c", "1",
                ],
                cwd=trex,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )

        for attempt in range(20):
            if process.poll() is not None:
                raise RuntimeError(
                    f"TRex exited; inspect {log_path}"
                )

            try:
                client.connect()
                break
            except TRexError:
                with contextlib.suppress(Exception):
                    client.disconnect()

                if attempt == 19:
                    raise

                time.sleep(1)

        client.reset()

        client.set_service_mode(enabled=True)
        client.set_l2_mode(port=0, dst_mac=dst_mac)
        client.set_service_mode(enabled=False)

        client.load_profile(
            build_profile(flows, args.duration)
        )
        client.clear_stats()

        window = {
            "start_ms": time.time_ns() // 1_000_000,
            "end_ms": None,
        }

        save(f"{args.host}-traffic-window.json", window)

        print(
            f"START {args.host}: "
            f"{len(flows)} stream(s)",
            flush=True,
        )

        client.start(
            mult=1,
            duration=args.duration + 5,
            client_mask=1,
        )
        client.wait_on_traffic(
            timeout=args.duration + 30
        )

        window["end_ms"] = (
            time.time_ns() // 1_000_000
        )

        save(f"{args.host}-traffic-window.json", window)

        save(f"{args.host}-tx.json", {
            "flows": flows,
            "plans": [
                plan_flow(flow, args.duration)
                for flow in flows
            ],
            "stats": client.get_stats(skip_zero=False),
        })

        print(
            f"DONE {args.host}; results in {RESULTS}",
            flush=True,
        )

    finally:
        with contextlib.suppress(Exception):
            client.disconnect()

        if process is not None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGTERM)

            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(
                    ProcessLookupError
                ):
                    os.killpg(
                        process.pid, signal.SIGKILL
                    )
                process.wait()

        for rule in reversed(rules):
            subprocess.run(
                [
                    "iptables", "-w",
                    "-D", "OUTPUT",
                    *rule,
                ],
                check=True,
            )

def terminate_sender(signum, frame):
    raise SystemExit(128 + signum)

def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "mode", choices=["send", "receive"]
    )
    parser.add_argument(
        "--host", required=True, type=str.lower
    )
    parser.add_argument(
        "--flows", required=True, type=Path
    )
    parser.add_argument(
        "--duration", type=float, default=20.0
    )
    parser.add_argument(
        "--trex",
        default="/home/rames/tools/trex/v3.08",
    )
    parser.add_argument("--iface")

    args = parser.parse_args()

    if (
        args.host not in HOSTS
        or not math.isfinite(args.duration)
        or args.duration <= 0
    ):
        parser.error("Unknown host or invalid duration")

    field = (
        "src_host"
        if args.mode == "send"
        else "dst_host"
    )

    flows = [
        flow
        for flow in load_flows(args.flows)
        if flow[field] == args.host
    ]

    if not flows:
        parser.error(
            f"No {args.mode} streams for "
            f"{args.host} in the input file"
        )

    for flow in flows:
        plan_flow(flow, args.duration)

    if args.mode == "send":
        signal.signal(signal.SIGTERM, terminate_sender)
        send(flows, args)
    else:
        with ThreadPoolExecutor(
            max_workers=len(flows)
        ) as pool:
            tasks = [
                pool.submit(
                    receive_flow, flow, args.duration
                )
                for flow in flows
            ]

            for task in tasks:
                task.result()


if __name__ == "__main__":
    main()