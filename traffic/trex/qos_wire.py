"""Per-packet QOS1 envelope for the Mininet/TRex experiment."""

import argparse
import fcntl
import json
import os
import select
import signal
import socket
import struct
import subprocess
from contextlib import ExitStack
from pathlib import Path
import time

WIRE_PORT = 19001
TAP = "qos0"


def run(*args):
    return subprocess.run(args, check=True, stdout=subprocess.PIPE, text=True)


def ip_json(*args):
    return json.loads(run("ip", "-j", *args).stdout)


def u16(data, offset):
    return struct.unpack_from("!H", data, offset)[0]


def checksum(data):
    if len(data) & 1:
        data += b"\0"
    value = sum(struct.unpack("!%dH" % (len(data) // 2), data))
    while value >> 16:
        value = (value & 65535) + (value >> 16)
    return (~value) & 65535


def ipv4(frame):
    if len(frame) < 34 or frame[12:14] != b"\x08\x00":
        return None
    packet = frame[14:]
    ihl = (packet[0] & 15) * 4
    length = u16(packet, 2)
    if packet[0] >> 4 != 4 or ihl < 20 or not ihl <= length <= len(packet):
        raise ValueError("Malformed IPv4 packet")
    return packet[:length], ihl


def wrap(frame, forward, reverse, mtu):
    parsed = ipv4(frame)
    if parsed is None:
        return frame
    inner, ihl = parsed
    protocol = inner[9]
    if protocol not in (6, 17):
        return frame
    if u16(inner, 6) & 0x3fff:
        raise ValueError("Inner IP fragmentation is unsupported; check the TAP MTU")
    if len(inner) < ihl + 4:
        raise ValueError("Truncated transport header")
    src, dst = inner[12:16], inner[16:20]
    sport, dport = struct.unpack_from("!HH", inner, ihl)
    header = forward.get((src, dst, protocol, dport))
    if header is None:
        return frame
    length = 28 + len(header) + len(inner)
    if length + 4 > mtu:
        raise ValueError("QOS1 envelope plus MPLS exceeds the physical MTU")
    outer = bytearray(struct.pack(
        "!BBHHHBBH4s4s", 0x45, inner[1], length, u16(inner, 4),
        0x4000, inner[8], 17, 0, src, dst))
    struct.pack_into("!H", outer, 10, checksum(outer))
    udp = struct.pack("!HHHH", WIRE_PORT, WIRE_PORT, length - 20, 0)
    return frame[:14] + outer + udp + header + inner


def unwrap(frame):
    parsed = ipv4(frame)
    if parsed is None:
        return frame
    outer, ihl = parsed
    if outer[9] != 17 or len(outer) < ihl + 8:
        return frame
    if u16(outer, ihl) != WIRE_PORT or u16(outer, ihl + 2) != WIRE_PORT:
        return frame
    length = u16(outer, ihl + 4)
    if u16(outer, 6) & 0x3fff or length != len(outer) - ihl:
        raise ValueError("Malformed QOS1 envelope")
    payload = outer[ihl + 8:]
    newline = payload.find(b"\n")
    if not payload.startswith(b"QOS1 ") or newline < 0:
        raise ValueError("Missing QOS1 envelope identity")
    inner_frame = frame[:14] + payload[newline + 1:]
    inner = ipv4(inner_frame)
    if inner is None or inner[0][12:20] != outer[12:20]:
        raise ValueError("Malformed inner IPv4 packet")
    if len(inner[0]) != len(payload) - newline - 1:
        raise ValueError("Unexpected bytes after inner IPv4 packet")
    return inner_frame


def main():
    from multi_trex import load_flows
    from profiles.services import payload_header, plan_flow

    parser = argparse.ArgumentParser()
    parser.add_argument("--host", required=True, type=str.lower)
    parser.add_argument("--flows", required=True)
    args = parser.parse_args()
    flows = [f for f in load_flows(args.flows)
             if args.host in (f["src_host"], f["dst_host"])]
    if not flows:
        parser.error("Host has no flows in the input file")
    forward, reverse = {}, {}
    for flow in flows:
        plan = plan_flow(flow)
        src, dst = socket.inet_aton(flow["src_ip"]), socket.inet_aton(flow["dst_ip"])
        proto = 6 if plan["transport"] == "TCP" else 17
        forward[src, dst, proto, plan["dst_port"]] = payload_header(flow)
        reverse[dst, src, proto, plan["dst_port"]] = payload_header(flow)

    physical = args.host + "-eth0"
    link = ip_json("link", "show", "dev", physical)[0]
    addresses = ip_json("-4", "addr", "show", "dev", physical)[0]["addr_info"]
    if not addresses:
        raise RuntimeError("Physical interface has no IPv4 address; stop the previous wrapper first")
    neighbors = ip_json("neigh", "show", "dev", physical)
    mtu = link["mtu"] - 4 - 28 - max(map(len, forward.values()))
    if mtu < 576:
        raise ValueError("Insufficient MTU for the QOS1 envelope")
    rule = ["-i", physical, "-m", "comment", "--comment",
            "qos-wire-" + str(os.getpid()), "-j", "DROP"]
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with ExitStack() as cleanup:
        tap = os.open("/dev/net/tun", os.O_RDWR)
        cleanup.callback(os.close, tap)
        fcntl.ioctl(tap, 0x400454ca, struct.pack("16sH", TAP.encode(), 0x1002))
        fcntl.ioctl(tap, 0x400454d0, 0)
        run("ip", "link", "set", "dev", TAP, "address", link["address"],
            "mtu", str(mtu), "up")
        for addr in addresses:
            cidr = f"{addr['local']}/{addr['prefixlen']}"
            run("ip", "addr", "del", cidr, "dev", physical)
            cleanup.callback(run, "ip", "addr", "add", cidr, "dev", physical)
            run("ip", "addr", "add", cidr, "dev", TAP)
            cleanup.callback(run, "ip", "addr", "del", cidr, "dev", TAP)
        for neighbor in neighbors:
            if "lladdr" in neighbor and ":" not in neighbor["dst"]:
                run("ip", "neigh", "replace", neighbor["dst"], "lladdr",
                    neighbor["lladdr"], "nud", "permanent", "dev", TAP)
        wire = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
        cleanup.callback(wire.close)
        wire.bind((physical, 0))
        wire.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
        run("iptables", "-w", "-I", "INPUT", "1", *rule)
        cleanup.callback(run, "iptables", "-w", "-D", "INPUT", *rule)
        run("ip", "link", "set", "dev", physical, "arp", "off")
        cleanup.callback(run, "ip", "link", "set", "dev", physical, "arp",
                         "off" if "NOARP" in link["flags"] else "on")
        print(f"READY_WIRE {args.host} {TAP} -> {physical}", flush=True)
        while running:
            readable, _, _ = select.select([tap, wire], [], [], 0.25)
            for source in readable:
                if source == tap:
                    frame = os.read(tap, 65535)
                    wire.send(wrap(frame, forward, reverse, link["mtu"]))
                else:
                    frame, address = wire.recvfrom(65535)
                    if address[2] != socket.PACKET_OUTGOING:
                        os.write(tap, unwrap(frame))


def run_experiment(net, flow_file, duration=20.0):
    """Called by Mininet's px command; discovers all roles from the input."""
    from multi_trex import load_flows

    flows = load_flows(flow_file)
    sources = sorted({f["src_host"] for f in flows})
    destinations = sorted({f["dst_host"] for f in flows})
    hosts = sorted(set(sources + destinations))
    root = Path(__file__).resolve().parents[2]
    python = str(root / ".venv/bin/python")
    directory = root / "results/trex"
    directory.mkdir(parents=True, exist_ok=True)
    logs = []

    def stop_process(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def launch(cleanup, host, kind, script, options):
        path = directory / f"{host}-{kind}.log"
        logs.append(path)
        command = [python, "-u", str(root / "traffic/trex" / script),
                   *options, "--host=" + host, "--flows", str(flow_file)]
        with path.open("w") as output:
            process = net[host].popen(command, stdin=subprocess.DEVNULL,
                                      stdout=output, stderr=subprocess.STDOUT)
        cleanup.callback(stop_process, process)
        return process, path

    def ready(job, marker, count=1):
        process, path = job
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"Process exited during startup: {path}")
            if path.read_text().count(marker) >= count:
                return
            time.sleep(0.05)
        raise TimeoutError(f"Readiness timeout: {path}")

    net.staticArp()
    for host in hosts:
        print(net[host].cmd("echo READY_" + host.upper()).strip(), flush=True)
    try:
        with ExitStack() as cleanup:
            wires = [launch(cleanup, h, "wire", "qos_wire.py", []) for h in hosts]
            for job in wires:
                ready(job, "READY_WIRE ")
            receivers = []
            for host in destinations:
                job = launch(cleanup, host, "rx", "multi_trex.py",
                             ["receive", "--duration", str(duration)])
                receivers.append(job)
            for host, job in zip(destinations, receivers):
                ready(job, "READY flow=", sum(f["dst_host"] == host for f in flows))
            senders = [launch(cleanup, h, "tx", "multi_trex.py",
                             ["send", "--iface=" + TAP, "--duration", str(duration)])
                       for h in sources]
            failures = []
            for process, path in senders + receivers:
                code = process.wait(timeout=duration + 60)
                if code:
                    failures.append(f"{path.name}: exit {code}")
            for process, path in wires:
                if process.poll() is not None:
                    failures.append(f"{path.name}: wrapper exited")
            if failures:
                raise RuntimeError("; ".join(failures))
    finally:
        for path in logs:
            print(f"\n{path.name}\n{path.read_text()}", flush=True)


if __name__ == "__main__":
    main()
