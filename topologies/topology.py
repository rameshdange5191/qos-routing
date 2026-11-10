#!/usr/bin/env python3
"""Seven-switch topology from the paper's Mininet experiment."""

import argparse

from mininet.cli import CLI
from mininet.link import TCLink
from mininet.log import setLogLevel
from mininet.net import Mininet
from mininet.node import OVSSwitch, RemoteController
from mininet.topo import Topo

import subprocess

import json
from pathlib import Path


def delay_in_ms(value):
    if value is None:
        return 0.0

    delay = str(value).strip().lower()
    for unit, factor in (
        ("usecs", 0.001), ("usec", 0.001), ("us", 0.001),
        ("msecs", 1.0), ("msec", 1.0), ("ms", 1.0),
        ("secs", 1000.0), ("sec", 1000.0), ("s", 1000.0),
    ):
        if delay.endswith(unit):
            return float(delay.removesuffix(unit)) * factor

    return float(delay) / 1000.0  # tc treats bare values as microseconds.


def export_link_metrics(net, path):
    switch_ids = {
        switch: f"openflow:{int(switch.dpid, 16)}"
        for switch in net.switches
    }
    records = []

    for link in net.links:
        a, b = link.intf1, link.intf2
        if a.node not in switch_ids or b.node not in switch_ids:
            continue

        for tx, rx in ((a, b), (b, a)):
            records.append({
                "source": switch_ids[tx.node],
                "destination": switch_ids[rx.node],
                "delay_ms": delay_in_ms(tx.params.get("delay")),
                "loss_fraction": float(tx.params.get("loss") or 0) / 100.0,
            })

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(records, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)

class PaperTopo(Topo):
    SWITCH_LINKS = (
        (1, 2), (1, 3),
        (2, 4), (3, 5),
        (4, 6), (5, 6),
        (1, 7), (3, 7), (4, 7), (6, 7),
    )
    def build(self):
        switches = {
            n: self.addSwitch(
                f"s{n}",
                dpid=f"{n:016x}",
                protocols="OpenFlow13",
            )
            for n in range(1, 8)
        }

        # G1–G6 attach to their correspondingly numbered switches.
        # S7 is the aggregation switch and has no host.
        for n in range(1, 7):
            host = self.addHost(
                f"g{n}",
                ip=f"10.0.0.{n}/24",
                mac=f"00:00:00:00:00:{n:02x}",
            )
            self.addLink(host, switches[n], bw=100)

        for a, b in self.SWITCH_LINKS:
            self.addLink(switches[a], switches[b], bw=100)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--controller-ip", default="127.0.0.1")
    parser.add_argument("--openflow-port", type=int, default=6653)
    args = parser.parse_args()

    setLogLevel("info")
    net = Mininet(
        topo=PaperTopo(),
        controller=None,
        switch=OVSSwitch,
        link=TCLink,
        autoStaticArp=True,
    )
    net.addController(
        "c0",
        controller=RemoteController,
        ip=args.controller_ip,
        port=args.openflow_port,
    )

    try:
        net.start()
        for switch in net.switches:
            subprocess.run(
                [
                    "ovs-vsctl",
                    "--",
                    "--id=@sf", "create", "sFlow",
                    "agent=lo",
                    'targets=["127.0.0.1:6343"]',
                    "sampling=1",
                    "polling=1",
                    "header=64",
                    "--",
                    "set", "Bridge", switch.name, "sflow=@sf",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
            )
        export_link_metrics(
            net, Path("/home/rames/projects/qos-routing/results/link_metrics.json")
        )
        CLI(net)
    finally:
        net.stop()