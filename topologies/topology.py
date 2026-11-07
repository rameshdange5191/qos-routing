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
        CLI(net)
    finally:
        net.stop()