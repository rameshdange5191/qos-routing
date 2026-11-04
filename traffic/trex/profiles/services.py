"""Synthetic service workloads for TRex ASTF."""

import math
from dataclasses import dataclass

@dataclass(frozen=True)
class ServiceSpec:
    transport: str
    pattern: str
    period_s: float | None
    udp_payload_bytes: int = 1200


# Packet sizes and timing below are experiment choices.
SERVICE_PROFILES = {
    "A": ServiceSpec("UDP", "regular small packets", None, 160),
    "B": ServiceSpec("UDP", "sensor batches every 100 ms", 0.100, 128),
    "C": ServiceSpec("UDP", "video frames at 30 fps", 1 / 30, 1200),
    "D": ServiceSpec("TCP", "alert upload every second", 1.0),
    "E": ServiceSpec("TCP", "video segment every 2 seconds", 2.0),
    "F": ServiceSpec("TCP", "720p60 frame workload", 1 / 60),
    "G": ServiceSpec("TCP", "1080p60 frame workload", 1 / 60),
}


def payload_header(flow):
    """Application-layer identity; priority stays in the controller policy."""
    return (
        f"QOS1 service={flow['service']} "
        f"subscriber={flow['subscriber']} "
        f"flow={flow['flow_id']}\n"
    ).encode("ascii")


def plan_flow(flow, duration_s=20.0):
    """Calculate payload sizes, repetition count, and nominal sending rate."""
    spec = SERVICE_PROFILES[flow["service"]]

    # An experiment can override offered load without changing its contract.
    rate = float(flow.get("offered_mbps", flow["required_mbps"]))
    duration_s = float(duration_s)

    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("Offered Mbps must be finite and positive")

    if not math.isfinite(duration_s) or duration_s <= 0:
        raise ValueError("Duration must be finite and positive")

    if (
        type(flow["flow_id"]) is not int
        or not 1 <= flow["flow_id"] <= 45535
    ):
        raise ValueError("flow_id must be an integer in 1..45535")

    if type(flow["subscriber"]) is not int or flow["subscriber"] < 1:
        raise ValueError("subscriber must be a positive integer")

    # A unique destination port lets the runner register each flow with ODL.
    port = 20000 + flow["flow_id"]

    period = spec.period_s
    if period is None:
        # Service A: fixed-size packets, spacing derived from offered rate.
        period = spec.udp_payload_bytes * 8 / (rate * 1e6)

    cycles = math.floor(duration_s / period + 1e-9)
    if cycles < 1:
        raise ValueError(
            f"Duration must cover at least one {period:g}s cycle"
        )

    cycle_bytes = round(rate * 1e6 * period / 8)
    header_bytes = len(payload_header(flow))

    if cycle_bytes < header_bytes:
        raise ValueError("Rate is too small to carry the identity header")

    if spec.transport == "UDP":
        # Split each batch/frame into datagrams within the payload limit.
        count = math.ceil(cycle_bytes / spec.udp_payload_bytes)
        size, extra = divmod(cycle_bytes, count)
        sizes = [size + (i < extra) for i in range(count)]

        if min(sizes) < header_bytes:
            raise ValueError(
                "UDP payload is too small for the identity header"
            )
    else:
        # TCP performs segmentation; these are application write sizes.
        sizes = [cycle_bytes]

    return {
        "flow_id": flow["flow_id"],
        "service": flow["service"],
        "subscriber": flow["subscriber"],
        "transport": spec.transport,
        "pattern": spec.pattern,
        "dst_port": port,
        "offered_mbps": rate,
        "period_s": period,
        "cycles": cycles,
        "payload_sizes": sizes,
        "payload_bytes": cycle_bytes * cycles,
        "scheduled_s": cycles * period,
        "scheduled_payload_mbps": cycle_bytes * 8 / period / 1e6,
    }


def build_profile(flows, duration_s=20.0):
    """
    Build client and server programs for the supplied flows.

    The runner must deploy the corresponding endpoint programs on the
    appropriate hosts. Building a profile does not start traffic.
    """
    # Lazy import: inspecting plans does not require the TRex Python API.
    from trex.astf.api import (
        ASTFGlobalInfo,
        ASTFGlobalInfoPerTemplate,
        ASTFAssociationRule,
        ASTFIPGen,
        ASTFIPGenDist,
        ASTFIPGenGlobal,
        ASTFProfile,
        ASTFProgram,
        ASTFTCPClientTemplate,
        ASTFTCPServerTemplate,
        ASTFTemplate,
    )

    duration_s = float(duration_s)
    templates = []
    first_ip_gen = None
    seen = set()

    for flow in flows:
        plan = plan_flow(flow, duration_s)

        if flow["flow_id"] in seen:
            raise ValueError("Each flow_id must be unique")
        seen.add(flow["flow_id"])

        tcp = plan["transport"] == "TCP"
        client = ASTFProgram(stream=tcp)
        server = ASTFProgram(stream=tcp)
        header = payload_header(flow)

        if tcp:
            client.connect()
            client.set_send_blocking(False)

            # Confirm delivery after receiving all application bytes.
            server.recv(plan["payload_bytes"])
            server.send(b"OK")
            server.wait_for_peer_close()
        else:
            lifetime_ms = math.ceil((duration_s + 5) * 1000)
            client.set_keepalive_msg(lifetime_ms)
            server.set_keepalive_msg(lifetime_ms)

            # Keep receiving through the window without waiting for
            # an exact packet count that losses could prevent reaching.
            server.recv_msg(1)
            server.delay(int(round((plan["scheduled_s"] + 1) * 1_000_000)))
            server.close_msg()

        client.set_var("cycles", plan["cycles"])
        client.set_label("cycle")

        for size in plan["payload_sizes"]:
            if tcp:
                client.send(header, size=size, fill=b"x")
            else:
                client.send_msg(header, size=size, fill=b"x")

        client.delay(int(round(plan["period_s"] * 1_000_000)))
        client.jmp_nz("cycles", "cycle")

        if tcp:
            client.recv(2)  # Wait for the receiver's "OK".
        else:
            client.close_msg()

        ip_gen = ASTFIPGen(
            glob=ASTFIPGenGlobal(ip_offset="0.0.0.0"),
            dist_client=ASTFIPGenDist(
                ip_range=[flow["src_ip"], flow["src_ip"]],
                distribution="seq",
            ),
            dist_server=ASTFIPGenDist(
                ip_range=[flow["dst_ip"], flow["dst_ip"]],
                distribution="seq",
            ),
        )

        if first_ip_gen is None:
            first_ip_gen = ip_gen

        templates.append(
            ASTFTemplate(
                client_template=ASTFTCPClientTemplate(
                    program=client,
                    ip_gen=ip_gen,
                    port=plan["dst_port"],
                    cps=1,
                    limit=1,
                    cont=False,
                ),
                server_template=ASTFTCPServerTemplate(
                    program=server,
                    assoc=ASTFAssociationRule(
                        port=plan["dst_port"],
                    ),
                ),
                tg_name=(
                    f"flow-{flow['flow_id']}-"
                    f"{flow['service']}-sub-{flow['subscriber']}"
                ),
            )
        )

    if not templates:
        raise ValueError("At least one flow is required")

    client_options = ASTFGlobalInfo()
    client_options.tcp.mss = 1200
    return ASTFProfile(
        default_ip_gen=first_ip_gen,
        templates=templates,
        default_c_glob_info=client_options,
    )