import json

SERVICES = {
    "A": "Automated emergency call",
    "B": "Real-time temperature monitoring / remote control",
    "C": "Real-time Internet of Video Things",
    "D": "Alert: photo / text / email",
    "E": "Non-real-time video on demand",
    "F": "Non-real-time video: 720p60",
    "G": "Non-real-time video: 1080p60",
}

# Paper, Table 5.
# Positions correspond to subscribers 1 through 9.
# None means the table specifies no guaranteed contract for that pair.
PAPER_CONTRACTS = {
    "A": {
        "mbps": (0.17, 0.19, 0.16, 0.19, 0.18, 0.18, None, None, None),
        "cp":   (5, 10, 15, 20, 25, 30, None, None, None),
    },
    "B": {
        "mbps": (1.25, 1.01, 1.17, 1.25, 1.17, 1.27, 1.11, 1.09, 1.44),
        "cp":   (260, 265, 270, 275, 280, 285, 290, 295, 300),
    },
    "C": {
        "mbps": (1.91, 2.09, 2.13, 2.21, 2.15, 2.17, 1.95, 2.33, 2.42),
        "cp":   (515, 520, 525, 530, 535, 540, 545, 550, 555),
    },
    "D": {
        "mbps": (1.59, 1.60, 1.54, 1.80, 1.68, 1.53, 1.90, 1.46, 1.81),
        "cp":   (770, 775, 780, 785, 790, 795, 800, 805, 810),
    },
    "E": {
        "mbps": (2.06, 2.22, 1.71, 1.84, 2.15, 2.13, 1.97, 2.16, 2.14),
        "cp":   (1025, 1030, 1035, 1040, 1045, 1050, 1055, 1060, 1065),
    },
    "F": {
        "mbps": (5.56, 5.57, 3.99, 5.50, 5.72, 5.72, 5.50, None, None),
        "cp":   (1280, 1285, 1290, 1295, 1300, 1305, 1310, None, None),
    },
    "G": {
        "mbps": (9.96, 9.90, 9.48, 10.63, 10.06, 10.49, 8.30, 12.98, 9.82),
        "cp":   (1540, 1545, 1550, 1555, 1560, 1565, 1570, 1575, 1580),
    },
}

# A subscriber has separate contracts for its different services.
SUBSCRIBERS = {
    subscriber: {
        service: {
            "required_mbps": values["mbps"][subscriber - 1],
            "subscriber_priority": values["cp"][subscriber - 1],
        }
        for service, values in PAPER_CONTRACTS.items()
        if values["mbps"][subscriber - 1] is not None
    }
    for subscriber in range(1, 10)
}

HOSTS = {
    f"g{i}": {"ip": f"10.0.0.{i}"}
    for i in range(1, 7)
}

# OUR starter traffic assignments—not assignments specified by the paper.
# Format: source host, destination host, service, subscriber.
ASSIGNMENTS = [
    ("g1", "g6", "A", 1),
    ("g1", "g5", "E", 2),
    ("g2", "g5", "B", 2),
    ("g3", "g4", "C", 3),
    ("g4", "g3", "D", 4),
    ("g5", "g2", "F", 5),
    ("g6", "g1", "G", 6),
]


def build_flows():
    flows = []

    for index, (src, dst, service, subscriber) in enumerate(
        ASSIGNMENTS, start=1
    ):
        if src == dst:
            raise ValueError(f"Flow {index}: source equals destination")

        contract = SUBSCRIBERS[subscriber].get(service)
        if contract is None:
            raise ValueError(
                f"No guaranteed contract for subscriber {subscriber}, "
                f"service {service}"
            )

        flows.append({
            "flow_id": index,
            "src_host": src,
            "dst_host": dst,
            "src_ip": HOSTS[src]["ip"],
            "dst_ip": HOSTS[dst]["ip"],
            "service": service,
            "subscriber": subscriber,
            **contract,
        })

    return flows


if __name__ == "__main__":
    print(json.dumps(build_flows(), indent=2))