"""Subscriber QoS contracts from Beshley et al., Table 5 (p. 3739)."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class FlowContract:
    required_mbps: float        # C
    subscriber_priority: int   # Cp
    relative_priority: float   # PIoT_k


# Outer key: service. Inner key: subscriber ID.
# None represents a blank cell, which the paper treats as having no QoS guarantee.
FLOW_CONTRACTS: dict[str, dict[int, FlowContract | None]] = {
    "A": {
        1: FlowContract(0.17, 5, 0.25),
        2: FlowContract(0.19, 10, 0.22),
        3: FlowContract(0.16, 15, 0.22),
        4: FlowContract(0.19, 20, 0.21),
        5: FlowContract(0.18, 25, 0.21),
        6: FlowContract(0.18, 30, 0.21),
        7: None,
        8: None,
        9: None,
    },
    "B": {
        1: FlowContract(1.25, 260, 0.188),
        2: FlowContract(1.01, 265, 0.187),
        3: FlowContract(1.17, 270, 0.186),
        4: FlowContract(1.25, 275, 0.185),
        5: FlowContract(1.17, 280, 0.184),
        6: FlowContract(1.27, 285, 0.183),
        7: FlowContract(1.11, 290, 0.182),
        8: FlowContract(1.09, 295, 0.181),
        9: FlowContract(1.44, 300, 0.180),
    },
    "C": {
        1: FlowContract(1.91, 515, 0.148),
        2: FlowContract(2.09, 520, 0.147),
        3: FlowContract(2.13, 525, 0.146),
        4: FlowContract(2.21, 530, 0.145),
        5: FlowContract(2.15, 535, 0.144),
        6: FlowContract(2.17, 540, 0.143),
        7: FlowContract(1.95, 545, 0.142),
        8: FlowContract(2.33, 550, 0.141),
        9: FlowContract(2.42, 555, 0.42),  # As printed, despite the row's pattern.
    },
    "D": {
        1: FlowContract(1.59, 770, 0.128),
        2: FlowContract(1.60, 775, 0.127),
        3: FlowContract(1.54, 780, 0.126),
        4: FlowContract(1.80, 785, 0.125),
        5: FlowContract(1.68, 790, 0.124),
        6: FlowContract(1.53, 795, 0.123),
        7: FlowContract(1.90, 800, 0.122),
        8: FlowContract(1.46, 805, 0.121),
        9: FlowContract(1.81, 810, 0.120),
    },
    "E": {
        1: FlowContract(2.06, 1025, 0.108),
        2: FlowContract(2.22, 1030, 0.107),
        3: FlowContract(1.71, 1035, 0.106),
        4: FlowContract(1.84, 1040, 0.105),
        5: FlowContract(2.15, 1045, 0.104),
        6: FlowContract(2.13, 1050, 0.103),
        7: FlowContract(1.97, 1055, 0.102),
        8: FlowContract(2.16, 1060, 0.101),
        9: FlowContract(2.14, 1065, 0.100),
    },
    "F": {
        1: FlowContract(5.56, 1280, 0.088),
        2: FlowContract(5.57, 1285, 0.087),
        3: FlowContract(3.99, 1290, 0.086),
        4: FlowContract(5.50, 1295, 0.085),
        5: FlowContract(5.72, 1300, 0.084),
        6: FlowContract(5.72, 1305, 0.083),
        7: FlowContract(5.50, 1310, 0.082),
        8: None,
        9: None,
    },
    "G": {
        1: FlowContract(9.96, 1540, 0.048),
        2: FlowContract(9.90, 1545, 0.047),
        3: FlowContract(9.48, 1550, 0.046),
        4: FlowContract(10.63, 1555, 0.045),
        5: FlowContract(10.06, 1560, 0.044),
        6: FlowContract(10.49, 1565, 0.043),
        7: FlowContract(8.30, 1570, 0.042),
        8: FlowContract(12.98, 1575, 0.041),
        9: FlowContract(9.82, 1580, 0.040),
    },
}


def relative_priority(service: str, subscriber: int) -> float | None:
    """Look up the paper's relative flow priority, or None for a blank cell."""
    contract = FLOW_CONTRACTS[service][subscriber]
    return contract.relative_priority if contract is not None else None
