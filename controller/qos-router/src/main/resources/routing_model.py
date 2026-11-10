def _flow_key(key):
    if isinstance(key, tuple):
        return key
    return (
        int(key.subscriber()),
        str(key.service()),
        str(key.source()),
        str(key.destination()),
    )


def _link_key(key):
    if isinstance(key, tuple):
        return key
    return str(key.source()), str(key.destination())



class RoutingModel:
    def __init__(self, measurements, available_bandwidth):
        self.measurements = {
            _flow_key(key): float(rate) for key, rate in measurements.items()
        }
        self.available_bandwidth = {
            _link_key(key): float(rate) for key, rate in available_bandwidth.items()
        }

    def counts(self):
        return f"flows={len(self.measurements)}, links={len(self.available_bandwidth)}, flowsType={type(self.measurements)} linksType={type(self.available_bandwidth)}"
    