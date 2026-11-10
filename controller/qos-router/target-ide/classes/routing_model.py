class RoutingModel:
    def __init__(self, measurements, available_bandwidth):
        self.measurements = measurements
        self.available_bandwidth = available_bandwidth

    def counts(self):
        return f"flows={len(self.measurements)}, links={len(self.available_bandwidth)}"