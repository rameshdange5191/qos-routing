/*
 * Copyright © 2026 Ramesh Dange and others.  All rights reserved.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v1.0 which accompanies this distribution,
 * and is available at http://www.eclipse.org/legal/epl-v10.html
 */

package com.rames.qosrouting;

import java.math.BigInteger;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.opendaylight.mdsal.binding.api.DataBroker;
import org.opendaylight.mdsal.common.api.LogicalDatastoreType;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.Nodes;
import org.opendaylight.yang.gen.v1.urn.opendaylight.port.statistics.rev131214
        .FlowCapableNodeConnectorStatisticsData;
import org.opendaylight.yangtools.binding.DataObjectIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class TelemetryCollector implements AutoCloseable {
    private static final Logger LOG =
            LoggerFactory.getLogger(TelemetryCollector.class);

    private final DataBroker dataBroker;

    // Actual configured capacity of each monitored port, in Mbps.
    private final Map<String, Double> capacitiesMbps;

    private final Map<String, CounterSample> previous = new HashMap<>();
    private final Map<String, PortMeasurement> latest =
            new ConcurrentHashMap<>();

    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(task -> {
                final var thread = new Thread(task, "qos-telemetry");
                thread.setDaemon(true);
                return thread;
            });

    private boolean started;

    private record CounterSample(
            long durationNs,
            BigInteger txBytes,
            BigInteger rxBytes) {
    }

    public record PortMeasurement(
            long observedAtMillis,
            String portId,
            double intervalSeconds,
            double txMbps,
            double rxMbps,
            double txUtilizationPercent,
            double rxUtilizationPercent) {
    }

    public TelemetryCollector(
            final DataBroker dataBroker,
            final Map<String, Double> capacitiesMbps) {
        this.dataBroker = Objects.requireNonNull(dataBroker);
        this.capacitiesMbps = Map.copyOf(capacitiesMbps);

        for (var capacity : this.capacitiesMbps.values()) {
            if (!Double.isFinite(capacity) || capacity <= 0) {
                throw new IllegalArgumentException(
                        "Port capacities must be finite and positive");
            }
        }
    }

    public synchronized void start() {
        if (started) {
            return;
        }
        started = true;

        // Check for updates every second. This does not change how
        // frequently OpenFlowPlugin polls the switches.
        executor.scheduleWithFixedDelay(
                this::collect, 0, 1, TimeUnit.SECONDS);

        LOG.info("TelemetryCollector: monitoring {} ports",
                capacitiesMbps.size());
    }

    private void collect() {
        try (var transaction = dataBroker.newReadOnlyTransaction()) {
            final var path = DataObjectIdentifier.builder(Nodes.class)
                    .build();

            final var result = transaction.read(
                    LogicalDatastoreType.OPERATIONAL, path)
                    .get(5, TimeUnit.SECONDS);

            final var seen = new HashSet<String>();

            if (result.isPresent()) {
                for (var node : result.orElseThrow().nonnullNode().values()) {
                    for (var port : node.nonnullNodeConnector().values()) {
                        final String portId = port.getId().getValue();
                        final double capacity = capacitiesMbps.getOrDefault(portId, 100.0);

                        final var augmentation = port.augmentation(
                                FlowCapableNodeConnectorStatisticsData.class);

                        if (augmentation == null) {
                            continue;
                        }

                        final var statistics =
                                augmentation.getFlowCapableNodeConnectorStatistics();

                        if (statistics == null
                                || statistics.getBytes() == null
                                || statistics.getDuration() == null) {
                            continue;
                        }

                        final var bytes = statistics.getBytes();
                        final var duration = statistics.getDuration();

                        if (bytes.getTransmitted() == null
                                || bytes.getReceived() == null
                                || duration.getSecond() == null
                                || duration.getNanosecond() == null) {
                            continue;
                        }

                        seen.add(portId);

                        final long durationNs =
                                duration.getSecond().getValue().longValue()
                                        * 1_000_000_000L
                                + duration.getNanosecond().getValue().longValue();

                        final var current = new CounterSample(
                                durationNs,
                                bytes.getTransmitted().toJava(),
                                bytes.getReceived().toJava());

                        update(portId, capacity, current);
                    }
                }
            }

            // Discard measurements for ports no longer present.
            previous.keySet().retainAll(seen);
            latest.keySet().retainAll(seen);

        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } catch (Exception exception) {
            LOG.warn("TelemetryCollector: collection failed", exception);
        }
    }

    private void update(
            final String portId,
            final double capacityMbps,
            final CounterSample current) {
        final var before = previous.get(portId);

        // The datastore still contains the same switch sample.
        if (before != null
                && current.durationNs() == before.durationNs()) {
            return;
        }

        previous.put(portId, current);

        // First observation establishes the baseline.
        if (before == null) {
            return;
        }

        final long elapsedNs =
                current.durationNs() - before.durationNs();

        final var txDelta =
                current.txBytes().subtract(before.txBytes());
        final var rxDelta =
                current.rxBytes().subtract(before.rxBytes());

        // Port restarted, or counters reset. Establish a new baseline.
        if (elapsedNs <= 0
                || txDelta.signum() < 0
                || rxDelta.signum() < 0) {
            latest.remove(portId);
            return;
        }

        final double seconds = elapsedNs / 1_000_000_000.0;
        final double txMbps =
                txDelta.doubleValue() * 8.0 / seconds / 1_000_000.0;
        final double rxMbps =
                rxDelta.doubleValue() * 8.0 / seconds / 1_000_000.0;

        final var measurement = new PortMeasurement(
                System.currentTimeMillis(),
                portId,
                seconds,
                txMbps,
                rxMbps,
                100.0 * txMbps / capacityMbps,
                100.0 * rxMbps / capacityMbps);

        latest.put(portId, measurement);
        LOG.info("TelemetryCollector: {}", measurement);
    }

    public Map<String, PortMeasurement> getLatestMeasurements() {
        return Map.copyOf(latest);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}