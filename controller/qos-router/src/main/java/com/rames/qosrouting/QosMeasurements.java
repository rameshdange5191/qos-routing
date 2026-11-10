/*
 * Copyright © 2026 Ramesh Dange and others.  All rights reserved.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v1.0 which accompanies this distribution,
 * and is available at http://www.eclipse.org/legal/epl-v10.html
 */

package com.rames.qosrouting;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.MoreExecutors;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.List;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator.LeapableGenerator;
import java.util.regex.Pattern;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;


import org.opendaylight.mdsal.binding.api.DataBroker;
import org.opendaylight.mdsal.common.api.CommitInfo;
import org.opendaylight.mdsal.binding.api.NotificationService;
import org.opendaylight.mdsal.common.api.LogicalDatastoreType;

import org.opendaylight.yang.gen.v1.urn.ietf.params.xml.ns.yang.ietf.inet.types.rev130715.Uri;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.OutputActionCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.output.action._case.OutputActionBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.list.ActionBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.*;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.tables.*;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.tables.table.*;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.FlowCookie;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.flow.*;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.ApplyActionsCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.GoToTableCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.apply.actions._case.ApplyActionsBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.go.to.table._case.GoToTableBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.list.InstructionBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.Nodes;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.NodeId;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.NodeConnectorId;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.node.NodeConnector;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.nodes.Node;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.nodes.NodeKey;
import org.opendaylight.yang.gen.v1.urn.opendaylight.l2.types.rev130827.EtherType;
import org.opendaylight.yang.gen.v1.urn.opendaylight.model.match.types.rev131026.ethernet.match.fields.EthernetTypeBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.model.match.types.rev131026.match.EthernetMatchBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.packet.service.rev130709.PacketReceived;

import org.opendaylight.yangtools.binding.DataObjectIdentifier;
import org.opendaylight.yangtools.concepts.Registration;
import org.opendaylight.yangtools.yang.common.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public final class QosMeasurements implements AutoCloseable {
    public record FlowKey(
        int subscriber,
        String service,
        String source,
        String destination
    ) {}

    public static final class FlowValue {
        long count;
        long bytes;
        double f_k;

        @Override
        public String toString() {
            return "{count=" + count + ", bytes=" + bytes + ", f_k=" + f_k + "}";
        }
    }

    public record Link(
        String source,
        String destination
    ) {}

    private long linkWindowStartNs;

    private static final Pattern QOS_HEADER = Pattern.compile("^QOS1 service=([A-G]) subscriber=([1-9][0-9]*) flow=([1-9][0-9]*)$");
    private final Map<FlowKey, FlowValue> measurements = new ConcurrentHashMap<>();
    private static final Logger LOG = LoggerFactory.getLogger(QosMeasurements.class);
    private final Object measurementLock = new Object();
    private static final ArrayList<String> NODES = new ArrayList<>(List.of(
            "openflow:1",
            "openflow:2",
            "openflow:3",
            "openflow:4",
            "openflow:5",
            "openflow:6"
    ));

    private static final class MplsCount {
        final double capacityMbps;
        double b_ij;
        final long[] startBytes = new long[16];
        long startOtherBytes;
        final long[] packets = new long[16];
        final long[] bytes = new long[16];

        // Unlabelled traffic or labels outside our sixteen states.
        long otherPackets;
        long otherBytes;

        MplsCount(double capacityMbps) {
            this.capacityMbps = capacityMbps;
            this.b_ij = capacityMbps;
        }

        @Override
        public String toString() {
            return "{b_ij=" + b_ij
                    + ", packets=" + java.util.Arrays.toString(packets)
                    + ", bytes=" + java.util.Arrays.toString(bytes)
                    + ", otherPackets=" + otherPackets
                    + ", otherBytes=" + otherBytes
                    + "}";
        }
    }

    private static final Map<String, Link> ingressLinks = Map.ofEntries(
            Map.entry("openflow:1:2", new Link("openflow:2", "openflow:1")),
            Map.entry("openflow:1:3", new Link("openflow:3", "openflow:1")),
            Map.entry("openflow:1:4", new Link("openflow:7", "openflow:1")),

            Map.entry("openflow:2:2", new Link("openflow:1", "openflow:2")),
            Map.entry("openflow:2:3", new Link("openflow:4", "openflow:2")),

            Map.entry("openflow:3:2", new Link("openflow:1", "openflow:3")),
            Map.entry("openflow:3:3", new Link("openflow:5", "openflow:3")),
            Map.entry("openflow:3:4", new Link("openflow:7", "openflow:3")),

            Map.entry("openflow:4:2", new Link("openflow:2", "openflow:4")),
            Map.entry("openflow:4:3", new Link("openflow:6", "openflow:4")),
            Map.entry("openflow:4:4", new Link("openflow:7", "openflow:4")),

            Map.entry("openflow:5:2", new Link("openflow:3", "openflow:5")),
            Map.entry("openflow:5:3", new Link("openflow:6", "openflow:5")),

            Map.entry("openflow:6:2", new Link("openflow:4", "openflow:6")),
            Map.entry("openflow:6:3", new Link("openflow:5", "openflow:6")),
            Map.entry("openflow:6:4", new Link("openflow:7", "openflow:6")),

            Map.entry("openflow:7:1", new Link("openflow:1", "openflow:7")),
            Map.entry("openflow:7:2", new Link("openflow:3", "openflow:7")),
            Map.entry("openflow:7:3", new Link("openflow:4", "openflow:7")),
            Map.entry("openflow:7:4", new Link("openflow:6", "openflow:7"))
    );

    private final Map<Link, MplsCount> availableBandwith =
            new ConcurrentHashMap<>(Map.ofEntries(
                    Map.entry(new Link("openflow:1", "openflow:2"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:1", "openflow:3"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:2", "openflow:4"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:3", "openflow:5"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:4", "openflow:6"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:5", "openflow:6"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:1", "openflow:7"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:3", "openflow:7"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:4", "openflow:7"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:6", "openflow:7"), new MplsCount(100.0)),

                    Map.entry(new Link("openflow:2", "openflow:1"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:3", "openflow:1"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:4", "openflow:2"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:5", "openflow:3"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:6", "openflow:4"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:6", "openflow:5"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:7", "openflow:1"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:7", "openflow:3"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:7", "openflow:4"), new MplsCount(100.0)),
                    Map.entry(new Link("openflow:7", "openflow:6"), new MplsCount(100.0))
            ));

    // The switch and ingress port to inspect.
    private static final int PORT = 1;

    private static final Uint8 TABLE = Uint8.ZERO;
    private static final FlowCookie COOKIE = new FlowCookie(Uint64.valueOf(0x9201));

    private final DataBroker broker;
    private final NotificationService notifications;
    private Registration listener;
    private SflowReceiver sflow;

    private static final long DM_NS = TimeUnit.MILLISECONDS.toNanos(200);

    private static final long DELTA_M_NS = TimeUnit.SECONDS.toNanos(1);
    
    private volatile long window = 0;

    private static final long DM_MS = 200;
    private static final long DELTA_M_MS = 1000;

    private volatile boolean measurementEnabled = true;

    private final ScheduledExecutorService measurementController = Executors.newSingleThreadScheduledExecutor(worker -> new Thread(() -> {
        try {
            worker.run();
        } finally {
            RoutingModel.closeInterpreter();
        }
    }, "qos-measurements"));

    private static int innerApplicationBytes(
            byte[] b, int ip, int limit) {

        if (ip < 0 || ip + 20 > limit
                || (b[ip] & 0xf0) != 0x40) {
            return -1;
        }

        int ihl = (b[ip] & 15) * 4;
        int total = u16(b, ip + 2);

        if (ihl < 20 || total < ihl || ip + total > limit
                || (u16(b, ip + 6) & 0x3fff) != 0) {
            return -1;
        }

        int transport = ip + ihl;
        int end = ip + total;
        int protocol = b[ip + 9] & 255;

        if (protocol == 17 && transport + 8 <= end) {
            int length = u16(b, transport + 4);
            return length >= 8 && transport + length <= end
                    ? length - 8 : -1;
        }

        if (protocol == 6 && transport + 20 <= end) {
            int length = ((b[transport + 12] & 255) >>> 4) * 4;
            return length >= 20 && transport + length <= end
                    ? end - transport - length : -1;
        }

        return -1;
    }

    private void readSflow(SflowReceiver.Sample sample) {
        // LOG.info("sFlow received a sample");
        Link link = ingressLinks.get(sample.ingressPort());

        if (link == null) {
            return;
        }

        synchronized (measurementLock) {
            MplsCount value = availableBandwith.get(link);

            if (value == null) {
                // LOG.info("sFlow value null for: {}", sample.ingressPort());
                return;
            }

            int state = sample.label() - QosRouter.LABEL_BASE;

            if (state >= 0 && state < 16) {
                value.packets[state]++;
                value.bytes[state] += sample.bytes();
            } else {
                value.otherPackets++;
                value.otherBytes += sample.bytes();
            }
        }
    }

    private void beginLinkWindow() {
        availableBandwith.values().forEach(value -> {
            System.arraycopy(value.bytes, 0, value.startBytes, 0, 16);
            value.startOtherBytes = value.otherBytes;
        });

        linkWindowStartNs = System.nanoTime();
    }

    private void finishLinkWindow(int currentState) {
        double elapsedSeconds = (System.nanoTime() - linkWindowStartNs) / 1_000_000_000.0;

        availableBandwith.forEach((link, value) -> {
            long backgroundBytes = value.otherBytes - value.startOtherBytes;

            for (int state = 0; state < 16; state++) {
                if (state != currentState) {
                    backgroundBytes += value.bytes[state] - value.startBytes[state];
                }
            }

            double backgroundMbps = backgroundBytes * 8.0 / elapsedSeconds / 1_000_000.0;

            value.b_ij = Math.max(0.0, value.capacityMbps - backgroundMbps);

            // LOG.info("QoS packet: b_ij: window={} link={} backgroundMbps={} availableMbps={}", window, link, backgroundMbps, value.b_ij);
        });
    }

    private void startMeasurementController() {
        // Turn OFF at 200 ms, 1200 ms, 2200 ms, ...
        measurementController.scheduleAtFixedRate(() -> {
                var measurementsSnapshot = new HashMap<FlowKey, Double>();
                var availableBandwidthSnapshot = new HashMap<Link, Double>();
                synchronized (measurementLock) {
                    measurementEnabled = false;
                    finishLinkWindow((int) window);
                    measurements.forEach((key, value) -> {
                        value.f_k = value.bytes * 8.0 * 1000.0 / DM_MS;
                        measurementsSnapshot.put(key, value.f_k);
                    });
                    availableBandwith.forEach((link, value) -> availableBandwidthSnapshot.put(link, value.b_ij));
                    LOG.info("QoS packet window: {}, measurementsSnapshot: {}, availableBandwidthSnapshot: {}", window, measurementsSnapshot.toString(), availableBandwidthSnapshot.toString());
                    measurements.clear();
                }
                try (var routingModel = new RoutingModel(measurementsSnapshot, availableBandwidthSnapshot)) {
                    LOG.info("QoS packet window: {}, routing model: {}", window, routingModel.counts());
                } catch (Throwable failure) {
                    var trace = new java.io.StringWriter();
                    failure.printStackTrace(new java.io.PrintWriter(trace));
                    LOG.error("Measurement OFF task failed for window " + window + "\n" + trace);
                }
            }, DM_MS, DELTA_M_MS, TimeUnit.MILLISECONDS);

        // Turn ON at 1000 ms, 2000 ms, 3000 ms, ...
        measurementController.scheduleAtFixedRate(() -> {
            measurementEnabled = true;
            window = (window + 1) % 16;
            beginLinkWindow();
            final var transaction = broker.newWriteOnlyTransaction();
            for (final String nodeName : NODES) {
                QosRouter.stampHostPackets(transaction, nodeName, (int) window);
            }
            Futures.addCallback(
                    transaction.commit(),
                    new FutureCallback<CommitInfo>() {
                        @Override
                        public void onSuccess(final CommitInfo result) {
                            LOG.info("QosRouter: committed marking state {}", QosRouter.LABEL_BASE + window);
                        }
                        @Override
                        public void onFailure(final Throwable failure) {
                            LOG.error("QosRouter: marking state {} commit failed: {}", QosRouter.LABEL_BASE + window, failure.toString(), failure);
                        }
                    },
                    MoreExecutors.directExecutor());
        }, DELTA_M_MS, DELTA_M_MS, TimeUnit.MILLISECONDS);
    }

    public QosMeasurements(DataBroker broker, NotificationService notifications) {
        this.broker = broker;
        this.notifications = notifications;
    }

    public void start() throws Exception {
        listener = notifications.registerListener(PacketReceived.class, this::readPacket, Runnable::run);
        sflow = new SflowReceiver(6343, this::readSflow);
        sflow.start();

        LOG.info("sFlow receiver listening on 127.0.0.1:6343");
        try {
            var output = new ActionBuilder()
                    .setOrder(0)
                    .setAction(new OutputActionCaseBuilder()
                            .setOutputAction(new OutputActionBuilder()
                                    .setOutputNodeConnector(new Uri("CONTROLLER"))
                                    .setMaxLength(Uint16.valueOf(65535))
                                    .build())
                            .build())
                    .build();

            var copy = new InstructionBuilder()
                    .setOrder(0)
                    .setInstruction(new ApplyActionsCaseBuilder()
                            .setApplyActions(new ApplyActionsBuilder()
                                    .setAction(Map.of(output.key(), output))
                                    .build())
                            .build())
                    .build();

            var next = new InstructionBuilder()
                    .setOrder(1)
                    .setInstruction(new GoToTableCaseBuilder()
                            .setGoToTable(new GoToTableBuilder()
                                    .setTableId(Uint8.valueOf(1))
                                    .build())
                            .build())
                    .build();

            var tx = broker.newWriteOnlyTransaction();

            for (String nodeName: NODES) {
                var flow = new FlowBuilder()
                        .setId(new FlowId("qos-packet-reader"))
                        .setTableId(TABLE)
                        .setPriority(Uint16.valueOf(50000))
                        .setCookie(COOKIE)
                        .setIdleTimeout(Uint16.ZERO)
                        .setHardTimeout(Uint16.ZERO)
                        .setMatch(new MatchBuilder()
                                .setInPort(new NodeConnectorId(nodeName + ":" + PORT))
                                .setEthernetMatch(new EthernetMatchBuilder()
                                        .setEthernetType(new EthernetTypeBuilder()
                                                .setType(new EtherType(Uint32.valueOf(0x0800)))
                                                .build())
                                        .build())
                                .build())
                        .setInstructions(new InstructionsBuilder()
                                .setInstruction(Map.of(copy.key(), copy, next.key(), next))
                                .build())
                        .build();

                var table = DataObjectIdentifier.builder(Nodes.class)
                        .child(Node.class, new NodeKey(new NodeId(nodeName)))
                        .augmentation(FlowCapableNode.class)
                        .child(Table.class, new TableKey(TABLE))
                        .build();

                tx.merge(LogicalDatastoreType.CONFIGURATION, table, new TableBuilder().setId(TABLE).build());
                tx.put(LogicalDatastoreType.CONFIGURATION, table.toBuilder().child(Flow.class, flow.key()).build(), flow);
            }
            tx.commit().get(5, TimeUnit.SECONDS);

            var txn = broker.newWriteOnlyTransaction();
            QosRouter.installPassThrough(txn);
            final var transaction = broker.newWriteOnlyTransaction();
            for (final String nodeName : NODES) {
                QosRouter.stampHostPackets(transaction, nodeName, (int) window);
            }
            transaction.commit();
            beginLinkWindow();
            startMeasurementController();
        } catch (Exception failure) {
            close();
            throw failure;
        }
    }

    private void readPacket(PacketReceived packet) {
        if (!measurementEnabled) {
            return;
        }

        if (!COOKIE.equals(packet.getFlowCookie())) {
            return;
        }



        byte[] b = packet.getPayload();
        if (b == null || b.length < 34 || u16(b, 12) != 0x0800) {
            return;
        }

        int ip = 14;
        int ihl = (b[ip] & 15) * 4;
        int total = u16(b, ip + 2);
        if ((b[ip] & 0xf0) != 0x40 || ihl < 20 || total < ihl) {
            return;
        }


        String source = address(b, ip + 12);
        String destination = address(b, ip + 16);
        String qos = "absent";

        int end = Math.min(b.length, ip + total);
        int transport = ip + ihl;
        int protocol = b[ip + 9] & 255;

        int payload = -1;
        // Application parsing below requires an unfragmented IP packet.
        if ((u16(b, ip + 6) & 0x3fff) == 0) {
            if (protocol == 17 && transport + 8 <= end) {
                int udpLength = u16(b, transport + 4);
                if (udpLength >= 8 && transport + udpLength <= end) {
                    payload = transport + 8;
                    end = transport + udpLength;
                }
            } else if (protocol == 6 && transport + 20 <= end) {
                int tcpLength = ((b[transport + 12] & 255) >>> 4) * 4;
                if (tcpLength >= 20 && transport + tcpLength <= end) {
                    payload = transport + tcpLength;
                }
            }

            if (payload >= 0) {
                String text = new String(b, payload, end - payload, StandardCharsets.US_ASCII);
                int newline = text.indexOf('\n');

                if (text.startsWith("QOS1 ") && newline >= 0) {
                    qos = text.substring(0, newline);
                }
            }
        } else {
            qos = "unavailable: IP fragment";
        }
        // String ingressPort = packet.getIngress().getValue().firstKeyOf(NodeConnector.class).getId().getValue();
        // LOG.info("QoS packet: ingressPort: {}", ingressPort);

        var matcher = QOS_HEADER.matcher(qos);
        if (!matcher.matches()) {
            return;
        }
        String service = matcher.group(1);
        int subscriber = Integer.parseInt(matcher.group(2));
        var key = new FlowKey(subscriber, service, source, destination);

        final boolean wrapped =
                protocol == 17 && u16(b, transport + 2) == 19001;

        final int payloadBytes = wrapped
                ? innerApplicationBytes(b, payload + qos.length() + 1, end)
                : end - payload;

        if (payloadBytes < 0) {
            return;
        }
        synchronized (measurementLock) {
            if (!measurementEnabled) {
                return;
            }
            measurements.compute(key, (k, value) -> {
                if (value == null) {
                    value = new FlowValue();
                }
                value.count++;
                value.bytes = value.bytes + payloadBytes;
                return value;
            });
        }
        // LOG.info("QoS packet: window={} port={} source={} destination={} header={}", window, PORT, source, destination, qos);
    }

    private static int u16(byte[] b, int offset) {
        return ((b[offset] & 255) << 8) | (b[offset + 1] & 255);
    }

    private static String address(byte[] b, int offset) {
        return (b[offset] & 255) + "." + (b[offset + 1] & 255) + "." + (b[offset + 2] & 255) + "." + (b[offset + 3] & 255);
    }

    @Override
    public void close() {
        if (listener != null) {
            listener.close();
            listener = null;
        }
        if (sflow != null) {
            sflow.close();
            sflow = null;
        }
        measurementController.shutdownNow();
        measurementEnabled = false;
    }
}