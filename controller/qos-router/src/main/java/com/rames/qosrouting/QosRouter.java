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

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.opendaylight.mdsal.binding.api.WriteTransaction;
import org.opendaylight.mdsal.binding.api.DataBroker;
import org.opendaylight.mdsal.common.api.CommitInfo;
import org.opendaylight.mdsal.common.api.LogicalDatastoreType;
import org.opendaylight.yang.gen.v1.urn.ietf.params.xml.ns.yang.ietf.inet.types.rev130715.Ipv4Prefix;
import org.opendaylight.yang.gen.v1.urn.ietf.params.xml.ns.yang.ietf.inet.types.rev130715.Uri;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.OutputActionCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.output.action._case.OutputActionBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.list.ActionBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.FlowCapableNode;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.FlowId;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.tables.Table;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.tables.TableBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.tables.TableKey;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.tables.table.Flow;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.inventory.rev130819.tables.table.FlowBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.FlowCookie;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.FlowModFlags;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.flow.InstructionsBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.flow.MatchBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.ApplyActionsCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.apply.actions._case.ApplyActionsBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.list.InstructionBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.NodeId;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.Nodes;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.nodes.Node;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.nodes.NodeBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.nodes.NodeKey;
import org.opendaylight.yang.gen.v1.urn.opendaylight.l2.types.rev130827.EtherType;
import org.opendaylight.yang.gen.v1.urn.opendaylight.model.match.types.rev131026.ethernet.match.fields.EthernetTypeBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.model.match.types.rev131026.match.EthernetMatchBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.model.match.types.rev131026.match.layer._3.match.Ipv4MatchBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.PushMplsActionCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.push.mpls.action._case.PushMplsActionBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.SetFieldCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.set.field._case.SetFieldBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.model.match.types.rev131026.match.ProtocolMatchFieldsBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.GoToTableCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.flow.types.rev131026.instruction.instruction.go.to.table._case.GoToTableBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.inventory.rev130819.NodeConnectorId;
import org.opendaylight.yang.gen.v1.urn.ietf.params.xml.ns.yang.ietf.yang.types.rev130715.MacAddress;
import org.opendaylight.yang.gen.v1.urn.opendaylight.model.match.types.rev131026.ethernet.match.fields.EthernetDestinationBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.PopMplsActionCaseBuilder;
import org.opendaylight.yang.gen.v1.urn.opendaylight.action.types.rev131112.action.action.pop.mpls.action._case.PopMplsActionBuilder;
import org.opendaylight.yangtools.binding.DataObjectIdentifier;
import org.opendaylight.yangtools.yang.common.Uint8;
import org.opendaylight.yangtools.yang.common.Uint16;
import org.opendaylight.yangtools.yang.common.Uint32;
import org.opendaylight.yangtools.yang.common.Uint64;
import org.opendaylight.mdsal.binding.api.WriteTransaction;


import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class QosRouter implements AutoCloseable {
    private final DataBroker dataBroker;
    private TelemetryCollector telemetry;

    private static final Logger LOG = LoggerFactory.getLogger(QosRouter.class);
    private static final Uint8 TABLE_ID = Uint8.valueOf(1);
    private static final Uint16 PRIORITY = Uint16.valueOf(1000);
    private static final FlowId FLOW_ID = new FlowId("qos-right-ipv4");
    private static final FlowCookie COOKIE = new FlowCookie(Uint64.valueOf(0x9001L));
    
    private static final Uint16 HOST_PRIORITY = Uint16.valueOf(2000);
    private static final FlowId HOST_FLOW_ID = new FlowId("qos-local-host-ipv4");
    private static final FlowCookie HOST_COOKIE = new FlowCookie(Uint64.valueOf(0x9002L));

    private static final long DELTA_M_MS = 1000;
    private static final int STATE_COUNT = 16;
    private static final int LABEL_BASE = 1000;

    private static final Uint8 MPLS_FORWARD_TABLE = Uint8.ZERO;
    private static final Uint16 MPLS_PRIORITY = Uint16.valueOf(1500);
    private static final FlowId MARKING_FLOW_ID = new FlowId("qos-mpls-ingress-marker");
    private static final FlowCookie MPLS_COOKIE = new FlowCookie(Uint64.valueOf(0x9003L));
    private final ScheduledExecutorService markingTimer =
            Executors.newSingleThreadScheduledExecutor(r -> {
                final var thread = new Thread(r, "qos-mpls-state");
                thread.setDaemon(true);
                return thread;
            });
    private ScheduledFuture<?> markingTask;
    private int markingState = 0;
    
    private static final Map<String, Integer> RIGHT_PORTS = Map.of(
            "openflow:1", 2, // openflow:2
            "openflow:2", 3, // openflow:4
            "openflow:3", 4, // openflow:7
            "openflow:4", 3, // openflow:6
            "openflow:5", 2, // openflow:3
            "openflow:6", 3, // openflow:5
            "openflow:7", 1  // openflow:1
    );

    private static final Map<String, String> HOST_DESTINATIONS = Map.of(
            "openflow:1", "10.0.0.1/32",
            "openflow:2", "10.0.0.2/32",
            "openflow:3", "10.0.0.3/32",
            "openflow:4", "10.0.0.4/32",
            "openflow:5", "10.0.0.5/32",
            "openflow:6", "10.0.0.6/32"
    );

    private static final Map<String, String> HOST_MAC_MAP = Map.of(
            "openflow:1", "00:00:00:00:00:01",
            "openflow:2", "00:00:00:00:00:02",
            "openflow:3", "00:00:00:00:00:03",
            "openflow:4", "00:00:00:00:00:04",
            "openflow:5", "00:00:00:00:00:05",
            "openflow:6", "00:00:00:00:00:06"
    );

    private synchronized void startMplsCounter() {
        final var transaction = dataBroker.newReadWriteTransaction();
        final var goToRouting = new InstructionBuilder()
                .setOrder(1)
                .setInstruction(new GoToTableCaseBuilder()
                        .setGoToTable(new GoToTableBuilder()
                                .setTableId(Uint8.valueOf(1))
                                .build())
                        .build())
                .build();

        final var passThrough = new FlowBuilder()
                .setId(new FlowId("qos-mpls-pass-to-routing"))
                .setTableId(MPLS_FORWARD_TABLE) 
                .setPriority(Uint16.valueOf(1000))
                .setCookie(MPLS_COOKIE)
                .setIdleTimeout(Uint16.ZERO)
                .setHardTimeout(Uint16.ZERO)
                .setMatch(new MatchBuilder()
                        .setEthernetMatch(new EthernetMatchBuilder()
                                .setEthernetType(new EthernetTypeBuilder()
                                        .setType(new EtherType(Uint32.valueOf(0x8847)))
                                        .build())
                                .build())
                        .build())
                .setInstructions(new InstructionsBuilder()
                        .setInstruction(Map.of(goToRouting.key(), goToRouting))
                        .build())
                .build();

        for (final String nodeName: RIGHT_PORTS.keySet()) {
            final var tablePath = DataObjectIdentifier.builder(Nodes.class)
                    .child(Node.class, new NodeKey(new NodeId(nodeName)))
                    .augmentation(FlowCapableNode.class)
                    .child(Table.class, new TableKey(MPLS_FORWARD_TABLE))
                    .build();

            transaction.merge(LogicalDatastoreType.CONFIGURATION, tablePath, new TableBuilder().setId(MPLS_FORWARD_TABLE).build());
            transaction.put(LogicalDatastoreType.CONFIGURATION, tablePath.toBuilder().child(Flow.class, passThrough.key()).build(), passThrough);
        }

        Futures.addCallback(
                transaction.commit(),
                new FutureCallback<CommitInfo>() {
                    @Override
                    public void onSuccess(final CommitInfo result) {
                        synchronized (QosRouter.this) {
                            if (markingTask != null || markingTimer.isShutdown()) {
                                return;
                            }
                            markingTask = markingTimer.scheduleAtFixedRate(QosRouter.this::advanceMplsState, 0, DELTA_M_MS, TimeUnit.MILLISECONDS);
                        }
                        LOG.info("QosRouter: MPLS pass-through rules committed; counter started");
                    }
                    @Override
                    public void onFailure(final Throwable failure) {
                        LOG.error("QosRouter: MPLS pass-through commit failed", failure);
                    }
                },
                MoreExecutors.directExecutor());
    }

    private void advanceMplsState() {
        try {
            markingState = (markingState + 1) % STATE_COUNT;
            final int state = markingState;
            final var transaction = dataBroker.newWriteOnlyTransaction();

            // Only switches with attached hosts need an ingress marker.
            for (final String nodeName : HOST_DESTINATIONS.keySet()) {
                stampHostPackets(transaction, nodeName, state);
            }

            Futures.addCallback(
                    transaction.commit(),
                    new FutureCallback<CommitInfo>() {
                        @Override
                        public void onSuccess(final CommitInfo result) {
                            LOG.info("QosRouter: committed marking state {}, label {}", state, LABEL_BASE + state);
                        }
                        @Override
                        public void onFailure(final Throwable failure) {
                            LOG.error("QosRouter: marking state {} commit failed: {}", state, failure.toString(), failure);
                        }
                    },
                    MoreExecutors.directExecutor());
        } catch (RuntimeException failure) {
            // Keep subsequent timer ticks running if this update fails.
            LOG.error("QosRouter: MPLS state update failed", failure);
        }
    }

    private static void stampHostPackets(final WriteTransaction transaction, final String nodeName, final int state) {
        final var pushMpls = new ActionBuilder()
                .setOrder(0)
                .setAction(new PushMplsActionCaseBuilder()
                        .setPushMplsAction(new PushMplsActionBuilder()
                                .setEthernetType(Uint16.valueOf(0x8847))
                                .build())
                        .build())
                .build();

        final var setLabel = new ActionBuilder()
                .setOrder(1)
                .setAction(new SetFieldCaseBuilder()
                        .setSetField(new SetFieldBuilder()
                                .setProtocolMatchFields(new ProtocolMatchFieldsBuilder()
                                        .setMplsLabel(Uint32.valueOf(LABEL_BASE + state))
                                        .build())
                                .build())
                        .build())
                .build();

        final var stamp = new InstructionBuilder()
                .setOrder(0)
                .setInstruction(new ApplyActionsCaseBuilder()
                        .setApplyActions(new ApplyActionsBuilder()
                                .setAction(Map.of(
                                        pushMpls.key(), pushMpls,
                                        setLabel.key(), setLabel))
                                .build())
                        .build())
                .build();

        final var goToRouting = new InstructionBuilder()
                .setOrder(1)
                .setInstruction(new GoToTableCaseBuilder()
                        .setGoToTable(new GoToTableBuilder()
                                .setTableId(Uint8.valueOf(1))
                                .build())
                        .build())
                .build();

        final var flow = new FlowBuilder()
                .setId(MARKING_FLOW_ID)
                .setTableId(MPLS_FORWARD_TABLE) 
                .setPriority(MPLS_PRIORITY)
                .setCookie(MPLS_COOKIE)
                .setIdleTimeout(Uint16.ZERO)
                .setHardTimeout(Uint16.ZERO)
                .setMatch(new MatchBuilder()
                        .setInPort(new NodeConnectorId(nodeName + ":1"))
                        .setEthernetMatch(new EthernetMatchBuilder()
                                .setEthernetType(new EthernetTypeBuilder()
                                        .setType(new EtherType(Uint32.valueOf(0x0800)))
                                        .build())
                                .build())
                        .build())
                .setInstructions(new InstructionsBuilder()
                        .setInstruction(Map.of(
                                            stamp.key(), stamp,
                                            goToRouting.key(), goToRouting))
                        .build())
                .build();

        final var tablePath = DataObjectIdentifier.builder(Nodes.class)
                .child(Node.class, new NodeKey(new NodeId(nodeName)))
                .augmentation(FlowCapableNode.class)
                .child(Table.class, new TableKey(MPLS_FORWARD_TABLE))
                .build();

        transaction.merge(LogicalDatastoreType.CONFIGURATION, tablePath, new TableBuilder().setId(MPLS_FORWARD_TABLE).build());
        transaction.put(LogicalDatastoreType.CONFIGURATION, tablePath.toBuilder().child(Flow.class, flow.key()).build(), flow);
    }
    

    public QosRouter(final DataBroker dataBroker) {
        this.dataBroker = Objects.requireNonNull(dataBroker);
        this.telemetry = new TelemetryCollector(dataBroker, Map.of(
                "openflow:1:2", 100.0,
                "openflow:2:3", 100.0,
                "openflow:3:4", 100.0,
                "openflow:4:3", 100.0,
                "openflow:5:2", 100.0,
                "openflow:6:3", 100.0,
                "openflow:7:1", 100.0
        ));

        this.telemetry.start();
        startMplsCounter();
    }

    public void start() {
        final var transaction = dataBroker.newReadWriteTransaction();

        for (var entry : RIGHT_PORTS.entrySet()) {
            final var nodeId = new NodeId(entry.getKey());
            final int outputPort = entry.getValue();
            final var flow = buildFlow(outputPort, FLOW_ID, PRIORITY, COOKIE, null);
            final var nodePath = DataObjectIdentifier.builder(Nodes.class)
                    .child(Node.class, new NodeKey(nodeId))
                    .build();
            final var tablePath = nodePath.toBuilder().augmentation(FlowCapableNode.class)
                    .child(Table.class, new TableKey(TABLE_ID))
                    .build();
            final var flowPath = tablePath.toBuilder().child(Flow.class, flow.key())
                    .build();
            transaction.merge(LogicalDatastoreType.CONFIGURATION, nodePath, new NodeBuilder().setId(nodeId).build());
            transaction.merge(LogicalDatastoreType.CONFIGURATION, tablePath, new TableBuilder().setId(TABLE_ID).build());
            transaction.put(LogicalDatastoreType.CONFIGURATION, flowPath, flow);
            LOG.info("QosRouter: configuring {} IPv4 -> port {}", entry.getKey(), outputPort);
            final String hostMac = HOST_MAC_MAP.get(entry.getKey());

            if (hostMac != null) {
                final var hostFlow = buildFlow(
                        1, HOST_FLOW_ID, HOST_PRIORITY, HOST_COOKIE, hostMac);

                final var hostFlowPath = tablePath.toBuilder()
                        .child(Flow.class, hostFlow.key())
                        .build();

                transaction.put(
                        LogicalDatastoreType.CONFIGURATION, hostFlowPath, hostFlow);

                LOG.info("QosRouter: configuring {} Mac destination {} -> host port 1",
                        entry.getKey(), hostMac);
            }


        }
        Futures.addCallback(
            transaction.commit(),
            new FutureCallback<CommitInfo>() {
                @Override 
                public void onSuccess(final CommitInfo result) {
                    LOG.info("QosRouter: committed {} rules to configuration", RIGHT_PORTS.size());
                }
                @Override
                public void onFailure(final Throwable failure) {
                    LOG.error("QosRouter: could not commit following rules", failure);
                }
            },
            MoreExecutors.directExecutor()
        );
    }

    private static Flow buildFlow(final int outputPort, 
        final FlowId flowId,
        final Uint16 priority,
        final FlowCookie cookie,
        final String destinationPrefix) {
        
        final var ethernetMatch = new EthernetMatchBuilder()
                .setEthernetType(new EthernetTypeBuilder()
                        .setType(new EtherType(Uint32.valueOf(0x8847)))
                        .build());

        if (destinationPrefix != null) {
            ethernetMatch.setEthernetDestination(
                    new EthernetDestinationBuilder()
                            .setAddress(new MacAddress(destinationPrefix))
                            .build());
        }

        final var match = new MatchBuilder().setEthernetMatch(ethernetMatch.build()).build();

        final var outputAction = new ActionBuilder()
                .setOrder(destinationPrefix == null ? 0 : 1)
                .setAction(new OutputActionCaseBuilder()
                        .setOutputAction(new OutputActionBuilder()
                                .setOutputNodeConnector(new Uri(Integer.toString(outputPort)))
                                .setMaxLength(Uint16.valueOf(65535))
                                .build())
                        .build())
                .build();

        final var applyActions = new ApplyActionsBuilder();
        if (destinationPrefix != null) {
            final var popMpls = new ActionBuilder()
                    .setOrder(0)
                    .setAction(new PopMplsActionCaseBuilder()
                            .setPopMplsAction(new PopMplsActionBuilder()
                                    .setEthernetType(Uint16.valueOf(0x0800))
                                    .build())
                            .build())
                    .build();

            applyActions.setAction(Map.of(
                    popMpls.key(), popMpls,
                    outputAction.key(), outputAction));
        } else {
            applyActions.setAction(Map.of(
                    outputAction.key(), outputAction));
        }

        final var instruction = new InstructionBuilder()
                .setOrder(0)
                .setInstruction(new ApplyActionsCaseBuilder().setApplyActions(applyActions.build()).build())
                .build();
        return new FlowBuilder()
                .setId(flowId)
                .setFlowName(destinationPrefix == null ? "QosRouter IPv4" : "QosRouter local host IPv4")
                .setTableId(TABLE_ID)
                .setPriority(priority)
                .setCookie(cookie)
                .setIdleTimeout(Uint16.ZERO)
                .setHardTimeout(Uint16.ZERO)
                .setBufferId(Uint32.valueOf(0xffffffffL))
                .setFlags(new FlowModFlags(false, false, false, false, false))
                .setMatch(match)
                .setInstructions(new InstructionsBuilder().setInstruction(Map.of(instruction.key(), instruction)).build())
                .build();
    }

    @Override
    public void close() {
        telemetry.close();
        markingTimer.shutdownNow();
        LOG.info("QosRouter: marking timer and telemetry stopped");
    }
}