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
import org.opendaylight.yangtools.binding.DataObjectIdentifier;
import org.opendaylight.yangtools.yang.common.Uint8;
import org.opendaylight.yangtools.yang.common.Uint16;
import org.opendaylight.yangtools.yang.common.Uint32;
import org.opendaylight.yangtools.yang.common.Uint64;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class RightForwarder implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(RightForwarder.class);
    private static final Uint8 TABLE_ID = Uint8.ZERO;
    private static final Uint16 PRIORITY = Uint16.valueOf(1000);
    private static final FlowId FLOW_ID = new FlowId("qos-right-ipv4");
    private static final FlowCookie COOKIE = new FlowCookie(Uint64.valueOf(0x9001L));
    
    private static final Uint16 HOST_PRIORITY = Uint16.valueOf(2000);
    private static final FlowId HOST_FLOW_ID = new FlowId("qos-local-host-ipv4");
    private static final FlowCookie HOST_COOKIE = new FlowCookie(Uint64.valueOf(0x9002L));
    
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

    private final DataBroker dataBroker;
    private TelemetryCollector telemetry;



    public RightForwarder(final DataBroker dataBroker) {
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
            LOG.info("RightForwarder: configuring {} IPv4 -> port {}", entry.getKey(), outputPort);
            final String hostDestination = HOST_DESTINATIONS.get(entry.getKey());

            if (hostDestination != null) {
            final var hostFlow = buildFlow(
                    1, HOST_FLOW_ID, HOST_PRIORITY, HOST_COOKIE, hostDestination);

            final var hostFlowPath = tablePath.toBuilder()
                    .child(Flow.class, hostFlow.key())
                    .build();

            transaction.put(
                    LogicalDatastoreType.CONFIGURATION, hostFlowPath, hostFlow);

            LOG.info("RightForwarder: configuring {} IPv4 destination {} -> host port 1",
                    entry.getKey(), hostDestination);
            }


        }
        Futures.addCallback(
            transaction.commit(),
            new FutureCallback<CommitInfo>() {
                @Override 
                public void onSuccess(final CommitInfo result) {
                    LOG.info("RightForwarder: committed {} rules to configuration", RIGHT_PORTS.size());
                }
                @Override
                public void onFailure(final Throwable failure) {
                    LOG.error("RightForwarder: could not commit following rules", failure);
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
        
        final var matchBuilder = new MatchBuilder()
                .setEthernetMatch(new EthernetMatchBuilder()
                        .setEthernetType(new EthernetTypeBuilder()
                                .setType(new EtherType(Uint32.valueOf(0x0800)))
                                .build())
                        .build());

        if (destinationPrefix != null) {
            matchBuilder.setLayer3Match(new Ipv4MatchBuilder()
                    .setIpv4Destination(new Ipv4Prefix(destinationPrefix))
                    .build());
        }

        final var match = matchBuilder.build();

        final var outputAction = new ActionBuilder()
                .setOrder(0)
                .setAction(new OutputActionCaseBuilder()
                        .setOutputAction(new OutputActionBuilder()
                                .setOutputNodeConnector(new Uri(Integer.toString(outputPort)))
                                .setMaxLength(Uint16.valueOf(65535))
                                .build())
                        .build())
                .build();
        final var instruction = new InstructionBuilder()
                .setOrder(0)
                .setInstruction(new ApplyActionsCaseBuilder()
                        .setApplyActions(new ApplyActionsBuilder()
                                .setAction(Map.of(outputAction.key(), outputAction))
                                .build())
                        .build())
                .build();
        return new FlowBuilder()
                .setId(flowId)
                .setFlowName(destinationPrefix == null ? "RightForwarder IPv4" : "RightForwarder local host IPv4")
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
        LOG.info("RightForwarder: telemetry stopped");
    }
}