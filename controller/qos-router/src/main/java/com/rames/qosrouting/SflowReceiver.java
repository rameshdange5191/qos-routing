/*
 * Copyright © 2026 Ramesh Dange and others.  All rights reserved.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v1.0 which accompanies this distribution,
 * and is available at http://www.eclipse.org/legal/epl-v10.html
 */

package com.rames.qosrouting;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.function.Consumer;

public final class SflowReceiver implements AutoCloseable {
    public record Sample(String ingressPort, int label, long bytes) {}

    private record Port(String agent, int index) {}

    private final Map<Port, String> ports = new HashMap<>();
    private final Consumer<Sample> listener;
    private final DatagramSocket socket;
    private final Thread thread;

    private volatile long unmappedSamples;
    private volatile long malformedDatagrams;

    public SflowReceiver(int udpPort, Consumer<Sample> listener)
            throws IOException {
        this.listener = listener;
        socket = new DatagramSocket(null);

        try {
            socket.setReceiveBufferSize(4 * 1024 * 1024);
            socket.bind(new InetSocketAddress("127.0.0.1", udpPort));
        } catch (IOException failure) {
            socket.close();
            throw failure;
        }

        thread = new Thread(this::receive, "qos-sflow");
        thread.setDaemon(true);
    }

    public void start() {
        thread.start();
    }

    public long unmappedSamples() {
        return unmappedSamples;
    }

    public long malformedDatagrams() {
        return malformedDatagrams;
    }

    private void receive() {
        byte[] buffer = new byte[65535];
        var datagram = new DatagramPacket(buffer, buffer.length);

        while (!socket.isClosed()) {
            try {
                datagram.setLength(buffer.length);
                socket.receive(datagram);
                decode(ByteBuffer.wrap(buffer, 0, datagram.getLength()));
            } catch (IOException failure) {
                if (!socket.isClosed()) {
                    throw new UncheckedIOException(failure);
                }
            } catch (java.nio.BufferUnderflowException
                    | IllegalArgumentException failure) {
                malformedDatagrams++;
            }
        }
    }

    void decode(ByteBuffer data) {
        if (data.getInt() != 5) {
            return;
        }

        int addressType = data.getInt();
        int addressLength = switch (addressType) {
            case 1 -> 4;
            case 2 -> 16;
            default -> throw new IllegalArgumentException(
                    "Invalid agent address");
        };

        byte[] address = new byte[addressLength];
        data.get(address);

        String agent = HexFormat.of().formatHex(address) + ":"
                + Integer.toUnsignedString(data.getInt());

        data.getInt(); // Datagram sequence.
        data.getInt(); // Agent uptime, not a per-packet timestamp.

        int samples = data.getInt();

        for (int i = 0; i < samples; i++) {
            int type = data.getInt();
            ByteBuffer sample = block(data);

            if (type == 2 || type == 4) {
                readPortMapping(agent, sample, type == 4);
            } else if (type == 1 || type == 3) {
                readFlow(agent, sample, type == 3);
            }
        }
    }

    private void readPortMapping(
            String agent, ByteBuffer sample, boolean expanded) {
        sample.getInt(); // Sequence.

        int source = sample.getInt();
        int sourceType = expanded ? source : source >>> 24;
        int index = expanded ? sample.getInt() : source & 0x00ffffff;
        int records = sample.getInt();

        for (int i = 0; i < records; i++) {
            int type = sample.getInt();
            ByteBuffer record = block(sample);

            if (sourceType == 0 && type == 1004) {
                String node = "openflow:"
                        + Long.toUnsignedString(record.getLong());
                String port = Integer.toUnsignedString(record.getInt());

                ports.put(new Port(agent, index), node + ":" + port);
            }
        }
    }

    private void readFlow(
            String agent, ByteBuffer sample, boolean expanded) {
        sample.getInt(); // Sequence.
        sample.getInt(); // Source type/index.
        if (expanded) {
            sample.getInt();
        }

        int samplingRate = sample.getInt();
        sample.getInt(); // Sample pool.
        sample.getInt(); // Exporter's sample-drop counter.

        int inputFormat = expanded ? sample.getInt() : 0;
        int input = sample.getInt();

        if (!expanded) {
            inputFormat = input >>> 30;
            input &= 0x3fffffff;
        }

        sample.getInt(); // Output format/index.
        if (expanded) {
            sample.getInt();
        }

        int records = sample.getInt();

        // This collector expects sampling rate 1 and an interface input.
        if (samplingRate != 1 || inputFormat != 0) {
            return;
        }

        String port = ports.get(new Port(agent, input));
        if (port == null) {
            unmappedSamples++;
            return;
        }

        for (int i = 0; i < records; i++) {
            int type = sample.getInt();
            ByteBuffer record = block(sample);

            if (type == 1) {
                readHeader(port, record);
            }
        }
    }

    private void readHeader(String port, ByteBuffer record) {
        int protocol = record.getInt();
        long frameLength = Integer.toUnsignedLong(record.getInt());
        long stripped = Integer.toUnsignedLong(record.getInt());
        int headerLength = record.getInt();

        if (headerLength < 0 || headerLength > record.remaining()) {
            throw new IllegalArgumentException("Invalid header length");
        }

        if (protocol != 1 || headerLength < 14
                || frameLength < stripped) {
            return;
        }

        ByteBuffer header = record.slice();
        header.limit(headerLength);

        int etherType = Short.toUnsignedInt(header.getShort(12));
        int offset = 14;

        while (etherType == 0x8100 || etherType == 0x88a8) {
            if (offset + 4 > headerLength) {
                return;
            }
            etherType = Short.toUnsignedInt(header.getShort(offset + 2));
            offset += 4;
        }

        int label = -1; // Unlabelled traffic.

        if (etherType == 0x8847 || etherType == 0x8848) {
            if (offset + 4 > headerLength) {
                return;
            }
            label = header.getInt(offset) >>> 12;
        }

        // OVS adds a synthetic FCS to frameLength and reports stripped=4.
        listener.accept(new Sample(port, label, frameLength - stripped));
    }

    private static ByteBuffer block(ByteBuffer data) {
        int length = data.getInt();

        if (length < 0 || length > data.remaining()) {
            throw new IllegalArgumentException("Invalid record length");
        }

        int padding = (4 - (length & 3)) & 3;
        if (padding > data.remaining() - length) {
            throw new IllegalArgumentException("Missing XDR padding");
        }

        ByteBuffer result = data.slice();
        result.limit(length);
        data.position(data.position() + length + padding);
        return result;
    }

    @Override
    public void close() {
        socket.close();
    }
}