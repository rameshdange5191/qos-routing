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
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import com.rames.qosrouting.QosMeasurements.FlowKey;
import com.rames.qosrouting.QosMeasurements.Link;

import jep.SharedInterpreter;
import jep.python.InvocationHandler;
import jep.python.PyCallable;
import jep.python.PyObject;

final class RoutingModel implements AutoCloseable {
    private interface ModelApi {
        String counts();
    }

    private static final ThreadLocal<SharedInterpreter> PYTHON = new ThreadLocal<>();

    private final PyObject model;
    private final ModelApi api;

    RoutingModel(Map<FlowKey, Double> measurementsSnapshot, Map<Link, Double> availableBandwidthSnapshot) {
        try (var constructor = interpreter().getValue("RoutingModel", PyCallable.class)) {
            model = constructor.callAs(PyObject.class, measurementsSnapshot, availableBandwidthSnapshot);
        }

        try {
            api = (ModelApi) Proxy.newProxyInstance(
                    ModelApi.class.getClassLoader(),
                    new Class<?>[] {ModelApi.class},
                    new InvocationHandler(model, false));
        } catch (RuntimeException | LinkageError failure) {
            model.close();
            throw failure;
        }
    }

    String counts() {
        return api.counts();
    }

    @Override
    public void close() {
        model.close();
    }

    private static SharedInterpreter interpreter() {
        var python = PYTHON.get();
        if (python != null) {
            return python;
        }

        String source;
        try (var resource = RoutingModel.class.getResourceAsStream("/routing_model.py")) {
            if (resource == null) {
                throw new IllegalStateException("Missing routing_model.py in the routing bundle");
            }
            source = new String(resource.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }

        python = new SharedInterpreter();
        try {
            python.exec(source);
        } catch (RuntimeException | LinkageError failure) {
            python.close();
            throw failure;
        }

        PYTHON.set(python);
        return python;
    }

    static void closeInterpreter() {
        var python = PYTHON.get();
        PYTHON.remove();
        if (python != null) {
            python.close();
        }
    }
}