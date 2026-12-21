/*
 * Copyright (c) 2012-2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.aerospike.client.metrics;

import java.util.List;

/**
 * Metrics for one server node.
 */
public final class NodeMetricsSnapshot {
	/**
	 * Node name.
	 */
	public final String name;

	/**
	 * Node address.
	 */
	public final String address;

	/**
	 * Node port.
	 */
	public final int port;

	/**
	 * Current error count in the circuit breaker window (gauge).
	 */
	public final int errorRate;

	/**
	 * Sync connection pool metrics.
	 */
	public final ConnectionMetricsSnapshot connections;

	/**
	 * Async connection pool metrics. Legacy dual pool field.
	 */
	public final ConnectionMetricsSnapshot asyncConnections;

	/**
	 * Successful connection open latency. Operational metric.
	 */
	public final LatencySnapshot latencyConn;

	/**
	 * Namespace metrics on this node. Operational metric.
	 */
	public final List<NamespaceMetricsSnapshot> namespaces;

	public NodeMetricsSnapshot(
		String name,
		String address,
		int port,
		int errorRate,
		ConnectionMetricsSnapshot connections,
		ConnectionMetricsSnapshot asyncConnections,
		LatencySnapshot latencyConn,
		List<NamespaceMetricsSnapshot> namespaces
	) {
		this.name = name;
		this.address = address;
		this.port = port;
		this.errorRate = errorRate;
		this.connections = connections;
		this.asyncConnections = asyncConnections;
		this.latencyConn = latencyConn;
		this.namespaces = namespaces;
	}
}
