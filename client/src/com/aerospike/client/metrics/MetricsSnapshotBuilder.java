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

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.aerospike.client.Host;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.cluster.Cluster;
import com.aerospike.client.cluster.ConnectionStats;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.command.Buffer;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.util.Util;

/**
 * Build metrics snapshots from cluster state. For internal use only.
 */
public final class MetricsSnapshotBuilder {
	private static final MetricsPolicy DEFAULT_POLICY = new MetricsPolicy();

	/**
	 * Build cluster metrics snapshot.
	 */
	public static MetricsSnapshot build(
		Cluster cluster,
		List<NodeMetricsSnapshot> departed,
		boolean departedTruncated
	) {
		MetricsPolicy policy = cluster.getMetricsPolicy();

		if (policy == null) {
			policy = DEFAULT_POLICY;
		}

		MetricsCollector collector = cluster.getMetricsCollector();
		LatencyUnit unit;
		int columns;
		int shift;

		if (collector != null) {
			unit = collector.latencyUnit;
			columns = collector.latencyColumns;
			shift = collector.latencyShift;
		}
		else {
			unit = policy.latencyUnit;
			columns = policy.latencyColumns;
			shift = policy.latencyShift;
		}

		Node[] nodeArray = cluster.getNodes();
		List<NodeMetricsSnapshot> nodes = new ArrayList<>(nodeArray.length);
		long inUse = 0;
		long inPool = 0;
		long opened = 0;
		long closed = 0;

		for (Node node : nodeArray) {
			NodeMetricsSnapshot ns = node(node, columns);
			nodes.add(ns);
			inUse += ns.connections.inUse;
			inPool += ns.connections.inPool;
			opened += ns.connections.opened;
			closed += ns.connections.closed;
		}
		nodes.sort((a, b) -> a.name.compareTo(b.name));

		List<EventLoopMetricsSnapshot> eventLoops;
		EventLoop[] loops = cluster.getEventLoopArray();

		if (loops != null && loops.length > 0) {
			eventLoops = new ArrayList<>(loops.length);

			for (EventLoop el : loops) {
				eventLoops.add(new EventLoopMetricsSnapshot(el.getProcessSize(), el.getQueueSize()));
			}
			eventLoops = Collections.unmodifiableList(eventLoops);
		}
		else {
			eventLoops = Collections.emptyList();
		}

		long commandCount = 0;
		long commandRetries = 0;
		long batchPartialFailures = 0;
		long validationOpen = 0;
		long validationTls = 0;
		long validationAuth = 0;
		LatencyMetricsSnapshot latency;
		UsageMetricsSnapshot usage;

		if (collector != null) {
			commandCount = collector.commandCount.sum();
			commandRetries = collector.commandRetries.sum();
			batchPartialFailures = collector.batchPartialFailures.sum();
			validationOpen = collector.validationOpenFailures.sum();
			validationTls = collector.validationTlsFailures.sum();
			validationAuth = collector.validationAuthFailures.sum();
			latency = collector.latencySnapshot();
			usage = collector.usageSnapshot();
		}
		else {
			latency = LatencyMetricsSnapshot.empty(columns);
			usage = new UsageMetricsSnapshot(0, 0, 0, 0, 0, 0, 0);
		}

		Runtime rt = Runtime.getRuntime();
		double cpu = Util.getProcessCpuLoad();
		long mem = rt.totalMemory() - rt.freeMemory();

		ClusterMetricsSnapshot cs = new ClusterMetricsSnapshot(
			inUse, inPool, opened, closed, nodeArray.length,
			cluster.getInvalidNodeCount(), cluster.getRecoverQueueSize(),
			cluster.getDelayQueueTimeoutCount(), cluster.getCommandCount(), cluster.getRetryCount(),
			commandCount, commandRetries, batchPartialFailures,
			validationOpen, validationTls, validationAuth,
			cpu, mem, latency, eventLoops);

		String clusterName = cluster.getClusterName();

		if (clusterName == null) {
			clusterName = "";
		}

		Map<String,String> labels = (policy.labels != null)?
			Collections.unmodifiableMap(new HashMap<>(policy.labels)) : Collections.<String,String>emptyMap();

		return new MetricsSnapshot(
			Instant.now(),
			cluster.metricsEnabled,
			cluster.isOperationalMetricsEnabled(),
			cluster.isUsageMetricsEnabled(),
			cluster.client.getVersion(),
			clusterName,
			getAppId(cluster),
			labels,
			unit,
			columns,
			shift,
			cs,
			Collections.unmodifiableList(nodes),
			departed,
			departedTruncated,
			usage);
	}

	/**
	 * Return connect-time appId, else authenticated user, else "not-set".
	 */
	public static String getAppId(Cluster cluster) {
		ClientPolicy cp = cluster.client.getClientPolicy();

		if (cp != null && cp.appId != null && ! cp.appId.isEmpty()) {
			return cp.appId;
		}

		byte[] userBytes = cluster.getUser();

		if (userBytes != null && userBytes.length > 0) {
			return Buffer.utf8ToString(userBytes, 0, userBytes.length);
		}
		return MetricsSnapshot.APP_ID_NOT_SET;
	}

	/**
	 * Build node metrics snapshot.
	 */
	public static NodeMetricsSnapshot node(Node node, int columns) {
		Host host = node.getHost();
		ConnectionStats sync = node.getConnectionStats();
		ConnectionStats async = node.getAsyncConnectionStats();
		NodeMetrics nm = node.getMetrics();
		ConnectionMetricsSnapshot conns;
		LatencySnapshot connLatency;
		List<NamespaceMetricsSnapshot> namespaces;

		if (nm != null) {
			conns = new ConnectionMetricsSnapshot(sync.inUse, sync.inPool, sync.opened, sync.closed,
				nm.poolExhausted.sum(), nm.openFailures.sum(), nm.tlsHandshakeFailures.sum(),
				nm.authFailures.sum(), nm.closedError.sum(), nm.closedIdle.sum(),
				nm.closedPoolShrink.sum(), nm.closedNodeRemoved.sum());
			connLatency = nm.connLatencySnapshot();
			namespaces = nm.namespaceSnapshots();
		}
		else {
			conns = new ConnectionMetricsSnapshot(sync.inUse, sync.inPool, sync.opened, sync.closed);
			connLatency = LatencySnapshot.empty(columns);
			namespaces = Collections.emptyList();
		}

		ConnectionMetricsSnapshot asyncConns = new ConnectionMetricsSnapshot(async.inUse, async.inPool,
			async.opened, async.closed);

		return new NodeMetricsSnapshot(node.getName(), host.name, host.port, node.getErrorRate(),
			conns, asyncConns, connLatency, namespaces);
	}
}
