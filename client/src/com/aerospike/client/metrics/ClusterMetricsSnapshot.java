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
 * Cluster-wide metrics. Connection fields are the sum of node sync pools.
 */
public final class ClusterMetricsSnapshot {
	/**
	 * Sum of node sync connections in use (gauge).
	 */
	public final long connectionsInUse;

	/**
	 * Sum of node sync connections in pool (gauge).
	 */
	public final long connectionsInPool;

	/**
	 * Sum of node sync connections opened (cumulative).
	 */
	public final long connectionsOpened;

	/**
	 * Sum of node sync connections closed (cumulative).
	 */
	public final long connectionsClosed;

	/**
	 * Active nodes (gauge).
	 */
	public final int nodesActive;

	/**
	 * Failed peer validations since the cluster was created (cumulative).
	 */
	public final long nodesInvalid;

	/**
	 * Timeout connections waiting in the recover queue (gauge).
	 */
	public final int recoverQueueSize;

	/**
	 * Async commands that timed out in the delay queue (cumulative). Legacy client field.
	 */
	public final long delayQueueTimeoutCount;

	/**
	 * Commands counted by the legacy metrics file (cumulative, not sampled). Legacy client field.
	 */
	public final long legacyCommandCount;

	/**
	 * Retries counted by the legacy metrics file (cumulative, not sampled). Legacy alias of
	 * {@link #commandRetries} while the camelCase metrics file is current.
	 */
	public final long legacyRetryCount;

	/**
	 * Sampled user API calls (cumulative). Operational metric.
	 */
	public final long commandCount;

	/**
	 * Retries in sampled user API calls (cumulative). Operational metric.
	 */
	public final long commandRetries;

	/**
	 * Sampled batch calls that completed with per-key errors (cumulative). Operational metric.
	 */
	public final long batchPartialFailures;

	/**
	 * Seed or peer validation connect failures before a node was created, including TLS and
	 * auth failures (cumulative). Operational metric.
	 */
	public final long validationOpenFailures;

	/**
	 * TLS handshake failures before a node was created (cumulative). Operational metric.
	 */
	public final long validationTlsHandshakeFailures;

	/**
	 * Auth failures before a node was created (cumulative). Operational metric.
	 */
	public final long validationAuthFailures;

	/**
	 * Process cpu percent at snapshot time. Operational metric.
	 */
	public final double cpuPercent;

	/**
	 * JVM heap bytes in use at snapshot time. Operational metric.
	 */
	public final long memoryBytes;

	/**
	 * Whole call latency of successful sampled user API calls, including retries. Operational metric.
	 */
	public final LatencyMetricsSnapshot latency;

	/**
	 * Async event loop gauges. Legacy client field.
	 */
	public final List<EventLoopMetricsSnapshot> eventLoops;

	public ClusterMetricsSnapshot(
		long connectionsInUse,
		long connectionsInPool,
		long connectionsOpened,
		long connectionsClosed,
		int nodesActive,
		long nodesInvalid,
		int recoverQueueSize,
		long delayQueueTimeoutCount,
		long legacyCommandCount,
		long legacyRetryCount,
		long commandCount,
		long commandRetries,
		long batchPartialFailures,
		long validationOpenFailures,
		long validationTlsHandshakeFailures,
		long validationAuthFailures,
		double cpuPercent,
		long memoryBytes,
		LatencyMetricsSnapshot latency,
		List<EventLoopMetricsSnapshot> eventLoops
	) {
		this.connectionsInUse = connectionsInUse;
		this.connectionsInPool = connectionsInPool;
		this.connectionsOpened = connectionsOpened;
		this.connectionsClosed = connectionsClosed;
		this.nodesActive = nodesActive;
		this.nodesInvalid = nodesInvalid;
		this.recoverQueueSize = recoverQueueSize;
		this.delayQueueTimeoutCount = delayQueueTimeoutCount;
		this.legacyCommandCount = legacyCommandCount;
		this.legacyRetryCount = legacyRetryCount;
		this.commandCount = commandCount;
		this.commandRetries = commandRetries;
		this.batchPartialFailures = batchPartialFailures;
		this.validationOpenFailures = validationOpenFailures;
		this.validationTlsHandshakeFailures = validationTlsHandshakeFailures;
		this.validationAuthFailures = validationAuthFailures;
		this.cpuPercent = cpuPercent;
		this.memoryBytes = memoryBytes;
		this.latency = latency;
		this.eventLoops = eventLoops;
	}
}
