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

/**
 * Node connection pool metrics.
 */
public final class ConnectionMetricsSnapshot {
	/**
	 * Connections currently checked out of the pool (gauge).
	 */
	public final int inUse;

	/**
	 * Idle connections in the pool (gauge).
	 */
	public final int inPool;

	/**
	 * Connections opened (cumulative).
	 */
	public final long opened;

	/**
	 * Connections closed (cumulative).
	 */
	public final long closed;

	/**
	 * Pool at capacity with no idle connection (cumulative). Operational metric.
	 */
	public final long poolExhausted;

	/**
	 * Connection open failures on this node, including TLS and auth failures (cumulative).
	 * Operational metric.
	 */
	public final long openFailures;

	/**
	 * TLS handshake failures on this node (cumulative). Operational metric.
	 */
	public final long tlsHandshakeFailures;

	/**
	 * Login or token failures on this node after the socket was opened (cumulative).
	 * Operational metric.
	 */
	public final long authFailures;

	/**
	 * Connections closed due to an error (cumulative). Operational metric.
	 */
	public final long closedError;

	/**
	 * Connections closed because they exceeded the maximum socket idle time (cumulative).
	 * Operational metric.
	 */
	public final long closedIdle;

	/**
	 * Connections closed to reduce the pool size (cumulative). Operational metric.
	 */
	public final long closedPoolShrink;

	/**
	 * Connections closed because the node left the cluster (cumulative). Operational metric.
	 */
	public final long closedNodeRemoved;

	public ConnectionMetricsSnapshot(
		int inUse,
		int inPool,
		long opened,
		long closed,
		long poolExhausted,
		long openFailures,
		long tlsHandshakeFailures,
		long authFailures,
		long closedError,
		long closedIdle,
		long closedPoolShrink,
		long closedNodeRemoved
	) {
		this.inUse = inUse;
		this.inPool = inPool;
		this.opened = opened;
		this.closed = closed;
		this.poolExhausted = poolExhausted;
		this.openFailures = openFailures;
		this.tlsHandshakeFailures = tlsHandshakeFailures;
		this.authFailures = authFailures;
		this.closedError = closedError;
		this.closedIdle = closedIdle;
		this.closedPoolShrink = closedPoolShrink;
		this.closedNodeRemoved = closedNodeRemoved;
	}

	public ConnectionMetricsSnapshot(int inUse, int inPool, long opened, long closed) {
		this(inUse, inPool, opened, closed, 0, 0, 0, 0, 0, 0, 0, 0);
	}
}
