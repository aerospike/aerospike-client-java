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
 * Operational metrics for one namespace on one node. Counters are recorded on sampled calls only.
 * Commands without a namespace are recorded under the empty namespace "".
 */
public final class NamespaceMetricsSnapshot {
	/**
	 * Namespace name. Empty string when the command has no namespace.
	 */
	public final String name;

	/**
	 * Failed attempts not counted in a more specific counter (cumulative).
	 */
	public final long errors;

	/**
	 * Client timeout attempts (cumulative).
	 */
	public final long clientTimeouts;

	/**
	 * Server timeout attempts (cumulative).
	 */
	public final long serverTimeouts;

	/**
	 * KEY_BUSY attempts (cumulative).
	 */
	public final long keyBusy;

	/**
	 * RECORD_TOO_BIG attempts (cumulative).
	 */
	public final long recordTooBig;

	/**
	 * DEVICE_OVERLOAD attempts (cumulative).
	 */
	public final long deviceOverload;

	/**
	 * Bytes received on successful RPCs (cumulative).
	 */
	public final long bytesIn;

	/**
	 * Bytes sent on successful RPCs (cumulative).
	 */
	public final long bytesOut;

	/**
	 * Latency of successful RPCs or logical batch sub-commands on this node and namespace.
	 */
	public final LatencyMetricsSnapshot latency;

	public NamespaceMetricsSnapshot(
		String name,
		long errors,
		long clientTimeouts,
		long serverTimeouts,
		long keyBusy,
		long recordTooBig,
		long deviceOverload,
		long bytesIn,
		long bytesOut,
		LatencyMetricsSnapshot latency
	) {
		this.name = name;
		this.errors = errors;
		this.clientTimeouts = clientTimeouts;
		this.serverTimeouts = serverTimeouts;
		this.keyBusy = keyBusy;
		this.recordTooBig = recordTooBig;
		this.deviceOverload = deviceOverload;
		this.bytesIn = bytesIn;
		this.bytesOut = bytesOut;
		this.latency = latency;
	}

	/**
	 * Client plus server timeouts.
	 */
	public long getTimeouts() {
		return clientTimeouts + serverTimeouts;
	}
}
