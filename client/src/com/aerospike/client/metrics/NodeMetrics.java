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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Optional extended node metrics. Used when extended metrics is enabled
 * (See {@link com.aerospike.client.AerospikeClient#enableMetrics(MetricsPolicy)}).
 */
public final class NodeMetrics {
	private final Histograms histograms;
	public final Counter bytesInCounter;
	public final Counter bytesOutCounter;

	// Metrics v3 operational collectors.
	private final ConcurrentHashMap<String,NamespaceMetrics> namespaces = new ConcurrentHashMap<>();
	private final LatencyUnit latencyUnit;
	private final int latencyColumns;
	private final int latencyShift;
	private final MetricsHistogram connLatency;
	final LongAdder poolExhausted = new LongAdder();
	final LongAdder openFailures = new LongAdder();
	final LongAdder tlsHandshakeFailures = new LongAdder();
	final LongAdder authFailures = new LongAdder();
	final LongAdder closedError = new LongAdder();
	final LongAdder closedIdle = new LongAdder();
	final LongAdder closedPoolShrink = new LongAdder();
	final LongAdder closedNodeRemoved = new LongAdder();

	/**
	 * Initialize extended node metrics.
	 */
	public NodeMetrics(MetricsPolicy policy) {
		this.bytesInCounter = new Counter();
		this.bytesOutCounter = new Counter();
		histograms = new Histograms(policy.latencyColumns, policy.latencyShift);
		this.latencyUnit = (policy.latencyUnit != null)? policy.latencyUnit : LatencyUnit.MILLISECONDS;
		this.latencyColumns = policy.latencyColumns;
		this.latencyShift = policy.latencyShift;
		this.connLatency = new MetricsHistogram(latencyUnit, latencyColumns, latencyShift);
	}

	/**
	 * Add elapsed time in nanoseconds to histogram map buckets corresponding to namespace & latency type.
	 */
	public void addLatency(String namespace, LatencyType type, long elapsed) {
		histograms.addLatency(namespace, type, elapsed);

		if (type == LatencyType.CONN) {
			// Connection open latency is node scoped and not sampled.
			connLatency.addNanos(elapsed);
		}
	}

	/**
	 * Returns the available Histograms (Containers for namespace-aggregated latency buckets)
	 * @return the Histograms object
	 */
	public Histograms getHistograms() {
		return histograms;
	}

	/**
	 * Return true if histogram shape matches the given policy.
	 */
	public boolean hasShape(MetricsPolicy policy) {
		return latencyColumns == policy.latencyColumns && latencyShift == policy.latencyShift &&
			latencyUnit == policy.latencyUnit;
	}

	//-------------------------------------------------------
	// Metrics v3 recording. For internal use only.
	//-------------------------------------------------------

	private NamespaceMetrics namespace(String ns) {
		if (ns == null) {
			ns = "";
		}
		NamespaceMetrics m = namespaces.get(ns);

		if (m == null) {
			m = namespaces.computeIfAbsent(ns, k -> new NamespaceMetrics(k, latencyUnit, latencyColumns, latencyShift));
		}
		return m;
	}

	/**
	 * Record successful RPC on namespace.
	 */
	public void addRpcSuccess(String ns, LatencyType type, long elapsedNanos, long bytesIn, long bytesOut) {
		NamespaceMetrics m = namespace(ns);
		MetricsHistogram h = m.histogram(type);

		if (h != null) {
			h.addNanos(elapsedNanos);
		}

		if (bytesIn > 0) {
			m.bytesIn.add(bytesIn);
		}

		if (bytesOut > 0) {
			m.bytesOut.add(bytesOut);
		}
	}

	/**
	 * Record failed RPC attempt on namespace.
	 */
	public void addRpcFailure(String ns, MetricsFailure failure) {
		namespace(ns).addFailure(failure);
	}

	/**
	 * Record successful connection open latency.
	 */
	public void addConnLatency(long elapsedNanos) {
		connLatency.addNanos(elapsedNanos);
	}

	public void addPoolExhausted() {
		poolExhausted.increment();
	}

	/**
	 * Record connection open failure. TLS and auth failures also count as open failures.
	 */
	public void addOpenFailure(ConnectionFailure failure) {
		openFailures.increment();

		switch (failure) {
		case TLS:
			tlsHandshakeFailures.increment();
			break;
		case AUTH:
			authFailures.increment();
			break;
		default:
			break;
		}
	}

	public void addClose(CloseReason reason) {
		switch (reason) {
		case ERROR:
			closedError.increment();
			break;
		case IDLE:
			closedIdle.increment();
			break;
		case POOL_SHRINK:
			closedPoolShrink.increment();
			break;
		case NODE_REMOVED:
			closedNodeRemoved.increment();
			break;
		}
	}

	LatencySnapshot connLatencySnapshot() {
		return connLatency.snapshot();
	}

	List<NamespaceMetricsSnapshot> namespaceSnapshots() {
		if (namespaces.isEmpty()) {
			return Collections.emptyList();
		}

		List<NamespaceMetricsSnapshot> list = new ArrayList<>(namespaces.size());

		for (NamespaceMetrics m : namespaces.values()) {
			list.add(m.snapshot());
		}
		list.sort((a, b) -> a.name.compareTo(b.name));
		return Collections.unmodifiableList(list);
	}

	/**
	 * Connection open failure phase.
	 */
	public enum ConnectionFailure {
		OPEN,
		TLS,
		AUTH
	}

	/**
	 * Connection close reason.
	 */
	public enum CloseReason {
		ERROR,
		IDLE,
		POOL_SHRINK,
		NODE_REMOVED
	}
}
