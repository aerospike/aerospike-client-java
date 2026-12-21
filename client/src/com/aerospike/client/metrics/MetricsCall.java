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

import java.util.concurrent.atomic.AtomicBoolean;

import com.aerospike.client.cluster.Cluster;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.exp.Expression;

/**
 * Metrics state for one user API call. The sampler is drawn once when the call begins and that
 * decision gates every operational metric recorded for the call, including retries and batch
 * sub-commands. For internal use only.
 */
public final class MetricsCall {
	/**
	 * Call that records no operational metrics.
	 */
	public static final MetricsCall NONE = new MetricsCall(null, LatencyType.NONE);

	/**
	 * How the public API delivers its result.
	 */
	public enum ApiMode {
		BLOCKING,
		DEFERRED,
		BACKGROUND
	}

	/**
	 * Public API shape.
	 */
	public enum Shape {
		NONE,
		POINT,
		BATCH,
		QUERY
	}

	private final MetricsCollector collector;
	private final LatencyType type;
	private final long start;
	private final AtomicBoolean done;
	private final AtomicBoolean partialFailure;

	private MetricsCall(MetricsCollector collector, LatencyType type) {
		this.collector = collector;
		this.type = type;

		if (collector != null) {
			this.start = System.nanoTime();
			this.done = new AtomicBoolean();
			this.partialFailure = new AtomicBoolean();
		}
		else {
			this.start = 0;
			this.done = null;
			this.partialFailure = null;
		}
	}

	/**
	 * Begin user API call. Record usage counters and draw the sampler once.
	 *
	 * @param cluster		cluster
	 * @param type			whole call latency type. Use NONE for calls without whole call latency.
	 * @param mode			API delivery mode
	 * @param shape			API shape
	 * @param filterExp		record filter expression or null
	 */
	public static MetricsCall begin(Cluster cluster, LatencyType type, ApiMode mode, Shape shape, Expression filterExp) {
		if (! cluster.metricsEnabled) {
			return NONE;
		}

		MetricsCollector c = cluster.getMetricsCollector();

		if (c == null) {
			return NONE;
		}

		if (cluster.isUsageMetricsEnabled()) {
			c.addUsage(mode, shape, filterExp != null);
		}

		if (! cluster.isOperationalMetricsEnabled() || ! c.sample()) {
			return NONE;
		}

		c.commandCount.increment();
		return new MetricsCall(c, type);
	}

	/**
	 * Record usage only for an API call that has no command path metrics.
	 */
	public static void usage(Cluster cluster, ApiMode mode) {
		if (! cluster.metricsEnabled || ! cluster.isUsageMetricsEnabled()) {
			return;
		}

		MetricsCollector c = cluster.getMetricsCollector();

		if (c != null) {
			c.addUsage(mode, Shape.NONE, false);
		}
	}

	/**
	 * Return true if this call was sampled.
	 */
	public boolean isSampled() {
		return collector != null;
	}

	/**
	 * Return the whole call latency type.
	 */
	public LatencyType getType() {
		return type;
	}

	/**
	 * Add one retry.
	 */
	public void addRetry() {
		if (collector != null) {
			collector.commandRetries.increment();
		}
	}

	/**
	 * Add retries.
	 */
	public void addRetries(long count) {
		if (collector != null && count > 0) {
			collector.commandRetries.add(count);
		}
	}

	/**
	 * Complete the call successfully. Records whole call latency once.
	 */
	public void success() {
		if (collector == null || ! done.compareAndSet(false, true)) {
			return;
		}

		if (partialFailure.get()) {
			collector.batchPartialFailures.increment();
		}

		MetricsHistogram h = collector.histogram(type);

		if (h != null) {
			h.addNanos(System.nanoTime() - start);
		}
	}

	/**
	 * Complete the call with a terminal failure. Records no whole call latency.
	 */
	public void failure() {
		if (collector != null) {
			done.compareAndSet(false, true);
		}
	}

	/**
	 * Mark that a batch call had per-key errors. Counted once when the call succeeds.
	 */
	public void setBatchPartialFailure() {
		if (collector != null) {
			partialFailure.set(true);
		}
	}

	/**
	 * Return RPC start time when sampled.
	 */
	public long rpcStart() {
		return (collector != null)? System.nanoTime() : 0;
	}

	/**
	 * Record successful RPC or logical batch sub-command on node and namespace.
	 */
	public void rpcSuccess(Node node, String ns, LatencyType rpcType, long rpcStart, long bytesIn, long bytesOut) {
		if (collector == null || node == null) {
			return;
		}

		NodeMetrics nm = node.getMetrics();

		if (nm != null) {
			nm.addRpcSuccess(ns, rpcType, System.nanoTime() - rpcStart, bytesIn, bytesOut);
		}
	}

	/**
	 * Record failed RPC attempt on node and namespace.
	 */
	public void rpcFailure(Node node, String ns, int resultCode, boolean clientTimeout) {
		if (collector == null || node == null) {
			return;
		}

		MetricsFailure failure = MetricsFailure.classify(resultCode, clientTimeout);

		if (failure == null) {
			return;
		}

		NodeMetrics nm = node.getMetrics();

		if (nm != null) {
			nm.addRpcFailure(ns, failure);
		}
	}
}
