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

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.LongAdder;

/**
 * Cluster-wide metrics v3 collector for one metrics session. For internal use only.
 */
public final class MetricsCollector {
	final LatencyUnit latencyUnit;
	final int latencyColumns;
	final int latencyShift;
	private volatile long samplerRange;
	private volatile long samplerThreshold;

	final LongAdder commandCount = new LongAdder();
	final LongAdder commandRetries = new LongAdder();
	final LongAdder batchPartialFailures = new LongAdder();
	final LongAdder validationOpenFailures = new LongAdder();
	final LongAdder validationTlsFailures = new LongAdder();
	final LongAdder validationAuthFailures = new LongAdder();
	final MetricsHistogram read;
	final MetricsHistogram write;
	final MetricsHistogram batch;
	final MetricsHistogram query;

	final LongAdder apiBlocking = new LongAdder();
	final LongAdder apiDeferred = new LongAdder();
	final LongAdder apiBackground = new LongAdder();
	final LongAdder shapePoint = new LongAdder();
	final LongAdder shapeBatch = new LongAdder();
	final LongAdder shapeQuery = new LongAdder();
	final LongAdder filterExp = new LongAdder();

	public MetricsCollector(MetricsPolicy policy) {
		this.latencyUnit = (policy.latencyUnit != null)? policy.latencyUnit : LatencyUnit.MILLISECONDS;
		this.latencyColumns = policy.latencyColumns;
		this.latencyShift = policy.latencyShift;
		this.read = new MetricsHistogram(latencyUnit, latencyColumns, latencyShift);
		this.write = new MetricsHistogram(latencyUnit, latencyColumns, latencyShift);
		this.batch = new MetricsHistogram(latencyUnit, latencyColumns, latencyShift);
		this.query = new MetricsHistogram(latencyUnit, latencyColumns, latencyShift);
		setSampler(policy.sampler);
	}

	/**
	 * Update sampler in place. Histograms and counters are kept.
	 */
	public void setSampler(MetricsSampler sampler) {
		if (sampler == null) {
			sampler = new MetricsSampler();
		}
		this.samplerRange = sampler.range;
		this.samplerThreshold = sampler.threshold;
	}

	/**
	 * Return true if the histogram shape matches the given policy.
	 */
	public boolean hasShape(MetricsPolicy policy) {
		return latencyColumns == policy.latencyColumns && latencyShift == policy.latencyShift &&
			latencyUnit == policy.latencyUnit;
	}

	/**
	 * Draw once for a user API call.
	 */
	boolean sample() {
		long threshold = samplerThreshold;

		if (threshold <= 0) {
			return false;
		}

		long range = samplerRange;

		if (threshold >= range) {
			return true;
		}
		return Long.remainderUnsigned(ThreadLocalRandom.current().nextLong(), range) < threshold;
	}

	MetricsHistogram histogram(LatencyType type) {
		switch (type) {
		case READ:
			return read;
		case WRITE:
			return write;
		case BATCH:
			return batch;
		case QUERY:
			return query;
		default:
			return null;
		}
	}

	void addUsage(MetricsCall.ApiMode mode, MetricsCall.Shape shape, boolean hasFilterExp) {
		switch (mode) {
		case BLOCKING:
			apiBlocking.increment();
			break;
		case DEFERRED:
			apiDeferred.increment();
			break;
		case BACKGROUND:
			apiBackground.increment();
			break;
		}

		switch (shape) {
		case POINT:
			shapePoint.increment();
			break;
		case BATCH:
			shapeBatch.increment();
			break;
		case QUERY:
			shapeQuery.increment();
			break;
		default:
			break;
		}

		if (hasFilterExp) {
			filterExp.increment();
		}
	}

	/**
	 * Record seed or peer validation connection failure. TLS and auth failures also count as open
	 * failures.
	 */
	public void addValidationFailure(NodeMetrics.ConnectionFailure failure) {
		validationOpenFailures.increment();

		switch (failure) {
		case TLS:
			validationTlsFailures.increment();
			break;
		case AUTH:
			validationAuthFailures.increment();
			break;
		default:
			break;
		}
	}

	LatencyMetricsSnapshot latencySnapshot() {
		return new LatencyMetricsSnapshot(read.snapshot(), write.snapshot(), batch.snapshot(), query.snapshot());
	}

	UsageMetricsSnapshot usageSnapshot() {
		return new UsageMetricsSnapshot(apiBlocking.sum(), apiDeferred.sum(), apiBackground.sum(),
			shapePoint.sum(), shapeBatch.sum(), shapeQuery.sum(), filterExp.sum());
	}
}
