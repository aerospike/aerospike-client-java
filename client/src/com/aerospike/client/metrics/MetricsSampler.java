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
 * Operational metrics sampler. One draw is taken per user API call. The call is sampled when
 * {@code (draw % range) < threshold}. Default range=1, threshold=1 samples every call.
 * A 10% sample rate is range=10, threshold=1. A threshold of zero disables command path
 * operational metrics.
 */
public final class MetricsSampler {
	/**
	 * Sample range. Must be &gt;= 1.
	 * <p>
	 * Default: 1
	 */
	public long range = 1;

	/**
	 * Sample threshold. Must be between 0 and range (inclusive).
	 * <p>
	 * Default: 1
	 */
	public long threshold = 1;

	/**
	 * Default constructor. Samples every call.
	 */
	public MetricsSampler() {
	}

	/**
	 * Construct sampler with given range and threshold.
	 */
	public MetricsSampler(long range, long threshold) {
		this.range = range;
		this.threshold = threshold;
	}

	/**
	 * Copy constructor.
	 */
	public MetricsSampler(MetricsSampler other) {
		this.range = other.range;
		this.threshold = other.threshold;
	}

	/**
	 * Create sampler from a probability between 0.0 and 1.0.
	 * range = 1_000_000 and threshold = round(p * 1_000_000).
	 */
	public static MetricsSampler fromProbability(double p) {
		if (Double.isNaN(p) || p < 0.0 || p > 1.0) {
			throw new IllegalArgumentException("Sampler probability must be between 0.0 and 1.0: " + p);
		}
		return new MetricsSampler(1000000L, Math.round(p * 1000000.0));
	}

	public void setRange(long range) {
		this.range = range;
	}

	public void setThreshold(long threshold) {
		this.threshold = threshold;
	}

	void validate() {
		if (range < 1) {
			throw new IllegalArgumentException("MetricsSampler.range must be >= 1: " + range);
		}
		if (threshold < 0 || threshold > range) {
			throw new IllegalArgumentException("MetricsSampler.threshold must be between 0 and range: " + threshold);
		}
	}

	@Override
	public boolean equals(Object obj) {
		if (!(obj instanceof MetricsSampler)) {
			return false;
		}
		MetricsSampler o = (MetricsSampler)obj;
		return range == o.range && threshold == o.threshold;
	}

	@Override
	public int hashCode() {
		return Long.hashCode(range) * 31 + Long.hashCode(threshold);
	}

	@Override
	public String toString() {
		return "range=" + range + ",threshold=" + threshold;
	}
}
