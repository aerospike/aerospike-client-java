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
 * Point-in-time copy of a latency histogram. Values are cumulative since metrics were enabled.
 * Units are {@link MetricsSnapshot#latencyUnit}.
 */
public final class LatencySnapshot {
	static final long[] EMPTY_BUCKETS = new long[0];

	/**
	 * Bucket counts in label order. Bucket 0 is "&lt;=1", bucket 1 is "&gt;1" and each following
	 * bucket limit is multiplied by 2^latencyShift.
	 */
	public final long[] buckets;

	/**
	 * Sum of all recorded samples.
	 */
	public final long sum;

	/**
	 * Number of recorded samples.
	 */
	public final long count;

	/**
	 * Minimum recorded sample. Zero when count is zero.
	 */
	public final long min;

	/**
	 * Maximum recorded sample. Zero when count is zero.
	 */
	public final long max;

	public LatencySnapshot(long[] buckets, long sum, long count, long min, long max) {
		this.buckets = buckets;
		this.sum = sum;
		this.count = count;
		this.min = min;
		this.max = max;
	}

	/**
	 * Empty histogram with the given column count.
	 */
	public static LatencySnapshot empty(int columns) {
		return new LatencySnapshot(new long[columns], 0, 0, 0, 0);
	}
}
