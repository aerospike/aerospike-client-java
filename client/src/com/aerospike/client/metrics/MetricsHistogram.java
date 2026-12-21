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

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * Thread-safe latency histogram with logarithmic range buckets plus sum, count, min and max.
 * For internal use only.
 */
public final class MetricsHistogram {
	private final LatencyUnit unit;
	private final long[] limits;
	private final AtomicLongArray buckets;
	private final LongAdder sum = new LongAdder();
	private final LongAdder count = new LongAdder();
	private final AtomicLong min = new AtomicLong(Long.MAX_VALUE);
	private final AtomicLong max = new AtomicLong(Long.MIN_VALUE);

	public MetricsHistogram(LatencyUnit unit, int columns, int shift) {
		this.unit = unit;
		this.buckets = new AtomicLongArray(columns);
		this.limits = computeLimits(columns, shift);
	}

	/**
	 * Return upper bound (inclusive) of each bucket except the last, which is unbounded.
	 * Bucket 0 is "&lt;=1". Bucket i (i &gt;= 1) is "&gt;limit[i-1]".
	 */
	static long[] computeLimits(int columns, int shift) {
		int n = Math.max(columns - 1, 0);
		long[] limits = new long[n];
		long multiplier = 1L << shift;
		long limit = 1;

		for (int i = 0; i < n; i++) {
			limits[i] = limit;
			limit = (limit > Long.MAX_VALUE / multiplier) ? Long.MAX_VALUE : limit * multiplier;
		}
		return limits;
	}

	/**
	 * Return bucket index for a value already converted to the histogram unit.
	 */
	int index(long v) {
		for (int i = 0; i < limits.length; i++) {
			if (v <= limits[i]) {
				return i;
			}
		}
		return limits.length;
	}

	/**
	 * Record elapsed nanoseconds.
	 */
	public void addNanos(long elapsedNanos) {
		add(unit.fromNanos(elapsedNanos));
	}

	/**
	 * Record a value already converted to the histogram unit.
	 */
	public void add(long v) {
		if (v < 0) {
			v = 0;
		}
		buckets.incrementAndGet(index(v));
		sum.add(v);
		count.increment();

		long m;
		while (v < (m = min.get()) && !min.compareAndSet(m, v)) {
		}
		while (v > (m = max.get()) && !max.compareAndSet(m, v)) {
		}
	}

	/**
	 * Copy current values.
	 */
	public LatencySnapshot snapshot() {
		int len = buckets.length();
		long[] b = new long[len];

		for (int i = 0; i < len; i++) {
			b[i] = buckets.get(i);
		}

		long c = count.sum();
		long mn = min.get();
		long mx = max.get();

		if (c == 0 || mn == Long.MAX_VALUE) {
			mn = 0;
			mx = 0;
		}
		return new LatencySnapshot(b, sum.sum(), c, mn, mx);
	}
}
