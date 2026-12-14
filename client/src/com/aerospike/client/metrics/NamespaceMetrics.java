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

import java.util.concurrent.atomic.LongAdder;

/**
 * Operational metrics collector for one namespace on one node. For internal use only.
 */
public final class NamespaceMetrics {
	final String name;
	final LongAdder errors = new LongAdder();
	final LongAdder clientTimeouts = new LongAdder();
	final LongAdder serverTimeouts = new LongAdder();
	final LongAdder keyBusy = new LongAdder();
	final LongAdder recordTooBig = new LongAdder();
	final LongAdder deviceOverload = new LongAdder();
	final LongAdder bytesIn = new LongAdder();
	final LongAdder bytesOut = new LongAdder();
	final MetricsHistogram read;
	final MetricsHistogram write;
	final MetricsHistogram batch;
	final MetricsHistogram query;

	NamespaceMetrics(String name, LatencyUnit unit, int columns, int shift) {
		this.name = name;
		this.read = new MetricsHistogram(unit, columns, shift);
		this.write = new MetricsHistogram(unit, columns, shift);
		this.batch = new MetricsHistogram(unit, columns, shift);
		this.query = new MetricsHistogram(unit, columns, shift);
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

	void addFailure(MetricsFailure failure) {
		switch (failure) {
		case CLIENT_TIMEOUT:
			clientTimeouts.increment();
			break;
		case SERVER_TIMEOUT:
			serverTimeouts.increment();
			break;
		case KEY_BUSY:
			keyBusy.increment();
			break;
		case RECORD_TOO_BIG:
			recordTooBig.increment();
			break;
		case DEVICE_OVERLOAD:
			deviceOverload.increment();
			break;
		default:
			errors.increment();
			break;
		}
	}

	NamespaceMetricsSnapshot snapshot() {
		return new NamespaceMetricsSnapshot(name, errors.sum(), clientTimeouts.sum(), serverTimeouts.sum(),
			keyBusy.sum(), recordTooBig.sum(), deviceOverload.sum(), bytesIn.sum(), bytesOut.sum(),
			new LatencyMetricsSnapshot(read.snapshot(), write.snapshot(), batch.snapshot(), query.snapshot()));
	}
}
