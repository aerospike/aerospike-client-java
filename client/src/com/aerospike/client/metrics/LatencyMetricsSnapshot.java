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
 * Latency histograms by command group (read, write, batch, query).
 */
public final class LatencyMetricsSnapshot {
	public final LatencySnapshot read;
	public final LatencySnapshot write;
	public final LatencySnapshot batch;
	public final LatencySnapshot query;

	public LatencyMetricsSnapshot(LatencySnapshot read, LatencySnapshot write, LatencySnapshot batch, LatencySnapshot query) {
		this.read = read;
		this.write = write;
		this.batch = batch;
		this.query = query;
	}

	/**
	 * Return histogram for the given latency type. Return null for CONN and NONE.
	 */
	public LatencySnapshot get(LatencyType type) {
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

	static LatencyMetricsSnapshot empty(int columns) {
		LatencySnapshot e = LatencySnapshot.empty(columns);
		return new LatencyMetricsSnapshot(e, e, e, e);
	}
}
