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
 * Periodic metrics export target. See {@link MetricsPolicy#exporter}.
 */
public enum MetricsExporterType {
	/**
	 * Collect metrics, but do not periodically export them. On-demand snapshots
	 * ({@link com.aerospike.client.IAerospikeClient#getMetricsSnapshot()}) remain available.
	 */
	NONE,

	/**
	 * Built-in metrics file writer. Files are written to {@link MetricsPolicy#reportDir}.
	 * An empty reportDir installs no file writer.
	 */
	FILE,

	/**
	 * Export to the exporters registered with {@link MetricsPolicy#addExporter(MetricsExporter)},
	 * in registration order.
	 */
	CUSTOM;

	/**
	 * Parse exporter type (case insensitive).
	 */
	public static MetricsExporterType fromString(String s) {
		for (MetricsExporterType t : values()) {
			if (t.name().equalsIgnoreCase(s)) {
				return t;
			}
		}
		throw new IllegalArgumentException("Invalid metrics exporter: " + s);
	}
}
