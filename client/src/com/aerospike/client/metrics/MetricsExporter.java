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
 * Metrics exporter. The client calls {@link #export(MetricsSnapshot)} on its metrics thread every
 * {@link MetricsPolicy#exportInterval} when {@link MetricsPolicy#exporter} resolves to
 * {@link MetricsExporterType#CUSTOM}.
 * <p>
 * The snapshot is only valid for the duration of the call. Copy it to retain it.
 * <p>
 * Exporters are owned by the application. The client never closes them, including when metrics are
 * disabled. An exporter that sends the snapshot over the network should bound that I/O so export
 * returns within 10 seconds. A thrown exception counts as a failed export. After 3 consecutive
 * failures the exporter is suspended and is retried every 10th export interval until an export
 * succeeds.
 */
public interface MetricsExporter {
	/**
	 * Export metrics snapshot.
	 */
	void export(MetricsSnapshot snapshot);
}
