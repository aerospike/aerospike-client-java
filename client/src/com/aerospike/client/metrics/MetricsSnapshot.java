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

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Point-in-time client metrics. Returned by
 * {@link com.aerospike.client.IAerospikeClient#getMetricsSnapshot()} and passed to
 * {@link MetricsExporter#export(MetricsSnapshot)}.
 * <p>
 * Counters and histograms are cumulative since metrics were enabled. Gauges are read when the
 * snapshot is built. The tier flags tell which blocks are meaningful: operational fields are
 * recorded only when {@link #operationalMetricsEnabled} is true and usage fields only when
 * {@link #usageMetricsEnabled} is true.
 * <p>
 * The snapshot is only valid for the duration of the export or pull call. Copy it to retain it.
 */
public final class MetricsSnapshot {
	/**
	 * Client type sent in exports.
	 */
	public static final String CLIENT_TYPE = "java";

	/**
	 * Default appId when neither appId nor user is set.
	 */
	public static final String APP_ID_NOT_SET = "not-set";

	/**
	 * Time the snapshot was built.
	 */
	public final Instant timestamp;

	/**
	 * Master metrics flag (metrics.enabled).
	 */
	public final boolean metricsEnabled;

	/**
	 * Operational metrics flag (metrics.extended.operational.enabled).
	 */
	public final boolean operationalMetricsEnabled;

	/**
	 * Usage metrics flag (metrics.extended.usage.enabled).
	 */
	public final boolean usageMetricsEnabled;

	/**
	 * Client type. Always "java".
	 */
	public final String clientType;

	/**
	 * Client version.
	 */
	public final String clientVersion;

	/**
	 * Cluster name. Empty string when not set.
	 */
	public final String clusterName;

	/**
	 * Client policy appId, else the authenticated user, else "not-set".
	 */
	public final String appId;

	/**
	 * Static labels from {@link MetricsPolicy#labels}. Never null.
	 */
	public final Map<String,String> labels;

	/**
	 * Histogram unit.
	 */
	public final LatencyUnit latencyUnit;

	/**
	 * Histogram bucket count.
	 */
	public final int latencyColumns;

	/**
	 * Histogram power of 2 multiple between buckets starting at the third bucket.
	 */
	public final int latencyShift;

	/**
	 * Cluster metrics.
	 */
	public final ClusterMetricsSnapshot cluster;

	/**
	 * Active node metrics sorted by node name.
	 */
	public final List<NodeMetricsSnapshot> nodes;

	/**
	 * Final metrics for nodes that left the cluster and have not yet been delivered by a successful
	 * periodic export. On-demand snapshots include them without draining them.
	 */
	public final List<NodeMetricsSnapshot> nodesDeparted;

	/**
	 * True if more nodes departed than could be retained (256) and some departed nodes were dropped.
	 */
	public final boolean nodesDepartedTruncated;

	/**
	 * Usage counters.
	 */
	public final UsageMetricsSnapshot usage;

	public MetricsSnapshot(
		Instant timestamp,
		boolean metricsEnabled,
		boolean operationalMetricsEnabled,
		boolean usageMetricsEnabled,
		String clientVersion,
		String clusterName,
		String appId,
		Map<String,String> labels,
		LatencyUnit latencyUnit,
		int latencyColumns,
		int latencyShift,
		ClusterMetricsSnapshot cluster,
		List<NodeMetricsSnapshot> nodes,
		List<NodeMetricsSnapshot> nodesDeparted,
		boolean nodesDepartedTruncated,
		UsageMetricsSnapshot usage
	) {
		this.timestamp = timestamp;
		this.metricsEnabled = metricsEnabled;
		this.operationalMetricsEnabled = operationalMetricsEnabled;
		this.usageMetricsEnabled = usageMetricsEnabled;
		this.clientType = CLIENT_TYPE;
		this.clientVersion = clientVersion;
		this.clusterName = clusterName;
		this.appId = appId;
		this.labels = labels;
		this.latencyUnit = latencyUnit;
		this.latencyColumns = latencyColumns;
		this.latencyShift = latencyShift;
		this.cluster = cluster;
		this.nodes = nodes;
		this.nodesDeparted = nodesDeparted;
		this.nodesDepartedTruncated = nodesDepartedTruncated;
		this.usage = usage;
	}

	/**
	 * Return copy with a different departed node list.
	 */
	MetricsSnapshot withNodesDeparted(List<NodeMetricsSnapshot> departed, boolean truncated) {
		return new MetricsSnapshot(timestamp, metricsEnabled, operationalMetricsEnabled, usageMetricsEnabled,
			clientVersion, clusterName, appId, labels, latencyUnit, latencyColumns, latencyShift, cluster,
			nodes, departed, truncated, usage);
	}
}
