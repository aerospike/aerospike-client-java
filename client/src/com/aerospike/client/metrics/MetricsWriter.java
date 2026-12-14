/*
 * Copyright 2012-2026 Aerospike, Inc.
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

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Log;
import com.aerospike.client.cluster.Cluster;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.util.Util;

/**
 * Built-in metrics file writer. Writes periodic metrics snapshots to a file which will later be
 * read and forwarded to OpenTelemetry by a separate offline application.
 * <p>
 * The file format (header(2)) is unchanged from previous client releases. New metrics v3 fields
 * (whole call latency, usage, validation failures, record too big, device overload) are available
 * on {@link MetricsSnapshot} and are not written to this file.
 * <p>
 * The writer is used as a {@link MetricsExporter} when {@link MetricsPolicy#exporter} resolves to
 * {@link MetricsExporterType#FILE}. It can also be used as a deprecated {@link MetricsListener}.
 */
@SuppressWarnings("deprecation")
public final class MetricsWriter implements MetricsListener, MetricsExporter {
	private static final DateTimeFormatter FilenameFormat = DateTimeFormatter.ofPattern("yyyyMMddHHmmss");
	private static final DateTimeFormatter TimestampFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
	private static final int MinFileSize = 1000000;

	private final String dir;
	private final StringBuilder sb;
	private FileWriter writer;
	private long size;
	private long maxSize;
	private int latencyColumns;
	private int latencyShift;
	private boolean enabled;

	/**
	 * Initialize metrics writer.
	 */
	public MetricsWriter(String dir) {
		this.dir = dir;
		this.sb = new StringBuilder(8192);
	}

	/**
	 * Initialize metrics writer for exporter mode. The file is opened on the first export.
	 */
	public MetricsWriter(String dir, MetricsPolicy policy) {
		this(dir);

		if (policy.reportSizeLimit != 0 && policy.reportSizeLimit < MinFileSize) {
			throw new AerospikeException("MetricsPolicy.reportSizeLimit " + policy.reportSizeLimit +
				" must be at least " + MinFileSize);
		}
		this.maxSize = policy.reportSizeLimit;
		this.latencyColumns = policy.latencyColumns;
		this.latencyShift = policy.latencyShift;
	}

	/**
	 * Return report directory.
	 */
	public String getDir() {
		return dir;
	}

	//-------------------------------------------------------
	// MetricsExporter
	//-------------------------------------------------------

	/**
	 * Write cluster metrics snapshot and departed node final metrics to file. The file is opened
	 * on first export and reopened if the histogram layout changed.
	 */
	@Override
	public synchronized void export(MetricsSnapshot snapshot) {
		try {
			if (! enabled || latencyColumns != snapshot.latencyColumns || latencyShift != snapshot.latencyShift) {
				if (enabled) {
					closeFile();
				}
				latencyColumns = snapshot.latencyColumns;
				latencyShift = snapshot.latencyShift;
				Files.createDirectories(Paths.get(dir));
				open();
				enabled = true;
			}
		}
		catch (IOException ioe) {
			throw new AerospikeException(ioe);
		}

		writeCluster(snapshot);

		for (NodeMetricsSnapshot node : snapshot.nodesDeparted) {
			writeNodeLine(node);
		}
	}

	/**
	 * Flush and close the file. A later export reopens a new file.
	 */
	public synchronized void close() {
		if (enabled) {
			enabled = false;
			closeFile();
		}
	}

	private void closeFile() {
		try {
			writer.close();
		}
		catch (Throwable e) {
			Log.error("Failed to close metrics writer: " + Util.getErrorMessage(e));
		}
	}

	//-------------------------------------------------------
	// MetricsListener (deprecated)
	//-------------------------------------------------------

	/**
	 * Open timestamped metrics file in append mode and write header indicating what metrics will
	 * be stored.
	 */
	@Override
	public synchronized void onEnable(Cluster cluster, MetricsPolicy policy) {
		if (policy.reportSizeLimit != 0 && policy.reportSizeLimit < MinFileSize) {
			throw new AerospikeException("MetricsPolicy.reportSizeLimit " + policy.reportSizeLimit +
				" must be at least " + MinFileSize);
		}

		this.maxSize = policy.reportSizeLimit;
		this.latencyColumns = policy.latencyColumns;
		this.latencyShift = policy.latencyShift;

		try {
			Files.createDirectories(Paths.get(dir));
			open();
		}
		catch (IOException ioe) {
			throw new AerospikeException(ioe);
		}

		enabled = true;
	}

	/**
	 * Write cluster metrics snapshot to file.
	 */
	@Override
	public synchronized void onSnapshot(Cluster cluster) {
		if (enabled) {
			writeCluster(MetricsSnapshotBuilder.build(cluster, Collections.<NodeMetricsSnapshot>emptyList(), false));
		}
	}

	/**
	 * Write final node metrics snapshot on node that will be closed.
	 */
	@Override
	public synchronized void onNodeClose(Node node) {
		if (enabled) {
			writeNodeLine(MetricsSnapshotBuilder.node(node, latencyColumns));
		}
	}

	/**
	 * Write final cluster metrics snapshot to file and then close the file.
	 */
	@Override
	public synchronized void onDisable(Cluster cluster) {
		if (enabled) {
			try {
				writeCluster(MetricsSnapshotBuilder.build(cluster, Collections.<NodeMetricsSnapshot>emptyList(), false));
			}
			catch (Throwable e) {
				Log.error("Failed to write metrics: " + Util.getErrorMessage(e));
			}
			close();
		}
	}

	//-------------------------------------------------------
	// File format
	//-------------------------------------------------------

	private void open() throws IOException {
		LocalDateTime now = LocalDateTime.now();
		String path = dir + File.separator + "metrics-" + now.format(FilenameFormat) + ".log";
		writer = new FileWriter(path, false);
		size = 0;

		// Must use separate StringBuilder instance to avoid conflicting with metrics detail write.
		sb.setLength(0);
		sb.append(now.format(TimestampFormat));
		sb.append(" header(2)");
		sb.append(" cluster[name,clientType,clientVersion,appId,label[],cpu,mem,recoverQueueSize,invalidNodeCount,commandCount,retryCount,delayQueueTimeoutCount,eventloop[],node[]]");
		sb.append(" label[name,value]");
		sb.append(" eventloop[processSize,queueSize]");
		sb.append(" node[name,address,port,syncConn,asyncConn,namespace[]]");
		sb.append(" conn[inUse,inPool,opened,closed]");
		sb.append(" namespace[name,errors,timeouts,keyBusy,bytesIn,bytesOut,latency[]]");
		sb.append(" latency(");
		sb.append(latencyColumns);
		sb.append(',');
		sb.append(latencyShift);
		sb.append(')');
		sb.append("[type[l1,l2,l3...]]");
		writeLine();
	}

	private void writeCluster(MetricsSnapshot snapshot) {
		ClusterMetricsSnapshot cluster = snapshot.cluster;

		sb.setLength(0);
		sb.append(LocalDateTime.now().format(TimestampFormat));
		sb.append(" cluster[");
		sb.append(snapshot.clusterName);
		sb.append(',');
		sb.append(snapshot.clientType);
		sb.append(',');
		sb.append(snapshot.clientVersion);
		sb.append(',');

		if (! MetricsSnapshot.APP_ID_NOT_SET.equals(snapshot.appId)) {
			sb.append(snapshot.appId);
		}
		sb.append(',');

		Map<String,String> labels = snapshot.labels;

		if (labels != null && ! labels.isEmpty()) {
			sb.append("[");

			for (Map.Entry<String,String> entry : labels.entrySet()) {
				sb.append("[").append(entry.getKey()).append(",").append(entry.getValue()).append("],");
			}
			sb.deleteCharAt(sb.length() - 1);
			sb.append("]");
		}
		sb.append(',');
		sb.append((int)cluster.cpuPercent);
		sb.append(',');
		sb.append(cluster.memoryBytes);
		sb.append(',');
		sb.append(cluster.recoverQueueSize);
		sb.append(',');
		sb.append(cluster.nodesInvalid); // Cumulative. Not reset on each interval.
		sb.append(',');
		sb.append(cluster.legacyCommandCount);  // Cumulative. Not reset on each interval.
		sb.append(',');
		sb.append(cluster.legacyRetryCount); // Cumulative. Not reset on each interval.
		sb.append(',');
		sb.append(cluster.delayQueueTimeoutCount); // Cumulative. Not reset on each interval.
		sb.append(",[");

		List<EventLoopMetricsSnapshot> eventLoops = cluster.eventLoops;

		for (int i = 0; i < eventLoops.size(); i++) {
			EventLoopMetricsSnapshot el = eventLoops.get(i);

			if (i > 0) {
				sb.append(',');
			}

			sb.append('[');
			sb.append(el.processSize);
			sb.append(',');
			sb.append(el.queueSize);
			sb.append(']');
		}
		sb.append("],[");

		List<NodeMetricsSnapshot> nodes = snapshot.nodes;

		for (int i = 0; i < nodes.size(); i++) {
			if (i > 0) {
				sb.append(',');
			}
			writeNode(nodes.get(i));
		}
		sb.append("]");
		writeLine();
	}

	private void writeNodeLine(NodeMetricsSnapshot node) {
		sb.setLength(0);
		sb.append(LocalDateTime.now().format(TimestampFormat));
		sb.append(" node");
		writeNode(node);
		writeLine();
	}

	private void writeNode(NodeMetricsSnapshot node) {
		sb.append('[');
		sb.append(node.name);
		sb.append(',');
		sb.append(node.address);
		sb.append(',');
		sb.append(node.port);
		sb.append(',');
		writeConn(node.connections);
		sb.append(',');
		writeConn(node.asyncConnections);
		sb.append(",[");

		List<NamespaceMetricsSnapshot> namespaces = node.namespaces;

		for (int n = 0; n < namespaces.size(); n++) {
			NamespaceMetricsSnapshot ns = namespaces.get(n);

			if (n > 0) {
				sb.append(",[");
			}

			sb.append(ns.name).append(',');
			// Legacy errors include errors that metrics v3 splits into separate counters.
			sb.append(ns.errors + ns.recordTooBig + ns.deviceOverload);
			sb.append(',');
			sb.append(ns.getTimeouts());
			sb.append(',');
			sb.append(ns.keyBusy);
			sb.append(',');
			sb.append(ns.bytesIn);
			sb.append(',');
			sb.append(ns.bytesOut);
			sb.append(",[");

			int max = LatencyType.getMax();

			for (int i = 0; i < max; i++) {
				if (i > 0) {
					sb.append(',');
				}

				LatencyType type = LatencyType.values()[i];
				LatencySnapshot ls = (type == LatencyType.CONN)? node.latencyConn : ns.latency.get(type);

				sb.append(LatencyType.getString(i));
				sb.append('[');

				for (int j = 0; j < latencyColumns; j++) {
					if (j > 0) {
						sb.append(',');
					}
					sb.append((ls != null && j < ls.buckets.length)? ls.buckets[j] : 0); // Cumulative.
				}
				sb.append(']');
			}
			sb.append("]]");
		}
		sb.append("]]");
	}

	private void writeConn(ConnectionMetricsSnapshot cs) {
		sb.append(cs.inUse);
		sb.append(',');
		sb.append(cs.inPool);
		sb.append(',');
		sb.append(cs.opened); // Cumulative. Not reset on each interval.
		sb.append(',');
		sb.append(cs.closed); // Cumulative. Not reset on each interval.
	}

	private void writeLine() {
		try {
			sb.append(System.lineSeparator());
			writer.write(sb.toString());
			size += sb.length();
			writer.flush();

			if (maxSize > 0 && size >= maxSize) {
				writer.close();
				// This call is recursive since open() calls writeLine() to write the header.
				open();
			}
		}
		catch (IOException ioe) {
			enabled = false;

			try {
				writer.close();
			}
			catch (Throwable t) {
			}
			throw new AerospikeException(ioe);
		}
	}
}
