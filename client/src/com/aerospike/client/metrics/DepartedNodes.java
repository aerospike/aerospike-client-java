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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Final metrics of nodes that left the cluster, keyed by node name. Entries are retained until
 * every periodic exporter has delivered them. For internal use only.
 */
public final class DepartedNodes {
	/**
	 * Maximum number of departed nodes retained.
	 */
	public static final int MAX_SIZE = 256;

	private final LinkedHashMap<String,Entry> map = new LinkedHashMap<>();
	private long nextSeq = 1;
	private boolean truncated;

	/**
	 * Add departed node final metrics.
	 */
	public synchronized void add(String name, NodeMetricsSnapshot snapshot, NodeMetrics metrics) {
		// Replace existing entry for same name so the latest departure is kept.
		map.remove(name);

		if (map.size() >= MAX_SIZE) {
			// Drop oldest entry.
			Iterator<Map.Entry<String,Entry>> it = map.entrySet().iterator();
			it.next();
			it.remove();
			truncated = true;
		}
		map.put(name, new Entry(nextSeq++, snapshot, metrics));
	}

	/**
	 * Node rejoined the cluster. Remove departed entry and return its metrics collector so counters
	 * continue on the live node. Return null if the node is not departed.
	 */
	public synchronized NodeMetrics rejoin(String name) {
		Entry e = map.remove(name);
		return (e != null)? e.metrics : null;
	}

	/**
	 * Return last assigned sequence number.
	 */
	public synchronized long lastSeq() {
		return nextSeq - 1;
	}

	/**
	 * Return departed nodes with sequence number greater than afterSeq and at most maxSeq.
	 */
	public synchronized List<NodeMetricsSnapshot> list(long afterSeq, long maxSeq) {
		if (map.isEmpty()) {
			return Collections.emptyList();
		}

		List<NodeMetricsSnapshot> list = new ArrayList<>(map.size());

		for (Entry e : map.values()) {
			if (e.seq > afterSeq && e.seq <= maxSeq) {
				list.add(e.snapshot);
			}
		}
		list.sort((a, b) -> a.name.compareTo(b.name));
		return Collections.unmodifiableList(list);
	}

	/**
	 * Return all departed nodes.
	 */
	public List<NodeMetricsSnapshot> list() {
		return list(0, Long.MAX_VALUE);
	}

	/**
	 * Return true if departed nodes were dropped because the retention limit was reached.
	 */
	public synchronized boolean isTruncated() {
		return truncated;
	}

	/**
	 * Remove entries delivered by every exporter.
	 */
	public synchronized void drain(long upToSeq) {
		Iterator<Entry> it = map.values().iterator();

		while (it.hasNext()) {
			if (it.next().seq <= upToSeq) {
				it.remove();
			}
		}

		if (map.isEmpty()) {
			truncated = false;
		}
	}

	/**
	 * Remove all entries.
	 */
	public synchronized void clear() {
		map.clear();
		truncated = false;
	}

	private static final class Entry {
		final long seq;
		final NodeMetricsSnapshot snapshot;
		final NodeMetrics metrics;

		Entry(long seq, NodeMetricsSnapshot snapshot, NodeMetrics metrics) {
			this.seq = seq;
			this.snapshot = snapshot;
			this.metrics = metrics;
		}
	}
}
