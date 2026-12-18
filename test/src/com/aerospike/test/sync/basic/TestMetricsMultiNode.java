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
package com.aerospike.test.sync.basic;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import com.aerospike.client.Bin;
import com.aerospike.client.Key;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.metrics.LatencyUnit;
import com.aerospike.client.metrics.MetricsExporterType;
import com.aerospike.client.metrics.MetricsPolicy;
import com.aerospike.client.metrics.MetricsSnapshot;
import com.aerospike.client.metrics.NamespaceMetricsSnapshot;
import com.aerospike.client.metrics.NodeMetricsSnapshot;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.test.sync.TestSync;

/**
 * Metrics latency scopes on a multi-node cluster. Skipped when the cluster has fewer than 2 nodes.
 */
public class TestMetricsMultiNode extends TestSync {
	private static final String binName = "mnbin";
	private static final int size = 200;

	@Before
	public void requireMultiNode() {
		Assume.assumeTrue("Requires a cluster with at least 2 nodes", client.getNodes().length >= 2);
	}

	@After
	public void disable() {
		client.disableMetrics();
	}

	@Test
	public void latencyScopes() {
		MetricsPolicy policy = new MetricsPolicy();
		policy.exporter = MetricsExporterType.NONE;
		policy.exportInterval = Duration.ofSeconds(60);
		policy.latencyUnit = LatencyUnit.MICROSECONDS;
		client.enableMetrics(policy);

		Key[] keys = new Key[size];

		for (int i = 0; i < size; i++) {
			keys[i] = new Key(args.namespace, args.set, "mnkey" + i);
			client.put(null, keys[i], new Bin(binName, i));
		}

		for (int i = 0; i < size; i++) {
			client.get(null, keys[i]);
		}

		// One batch call that fans out to every node.
		BatchPolicy bp = new BatchPolicy();
		bp.maxConcurrentThreads = 0;
		client.get(bp, keys);

		MetricsSnapshot s = client.getMetricsSnapshot();
		Node[] nodes = client.getNodes();
		assertEquals(nodes.length, s.nodes.size());

		long nsWrites = 0;
		long nsReads = 0;
		long nsBatches = 0;
		Set<String> nodesWithReads = new HashSet<String>();

		for (NodeMetricsSnapshot node : s.nodes) {
			// Connection latency is node scoped.
			assertNotNull(node.latencyConn);

			NamespaceMetricsSnapshot ns = find(node);

			if (ns == null) {
				continue;
			}
			nsWrites += ns.latency.write.count;
			nsReads += ns.latency.read.count;
			nsBatches += ns.latency.batch.count;

			if (ns.latency.read.count > 0) {
				nodesWithReads.add(node.name);
			}
		}

		// Point commands spread across all nodes.
		assertEquals("nodes with reads " + nodesWithReads, nodes.length, nodesWithReads.size());

		// Without retries each point call is one request: cluster scope equals the sum over nodes.
		assertEquals(s.cluster.commandRetries, 0);
		assertEquals(s.cluster.latency.write.count, nsWrites);
		assertEquals(s.cluster.latency.read.count, nsReads);

		// Batch: one cluster-scope sample per call, one namespace sample per node request.
		assertEquals(1, s.cluster.latency.batch.count);
		assertEquals(nodes.length, nsBatches);
	}

	private static NamespaceMetricsSnapshot find(NodeMetricsSnapshot node) {
		for (NamespaceMetricsSnapshot ns : node.namespaces) {
			if (ns.name.equals(args.namespace)) {
				return ns;
			}
		}
		return null;
	}
}
