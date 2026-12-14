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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.After;
import org.junit.Test;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.Key;
import com.aerospike.client.ResultCode;
import com.aerospike.client.metrics.LatencyUnit;
import com.aerospike.client.metrics.MetricsExporterType;
import com.aerospike.client.metrics.MetricsPolicy;
import com.aerospike.client.metrics.MetricsSampler;
import com.aerospike.client.metrics.MetricsSnapshot;
import com.aerospike.client.metrics.NamespaceMetricsSnapshot;
import com.aerospike.client.metrics.NodeMetricsSnapshot;
import com.aerospike.client.query.RecordSet;
import com.aerospike.client.query.Statement;
import com.aerospike.test.sync.TestSync;

public class TestMetricsV3 extends TestSync {
	private static final String binName = "mv3bin";
	private static final int size = 20;

	@After
	public void disable() {
		client.disableMetrics();
	}

	@Test
	public void disabledSnapshot() {
		client.disableMetrics();
		MetricsSnapshot s = client.getMetricsSnapshot();
		assertFalse(s.metricsEnabled);
		assertFalse(s.operationalMetricsEnabled);
		assertFalse(s.usageMetricsEnabled);
		assertEquals(MetricsSnapshot.CLIENT_TYPE, s.clientType);
	}

	@Test
	public void operationalAndUsage() {
		MetricsPolicy policy = newPolicy();
		policy.usageEnabled = true;
		client.enableMetrics(policy);

		runWorkload();

		MetricsSnapshot s = client.getMetricsSnapshot();
		assertTrue(s.metricsEnabled);
		assertTrue(s.operationalMetricsEnabled);
		assertTrue(s.usageMetricsEnabled);
		assertEquals(LatencyUnit.MICROSECONDS, s.latencyUnit);

		// size puts + size gets + 1 batch + 1 query.
		assertTrue("commandCount=" + s.cluster.commandCount, s.cluster.commandCount >= size * 2 + 2);
		assertTrue(s.cluster.latency.write.count >= size);
		assertTrue(s.cluster.latency.read.count >= size);
		assertTrue(s.cluster.latency.batch.count >= 1);
		assertTrue(s.cluster.latency.query.count >= 1);

		assertTrue(s.usage.apiBlocking >= size * 2 + 2);
		assertTrue(s.usage.shapePoint >= size * 2);
		assertTrue(s.usage.shapeBatch >= 1);
		assertTrue(s.usage.shapeQuery >= 1);

		NamespaceMetricsSnapshot ns = findNamespace(s);
		assertNotNull("namespace " + args.namespace + " not found in node metrics", ns);
		assertTrue(ns.latency.write.count > 0);
		assertTrue(ns.latency.read.count > 0);
		assertTrue(ns.bytesOut > 0);
		assertTrue(ns.bytesIn > 0);
	}

	@Test
	public void usageOnly() {
		MetricsPolicy policy = newPolicy();
		policy.operationalEnabled = false;
		policy.usageEnabled = true;
		client.enableMetrics(policy);

		runWorkload();

		MetricsSnapshot s = client.getMetricsSnapshot();
		assertFalse(s.operationalMetricsEnabled);
		assertTrue(s.usageMetricsEnabled);
		assertEquals(0, s.cluster.commandCount);
		assertTrue(s.usage.apiBlocking >= size * 2 + 2);
	}

	@Test
	public void samplerNever() {
		MetricsPolicy policy = newPolicy();
		policy.sampler = new MetricsSampler(10, 0);
		client.enableMetrics(policy);

		runWorkload();

		MetricsSnapshot s = client.getMetricsSnapshot();
		assertEquals(0, s.cluster.commandCount);
		assertEquals(0, s.cluster.latency.read.count);
		assertEquals(0, s.cluster.latency.write.count);
	}

	@Test
	public void customExporter() {
		List<MetricsSnapshot> received = new CopyOnWriteArrayList<MetricsSnapshot>();
		MetricsPolicy policy = newPolicy();
		policy.exporter = MetricsExporterType.CUSTOM;
		policy.addExporter(received::add);
		client.enableMetrics(policy);

		runWorkload();

		// Disable performs a final export.
		client.disableMetrics();
		assertFalse(received.isEmpty());

		MetricsSnapshot last = received.get(received.size() - 1);
		assertTrue(last.metricsEnabled);
		assertTrue(last.cluster.commandCount >= size * 2 + 2);
	}

	@Test
	public void reentrantDisableFromExporter() {
		List<AerospikeException> errors = new CopyOnWriteArrayList<AerospikeException>();
		MetricsPolicy policy = newPolicy();
		policy.exporter = MetricsExporterType.CUSTOM;
		policy.addExporter(snapshot -> {
			try {
				client.disableMetrics();
			}
			catch (AerospikeException ae) {
				errors.add(ae);
			}
		});
		client.enableMetrics(policy);
		client.disableMetrics();

		assertFalse(errors.isEmpty());
		assertEquals(ResultCode.PARAMETER_ERROR, errors.get(0).getResultCode());
	}

	@Test
	public void invalidSampler() {
		MetricsPolicy policy = newPolicy();
		policy.sampler = new MetricsSampler(10, 11);

		try {
			client.enableMetrics(policy);
			fail("Expected exception");
		}
		catch (RuntimeException e) {
		}
	}

	private static MetricsPolicy newPolicy() {
		MetricsPolicy policy = new MetricsPolicy();
		policy.exporter = MetricsExporterType.NONE;
		policy.exportInterval = Duration.ofSeconds(60);
		policy.latencyUnit = LatencyUnit.MICROSECONDS;
		return policy;
	}

	private void runWorkload() {
		Key[] keys = new Key[size];

		for (int i = 0; i < size; i++) {
			keys[i] = new Key(args.namespace, args.set, "mv3key" + i);
			client.put(null, keys[i], new Bin(binName, i));
		}

		for (int i = 0; i < size; i++) {
			client.get(null, keys[i]);
		}

		client.get(null, keys);

		Statement stmt = new Statement();
		stmt.setNamespace(args.namespace);
		stmt.setSetName(args.set);
		stmt.setMaxRecords(5);

		try (RecordSet rs = client.query(null, stmt)) {
			while (rs.next()) {
			}
		}
	}

	private static NamespaceMetricsSnapshot findNamespace(MetricsSnapshot s) {
		for (NodeMetricsSnapshot node : s.nodes) {
			for (NamespaceMetricsSnapshot ns : node.namespaces) {
				if (ns.name.equals(args.namespace)) {
					return ns;
				}
			}
		}
		return null;
	}
}
