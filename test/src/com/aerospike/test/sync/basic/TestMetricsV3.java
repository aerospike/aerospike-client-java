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

import java.io.File;
import java.io.FileWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.Test;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.Host;
import com.aerospike.client.Key;
import com.aerospike.client.ResultCode;
import com.aerospike.client.metrics.LatencyUnit;
import com.aerospike.client.metrics.MetricsExporterType;
import com.aerospike.client.metrics.MetricsPolicy;
import com.aerospike.client.metrics.MetricsSampler;
import com.aerospike.client.metrics.MetricsSnapshot;
import com.aerospike.client.metrics.NamespaceMetricsSnapshot;
import com.aerospike.client.metrics.NodeMetricsSnapshot;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.query.RecordSet;
import com.aerospike.client.query.Statement;
import com.aerospike.test.sync.TestSync;
import com.aerospike.test.util.Args;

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

	@Test
	public void fileExporterDefault() throws Exception {
		Path dir = Files.createTempDirectory("metricsv3");

		try {
			// Exporter omitted and no listener resolves to the file exporter.
			MetricsPolicy policy = newPolicy();
			policy.exporter = null;
			policy.reportDir = dir.toString();
			client.enableMetrics(policy);

			runWorkload();

			// Disable performs a final export and closes the client owned file writer.
			client.disableMetrics();

			File[] files = dir.toFile().listFiles((d, name) -> name.startsWith("metrics-") && name.endsWith(".log"));
			assertNotNull(files);
			assertEquals(1, files.length);

			List<String> lines = Files.readAllLines(files[0].toPath(), StandardCharsets.UTF_8);
			assertTrue(lines.size() >= 2);

			// Legacy file grammar is unchanged.
			String header = lines.get(0);
			assertTrue(header, header.contains(" header(2) cluster[name,clientType,clientVersion,appId,label[],cpu,mem," +
				"recoverQueueSize,invalidNodeCount,commandCount,retryCount,delayQueueTimeoutCount,eventloop[],node[]]"));
			assertTrue(header, header.contains(" namespace[name,errors,timeouts,keyBusy,bytesIn,bytesOut,latency[]]"));
			assertTrue(header, header.contains(" latency(" + policy.latencyColumns + ',' + policy.latencyShift + ")"));

			String data = lines.get(lines.size() - 1);
			assertTrue(data, data.contains(" cluster["));
			assertTrue(data, data.contains("," + MetricsSnapshot.CLIENT_TYPE + ","));
			assertTrue(data, data.contains("[" + args.namespace + ","));

			// No metrics v3 only segments on the legacy line.
			for (String line : lines) {
				assertFalse(line, line.contains("recordTooBig"));
				assertFalse(line, line.contains("deviceOverload"));
				assertFalse(line, line.contains("validation"));
			}
		}
		finally {
			deleteDir(dir.toFile());
		}
	}

	@Test
	public void omittedExporterRunsFileAndRegistered() throws Exception {
		Path dir = Files.createTempDirectory("metricsv3");

		try {
			// Exporter omitted: the file writer runs and registered exporters are also called.
			List<MetricsSnapshot> received = new CopyOnWriteArrayList<>();
			MetricsPolicy policy = newPolicy();
			policy.exporter = null;
			policy.reportDir = dir.toString();
			policy.addExporter(received::add);
			client.enableMetrics(policy);

			runWorkload();
			client.disableMetrics();

			assertFalse(received.isEmpty());

			File[] files = dir.toFile().listFiles((d, name) -> name.startsWith("metrics-") && name.endsWith(".log"));
			assertNotNull(files);
			assertEquals(1, files.length);
			assertTrue(Files.readAllLines(files[0].toPath(), StandardCharsets.UTF_8).size() >= 2);
		}
		finally {
			deleteDir(dir.toFile());
		}
	}

	@Test
	public void exporterSuspension() throws Exception {
		AtomicInteger failing = new AtomicInteger();
		AtomicInteger healthy = new AtomicInteger();

		MetricsPolicy policy = newPolicy();
		policy.exporter = MetricsExporterType.CUSTOM;
		policy.exportInterval = Duration.ofMillis(50);
		policy.addExporter(snapshot -> {
			failing.incrementAndGet();
			throw new RuntimeException("exporter failure");
		});
		policy.addExporter(snapshot -> healthy.incrementAndGet());
		client.enableMetrics(policy);

		Thread.sleep(2000);
		client.disableMetrics();

		// About 40 cycles. Failing exporter runs 3 times, is suspended, then retried every 10th cycle.
		int h = healthy.get();
		int f = failing.get();
		assertTrue("healthy=" + h, h >= 20);
		assertTrue("failing=" + f + " healthy=" + h, f >= 4 && f <= 3 + (h / 10) + 2);
	}

	@Test
	public void exporterResume() throws Exception {
		AtomicInteger calls = new AtomicInteger();
		AtomicInteger healthy = new AtomicInteger();

		MetricsPolicy policy = newPolicy();
		policy.exporter = MetricsExporterType.CUSTOM;
		policy.exportInterval = Duration.ofMillis(50);
		policy.addExporter(snapshot -> {
			if (calls.incrementAndGet() <= 3) {
				throw new RuntimeException("exporter failure");
			}
		});
		policy.addExporter(snapshot -> healthy.incrementAndGet());
		client.enableMetrics(policy);

		Thread.sleep(2000);
		client.disableMetrics();

		// Suspended after 3 failures, retried on the 10th cycle, then called every cycle again.
		int h = healthy.get();
		int c = calls.get();
		assertTrue("healthy=" + h, h >= 20);
		assertTrue("calls=" + c + " healthy=" + h, c >= h - 12 && c < h);
	}

	@Test
	public void connectionMetrics() throws Exception {
		ClientPolicy cp = new ClientPolicy();
		Args.Instance.setClientPolicy(cp);
		cp.minConnsPerNode = 0;
		cp.maxSocketIdle = 1;

		try (AerospikeClient c = new AerospikeClient(cp, Host.parseHosts(args.host, args.port))) {
			c.enableMetrics(newPolicy());

			Key key = new Key(args.namespace, args.set, "mv3conn");
			c.put(null, key, new Bin(binName, 1));

			MetricsSnapshot s = c.getMetricsSnapshot();
			long opened = 0;
			long connLatency = 0;

			for (NodeMetricsSnapshot node : s.nodes) {
				opened += node.connections.opened;
				connLatency += node.latencyConn.count;
			}
			assertTrue("opened=" + opened, opened >= 1);
			assertTrue("connLatency=" + connLatency, connLatency >= 1);

			// Pooled connection exceeds maxSocketIdle and is closed as idle on the next checkout.
			Thread.sleep(2500);
			c.get(null, key);

			s = c.getMetricsSnapshot();
			long closedIdle = 0;

			for (NodeMetricsSnapshot node : s.nodes) {
				closedIdle += node.connections.closedIdle;
			}
			assertTrue("closedIdle=" + closedIdle, closedIdle >= 1);
		}
	}

	@Test
	public void yamlReload() throws Exception {
		String prop = "AEROSPIKE_CLIENT_CONFIG_SYS_PROP";
		String saved = System.getProperty(prop);
		Path dir = Files.createTempDirectory("metricsv3yaml");
		File file = new File(dir.toFile(), "metrics.yaml");

		try {
			writeYaml(file, "enabled: true", 7, 0);
			System.setProperty(prop, file.getAbsolutePath());

			ClientPolicy cp = new ClientPolicy();
			Args.Instance.setClientPolicy(cp);
			cp.tendInterval = 250;

			try (AerospikeClient c = new AerospikeClient(cp, Host.parseHosts(args.host, args.port))) {
				// Enabled from YAML at client start. Operational tier is on.
				MetricsSnapshot s = c.getMetricsSnapshot();
				assertTrue(s.metricsEnabled);
				assertTrue(s.operationalMetricsEnabled);
				assertFalse(s.usageMetricsEnabled);
				assertEquals(7, s.latencyColumns);

				// Disable through YAML.
				writeYaml(file, "enabled: false", 7, 2000);
				waitFor(() -> ! c.getMetricsSnapshot().metricsEnabled);

				// Enable again with a new histogram shape.
				writeYaml(file, "enabled: true", 9, 4000);
				waitFor(() -> c.getMetricsSnapshot().metricsEnabled);
				assertEquals(9, c.getMetricsSnapshot().latencyColumns);

				// Shape change while enabled restarts metrics with the new shape.
				writeYaml(file, "enabled: true", 5, 6000);
				waitFor(() -> c.getMetricsSnapshot().latencyColumns == 5);
				assertTrue(c.getMetricsSnapshot().metricsEnabled);
			}
		}
		finally {
			if (saved == null) {
				System.clearProperty(prop);
			}
			else {
				System.setProperty(prop, saved);
			}
			deleteDir(dir.toFile());
		}
	}

	private static void writeYaml(File file, String enabled, int columns, long mtimeOffset) throws Exception {
		try (FileWriter w = new FileWriter(file, false)) {
			w.write("version: 1.2.0\n");
			w.write("static:\n");
			w.write("  client:\n");
			w.write("    config_interval: 250\n");
			w.write("dynamic:\n");
			w.write("  metrics:\n");
			w.write("    " + enabled + "\n");
			w.write("    exporter: none\n");
			w.write("    extended:\n");
			w.write("      operational:\n");
			w.write("        enabled: true\n");
			w.write("        latency_columns: " + columns + "\n");
		}
		// Reload is detected by file modification time.
		file.setLastModified(System.currentTimeMillis() + mtimeOffset);
	}

	private interface Condition {
		boolean met();
	}

	private static void waitFor(Condition c) throws Exception {
		long end = System.currentTimeMillis() + 10000;

		while (System.currentTimeMillis() < end) {
			if (c.met()) {
				return;
			}
			Thread.sleep(100);
		}
		fail("Condition not met within 10 seconds");
	}

	private static void deleteDir(File dir) {
		File[] files = dir.listFiles();

		if (files != null) {
			for (File f : files) {
				f.delete();
			}
		}
		dir.delete();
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
