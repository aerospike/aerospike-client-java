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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.nio.file.Paths;
import java.time.Duration;
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import com.aerospike.client.configuration.YamlConfigProvider;
import com.aerospike.client.configuration.serializers.Configuration;

public class MetricsV3Test {
	//-------------------------------------------------------
	// Histogram
	//-------------------------------------------------------

	@Test
	public void histogramLimits() {
		assertArrayEquals(new long[] {1, 2, 4, 8, 16, 32}, MetricsHistogram.computeLimits(7, 1));
		assertArrayEquals(new long[] {1, 4, 16}, MetricsHistogram.computeLimits(4, 2));
		assertArrayEquals(new long[0], MetricsHistogram.computeLimits(1, 1));
	}

	@Test
	public void histogramBuckets() {
		MetricsHistogram h = new MetricsHistogram(LatencyUnit.MILLISECONDS, 4, 1);

		// Buckets: <=1, >1 (<=2), >2 (<=4), >4.
		h.add(0);
		h.add(1);
		h.add(2);
		h.add(3);
		h.add(4);
		h.add(5);
		h.add(1000);

		LatencySnapshot s = h.snapshot();
		assertArrayEquals(new long[] {2, 1, 2, 2}, s.buckets);
		assertEquals(7, s.count);
		assertEquals(1015, s.sum);
		assertEquals(0, s.min);
		assertEquals(1000, s.max);
	}

	@Test
	public void histogramUnitConversion() {
		MetricsHistogram ms = new MetricsHistogram(LatencyUnit.MILLISECONDS, 7, 1);
		MetricsHistogram us = new MetricsHistogram(LatencyUnit.MICROSECONDS, 7, 1);

		// 2.5 ms truncates to 2 ms and 2500 us.
		ms.addNanos(2_500_000);
		us.addNanos(2_500_000);

		assertEquals(2, ms.snapshot().sum);
		assertEquals(2500, us.snapshot().sum);
	}

	@Test
	public void histogramEmpty() {
		LatencySnapshot s = new MetricsHistogram(LatencyUnit.MILLISECONDS, 3, 1).snapshot();
		assertEquals(0, s.count);
		assertEquals(0, s.min);
		assertEquals(0, s.max);
		assertEquals(3, s.buckets.length);
	}

	//-------------------------------------------------------
	// Sampler
	//-------------------------------------------------------

	@Test
	public void samplerAlwaysAndNever() {
		MetricsPolicy policy = new MetricsPolicy();
		MetricsCollector c = new MetricsCollector(policy);

		c.setSampler(new MetricsSampler(1, 1));
		for (int i = 0; i < 1000; i++) {
			assertTrue(c.sample());
		}

		c.setSampler(new MetricsSampler(10, 0));
		for (int i = 0; i < 1000; i++) {
			assertFalse(c.sample());
		}
	}

	@Test
	public void samplerRate() {
		MetricsCollector c = new MetricsCollector(new MetricsPolicy());
		c.setSampler(new MetricsSampler(4, 1));

		int hits = 0;
		int n = 100_000;

		for (int i = 0; i < n; i++) {
			if (c.sample()) {
				hits++;
			}
		}

		// Expected 25%. Allow wide margin to avoid flaky failures.
		assertTrue("hits=" + hits, hits > n * 0.22 && hits < n * 0.28);
	}

	@Test
	public void samplerValidate() {
		new MetricsSampler(1, 1).validate();
		new MetricsSampler(100, 0).validate();

		assertInvalidSampler(new MetricsSampler(0, 0));
		assertInvalidSampler(new MetricsSampler(10, 11));
		assertInvalidSampler(new MetricsSampler(10, -1));
	}

	@Test
	public void samplerFromProbability() {
		MetricsSampler s = MetricsSampler.fromProbability(0.25);
		assertEquals(1_000_000, s.range);
		assertEquals(250_000, s.threshold);

		try {
			MetricsSampler.fromProbability(1.5);
			fail("Expected exception");
		}
		catch (IllegalArgumentException e) {
		}
	}

	private static void assertInvalidSampler(MetricsSampler s) {
		try {
			s.validate();
			fail("Expected invalid sampler: " + s);
		}
		catch (IllegalArgumentException e) {
		}
	}

	//-------------------------------------------------------
	// Failure classification
	//-------------------------------------------------------

	@Test
	public void failureClassify() {
		assertNull(MetricsFailure.classify(ResultCode.OK, false));
		assertNull(MetricsFailure.classify(ResultCode.KEY_NOT_FOUND_ERROR, false));
		assertNull(MetricsFailure.classify(ResultCode.INVALID_NODE_ERROR, false));
		assertNull(MetricsFailure.classify(ResultCode.MAX_ERROR_RATE, false));
		assertNull(MetricsFailure.classify(ResultCode.NO_MORE_CONNECTIONS, false));

		assertSame(MetricsFailure.CLIENT_TIMEOUT, MetricsFailure.classify(ResultCode.TIMEOUT, true));
		assertSame(MetricsFailure.SERVER_TIMEOUT, MetricsFailure.classify(ResultCode.TIMEOUT, false));
		assertSame(MetricsFailure.KEY_BUSY, MetricsFailure.classify(ResultCode.KEY_BUSY, false));
		assertSame(MetricsFailure.RECORD_TOO_BIG, MetricsFailure.classify(ResultCode.RECORD_TOO_BIG, false));
		assertSame(MetricsFailure.DEVICE_OVERLOAD, MetricsFailure.classify(ResultCode.DEVICE_OVERLOAD, false));
		assertSame(MetricsFailure.ERROR, MetricsFailure.classify(ResultCode.PARAMETER_ERROR, false));
		assertSame(MetricsFailure.ERROR, MetricsFailure.classify(ResultCode.SERVER_NOT_AVAILABLE, false));
		assertSame(MetricsFailure.ERROR, MetricsFailure.classify(ResultCode.CLIENT_ERROR, false));
	}

	//-------------------------------------------------------
	// Departed nodes
	//-------------------------------------------------------

	@Test
	public void departedNodesDeliveryAndDrain() {
		DepartedNodes d = new DepartedNodes();
		assertEquals(0, d.lastSeq());

		d.add("B", node("B"), null);
		d.add("A", node("A"), null);
		assertEquals(2, d.lastSeq());

		List<NodeMetricsSnapshot> all = d.list();
		assertEquals(2, all.size());
		assertEquals("A", all.get(0).name);
		assertEquals("B", all.get(1).name);

		// Exporter that already received seq 1 only gets seq 2.
		List<NodeMetricsSnapshot> rest = d.list(1, d.lastSeq());
		assertEquals(1, rest.size());
		assertEquals("A", rest.get(0).name);

		d.drain(1);
		assertEquals(1, d.list().size());
		d.drain(2);
		assertTrue(d.list().isEmpty());
	}

	@Test
	public void departedNodesCap() {
		DepartedNodes d = new DepartedNodes();

		for (int i = 0; i < DepartedNodes.MAX_SIZE; i++) {
			d.add("N" + i, node("N" + i), null);
		}
		assertFalse(d.isTruncated());

		d.add("X", node("X"), null);
		assertTrue(d.isTruncated());
		assertEquals(DepartedNodes.MAX_SIZE, d.list().size());

		d.drain(d.lastSeq());
		assertFalse(d.isTruncated());
	}

	@Test
	public void departedNodeRejoin() {
		DepartedNodes d = new DepartedNodes();
		NodeMetrics metrics = new NodeMetrics(new MetricsPolicy());

		d.add("A", node("A"), metrics);
		assertSame(metrics, d.rejoin("A"));
		assertNull(d.rejoin("A"));
		assertTrue(d.list().isEmpty());
	}

	private static NodeMetricsSnapshot node(String name) {
		return new NodeMetricsSnapshot(name, "127.0.0.1", 3000, 0, null, null, null,
			Collections.<NamespaceMetricsSnapshot>emptyList());
	}

	//-------------------------------------------------------
	// Policy
	//-------------------------------------------------------

	@Test
	public void policyDefaults() {
		MetricsPolicy p = new MetricsPolicy();
		assertTrue(p.operationalEnabled);
		assertFalse(p.usageEnabled);
		assertSame(LatencyUnit.MILLISECONDS, p.latencyUnit);
		assertNull(p.exporter);
		assertNull(p.exportInterval);
	}

	@Test
	public void policyResolveExporter() {
		MetricsPolicy p = new MetricsPolicy();
		assertSame(MetricsExporterType.FILE, p.resolveExporter());
		assertTrue(p.runsFileWriter());
		assertTrue(p.registeredExportTargets().isEmpty());

		// Omitted exporter: file writer plus registered exporters.
		MetricsExporter e = snapshot -> {};
		p.addExporter(e);
		p.addExporter(e);
		assertEquals(1, p.getExporters().size());
		assertSame(MetricsExporterType.FILE, p.resolveExporter());
		assertTrue(p.runsFileWriter());
		assertEquals(1, p.registeredExportTargets().size());

		// Empty reportDir installs no file writer.
		p.reportDir = "";
		assertFalse(p.runsFileWriter());
		assertEquals(1, p.registeredExportTargets().size());
		p.reportDir = ".";

		p.exporter = MetricsExporterType.FILE;
		assertTrue(p.runsFileWriter());
		assertTrue(p.registeredExportTargets().isEmpty());

		p.exporter = MetricsExporterType.CUSTOM;
		assertFalse(p.runsFileWriter());
		assertEquals(1, p.registeredExportTargets().size());

		p.exporter = MetricsExporterType.NONE;
		assertSame(MetricsExporterType.NONE, p.resolveExporter());
		assertFalse(p.runsFileWriter());
		assertTrue(p.registeredExportTargets().isEmpty());
	}

	@Test
	@SuppressWarnings("deprecation")
	public void policyListenerExportsNothingByDefault() {
		// Apps with a legacy listener do not start writing files or calling registered exporters.
		MetricsPolicy p = new MetricsPolicy();
		p.listener = new MetricsWriter(".");
		p.addExporter(snapshot -> {});
		assertSame(MetricsExporterType.NONE, p.resolveExporter());
		assertFalse(p.runsFileWriter());
		assertTrue(p.registeredExportTargets().isEmpty());
	}

	@Test
	public void policyExportInterval() {
		MetricsPolicy p = new MetricsPolicy();
		p.interval = 30;
		assertEquals(30_000, p.resolveExportIntervalMillis(1000));

		p.exportInterval = Duration.ofSeconds(5);
		assertEquals(5_000, p.resolveExportIntervalMillis(1000));
	}

	@Test
	public void parseDuration() {
		assertEquals(Duration.ofMillis(500), MetricsPolicy.parseDuration("500ms"));
		assertEquals(Duration.ofSeconds(30), MetricsPolicy.parseDuration("30s"));
		assertEquals(Duration.ofSeconds(30), MetricsPolicy.parseDuration("30"));
		assertEquals(Duration.ofMinutes(2), MetricsPolicy.parseDuration("2m"));
		assertEquals(Duration.ofHours(1), MetricsPolicy.parseDuration("1h"));
	}

	@Test
	public void parseSize() {
		assertEquals(0, MetricsPolicy.parseSize("0"));
		assertEquals(100, MetricsPolicy.parseSize("100b"));
		assertEquals(2048, MetricsPolicy.parseSize("2kb"));
		assertEquals(10L * 1024 * 1024, MetricsPolicy.parseSize("10mb"));
		assertEquals(1024L * 1024 * 1024, MetricsPolicy.parseSize("1gb"));
	}

	//-------------------------------------------------------
	// YAML
	//-------------------------------------------------------

	@Test
	public void yamlV3() throws Exception {
		MetricsPolicy p = new MetricsPolicy(new MetricsPolicy(), config("metrics-v3"), false);

		assertTrue(p.operationalEnabled);
		assertTrue(p.usageEnabled);
		assertEquals(Duration.ofSeconds(30), p.exportInterval);
		assertSame(MetricsExporterType.FILE, p.exporter);
		assertEquals("/tmp/metrics", p.reportDir);
		assertEquals(10L * 1024 * 1024, p.reportSizeLimit);
		assertEquals("us-west", p.labels.get("region"));
		assertSame(LatencyUnit.MICROSECONDS, p.latencyUnit);
		assertEquals(10, p.latencyColumns);
		assertEquals(2, p.latencyShift);
		assertEquals(100, p.sampler.range);
		assertEquals(25, p.sampler.threshold);
	}

	@Test
	public void yamlV3MasterOnly() throws Exception {
		// Metrics v3 'enabled' does not turn on extended tiers.
		MetricsPolicy p = new MetricsPolicy(new MetricsPolicy(), config("metrics-v3-master-only"), false);
		assertFalse(p.operationalEnabled);
		assertFalse(p.usageEnabled);

		// The current directory default is kept only for the legacy enable path.
		assertEquals("", p.reportDir);
		assertFalse(p.runsFileWriter());
	}

	@Test
	public void yamlLegacyEnable() throws Exception {
		// Legacy 'enable' maps to operational on, usage off.
		MetricsPolicy p = new MetricsPolicy(new MetricsPolicy(), config("metrics-legacy-enable"), false);
		assertTrue(p.operationalEnabled);
		assertFalse(p.usageEnabled);
		assertEquals(8, p.latencyColumns);
		assertEquals(3, p.latencyShift);
		assertFalse(p.isMetricsRestartRequired());
		assertEquals(".", p.reportDir);
	}

	@Test
	public void yamlShapeChangeRequiresRestart() throws Exception {
		MetricsPolicy p = new MetricsPolicy(new MetricsPolicy(), config("metrics-legacy-enable"), true);
		assertTrue(p.isMetricsRestartRequired());
	}

	@Test
	public void yamlEnableAndEnabled() throws Exception {
		try {
			new MetricsPolicy(new MetricsPolicy(), config("metrics-enable-and-enabled"), false);
			fail("Expected exception");
		}
		catch (AerospikeException ae) {
			assertEquals(ResultCode.PARAMETER_ERROR, ae.getResultCode());
		}
	}

	private static Configuration config(String name) throws Exception {
		String path = Paths.get(MetricsV3Test.class.getResource("/yaml-config/" + name + ".yaml").toURI()).toString();
		return YamlConfigProvider.getConfigProvider(path).fetchConfiguration();
	}
}
