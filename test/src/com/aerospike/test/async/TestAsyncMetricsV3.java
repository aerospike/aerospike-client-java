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
package com.aerospike.test.async;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.listener.RecordArrayListener;
import com.aerospike.client.listener.RecordListener;
import com.aerospike.client.listener.RecordSequenceListener;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.client.metrics.MetricsExporterType;
import com.aerospike.client.metrics.MetricsPolicy;
import com.aerospike.client.metrics.MetricsSnapshot;
import com.aerospike.client.metrics.NamespaceMetricsSnapshot;
import com.aerospike.client.metrics.NodeMetricsSnapshot;
import com.aerospike.client.query.Statement;

public class TestAsyncMetricsV3 extends TestAsync {
	private static final String binName = "amv3bin";
	private static final int size = 20;

	@After
	public void disable() {
		client.disableMetrics();
	}

	@Test
	public void asyncOperationalAndUsage() throws Exception {
		MetricsPolicy policy = new MetricsPolicy();
		policy.exporter = MetricsExporterType.NONE;
		policy.exportInterval = Duration.ofSeconds(60);
		policy.usageEnabled = true;
		client.enableMetrics(policy);

		Key[] keys = new Key[size];
		AtomicReference<AerospikeException> error = new AtomicReference<AerospikeException>();

		// Puts.
		CountDownLatch puts = new CountDownLatch(size);

		for (int i = 0; i < size; i++) {
			keys[i] = new Key(args.namespace, args.set, "amv3key" + i);
			client.put(eventLoop, new WriteListener() {
				public void onSuccess(Key key) {
					puts.countDown();
				}

				public void onFailure(AerospikeException e) {
					error.set(e);
					puts.countDown();
				}
			}, null, keys[i], new Bin(binName, i));
		}
		Assert.assertTrue(puts.await(10, TimeUnit.SECONDS));

		// Gets.
		CountDownLatch gets = new CountDownLatch(size);

		for (int i = 0; i < size; i++) {
			client.get(eventLoop, new RecordListener() {
				public void onSuccess(Key key, Record record) {
					gets.countDown();
				}

				public void onFailure(AerospikeException e) {
					error.set(e);
					gets.countDown();
				}
			}, null, keys[i]);
		}
		Assert.assertTrue(gets.await(10, TimeUnit.SECONDS));

		// Batch.
		CountDownLatch batch = new CountDownLatch(1);

		client.get(eventLoop, new RecordArrayListener() {
			public void onSuccess(Key[] keys, Record[] records) {
				batch.countDown();
			}

			public void onFailure(AerospikeException e) {
				error.set(e);
				batch.countDown();
			}
		}, null, keys);
		Assert.assertTrue(batch.await(10, TimeUnit.SECONDS));

		// Query.
		CountDownLatch query = new CountDownLatch(1);
		Statement stmt = new Statement();
		stmt.setNamespace(args.namespace);
		stmt.setSetName(args.set);
		stmt.setMaxRecords(5);

		client.query(eventLoop, new RecordSequenceListener() {
			public void onRecord(Key key, Record record) {
			}

			public void onSuccess() {
				query.countDown();
			}

			public void onFailure(AerospikeException e) {
				error.set(e);
				query.countDown();
			}
		}, null, stmt);
		Assert.assertTrue(query.await(10, TimeUnit.SECONDS));

		Assert.assertNull(error.get());

		MetricsSnapshot s = client.getMetricsSnapshot();
		Assert.assertTrue(s.operationalMetricsEnabled);
		Assert.assertTrue(s.usageMetricsEnabled);

		Assert.assertTrue("commandCount=" + s.cluster.commandCount, s.cluster.commandCount >= size * 2 + 2);
		Assert.assertTrue(s.cluster.latency.write.count >= size);
		Assert.assertTrue(s.cluster.latency.read.count >= size);
		Assert.assertTrue(s.cluster.latency.batch.count >= 1);
		Assert.assertTrue(s.cluster.latency.query.count >= 1);

		Assert.assertTrue("apiDeferred=" + s.usage.apiDeferred, s.usage.apiDeferred >= size * 2 + 2);
		Assert.assertEquals(0, s.usage.apiBlocking);
		Assert.assertTrue(s.usage.shapePoint >= size * 2);
		Assert.assertTrue(s.usage.shapeBatch >= 1);
		Assert.assertTrue(s.usage.shapeQuery >= 1);

		NamespaceMetricsSnapshot ns = null;

		for (NodeMetricsSnapshot node : s.nodes) {
			for (NamespaceMetricsSnapshot n : node.namespaces) {
				if (n.name.equals(args.namespace)) {
					ns = n;
				}
			}
		}
		Assert.assertTrue("namespace " + args.namespace + " not found", ns != null);
		Assert.assertTrue(ns.latency.write.count > 0);
		Assert.assertTrue(ns.latency.read.count > 0);
		Assert.assertTrue(ns.bytesOut > 0);
		Assert.assertTrue(ns.bytesIn > 0);
	}
}
