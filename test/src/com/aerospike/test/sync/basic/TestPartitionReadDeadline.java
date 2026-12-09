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
package com.aerospike.test.sync.basic;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.Host;
import com.aerospike.client.Key;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.cluster.Partition;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.policy.QueryPolicy;
import com.aerospike.client.policy.ScanPolicy;
import com.aerospike.client.query.PartitionFilter;
import com.aerospike.client.query.RecordSet;
import com.aerospike.client.query.Statement;
import com.aerospike.test.sync.TestSync;

/**
 * Sync partition scan and query response reads are bounded by totalTimeout when the
 * server response trickles in slower than the socket timeout would ever detect.
 */
public class TestPartitionReadDeadline extends TestSync {
	private static final String SET_NAME = "partreaddeadline";
	private static final String BIN_NAME = "prdbin";
	private static final int KEY_COUNT = 3;
	private static final int TOTAL_TIMEOUT_MS = 500;
	private static final int MAX_ELAPSED_MS = 2000;

	private static TestReadDeadline.SlowProxy proxy;
	private static AerospikeClient proxyClient;
	private static Key[] keys;
	private static int partitionId;

	@BeforeClass
	public static void prepare() throws Exception {
		Assume.assumeTrue("Proxy inspects clear-text frames", args.tlsPolicy == null);

		Host host = Host.parseHosts(args.host, args.port)[0];
		proxy = new TestReadDeadline.SlowProxy(host.name, host.port);

		ClientPolicy policy = new ClientPolicy();
		args.setClientPolicy(policy);
		proxyClient = new AerospikeClient(policy, new Host("127.0.0.1", proxy.getPort()));

		Node[] nodes = proxyClient.getNodes();

		for (Node node : nodes) {
			if (node.getHost().port != proxy.getPort()) {
				fail("Node " + node + " bypasses the proxy: cluster must be a single node reachable only through the seed");
			}
		}

		// Keep every record in one partition so the slowed response stays small.
		keys = new Key[KEY_COUNT];
		keys[0] = new Key(args.namespace, SET_NAME, "partreaddeadline0");
		partitionId = Partition.getPartitionId(keys[0].digest);

		int count = 1;

		for (int i = 1; count < KEY_COUNT; i++) {
			Key key = new Key(args.namespace, SET_NAME, "partreaddeadline" + i);

			if (Partition.getPartitionId(key.digest) == partitionId) {
				keys[count++] = key;
			}
		}

		for (int i = 0; i < KEY_COUNT; i++) {
			client.put(null, keys[i], new Bin(BIN_NAME, i));
		}
	}

	@AfterClass
	public static void cleanup() {
		if (proxy != null) {
			proxy.armed = false;
		}

		if (proxyClient != null) {
			proxyClient.close();
		}

		if (proxy != null) {
			proxy.close();
		}

		if (keys != null) {
			for (Key key : keys) {
				if (key != null) {
					client.delete(null, key);
				}
			}
		}
	}

	@Before
	public void arm() {
		proxy.armed = true;
	}

	@After
	public void disarm() {
		proxy.armed = false;
	}

	@Test
	public void scanTimesOut() {
		ScanPolicy policy = new ScanPolicy(proxyClient.getScanPolicyDefault());
		policy.totalTimeout = TOTAL_TIMEOUT_MS;

		AtomicInteger count = new AtomicInteger();
		long begin = System.nanoTime();

		try {
			proxyClient.scanPartitions(policy, PartitionFilter.id(partitionId), args.namespace, SET_NAME,
				(key, rec) -> count.incrementAndGet());
			fail("Expected timeout. Received " + count.get() + " records after " + elapsedMillis(begin) + " ms");
		}
		catch (AerospikeException.Timeout te) {
			assertElapsed(begin);
		}
	}

	@Test
	public void scanWithoutTotalTimeoutCompletes() {
		ScanPolicy policy = new ScanPolicy(proxyClient.getScanPolicyDefault());
		policy.totalTimeout = 0;

		Set<Object> received = ConcurrentHashMap.newKeySet();

		proxyClient.scanPartitions(policy, PartitionFilter.id(partitionId), args.namespace, SET_NAME,
			(key, rec) -> received.add(rec.getValue(BIN_NAME)));

		assertEquals(KEY_COUNT, received.size());

		for (int i = 0; i < KEY_COUNT; i++) {
			assertTrue("Missing record " + i, received.contains((long)i));
		}
	}

	@Test
	public void queryRecordSetTimesOut() {
		QueryPolicy policy = new QueryPolicy(proxyClient.getQueryPolicyDefault());
		policy.totalTimeout = TOTAL_TIMEOUT_MS;

		Statement stmt = new Statement();
		stmt.setNamespace(args.namespace);
		stmt.setSetName(SET_NAME);

		int count = 0;
		long begin = System.nanoTime();

		try {
			RecordSet rs = proxyClient.queryPartitions(policy, stmt, PartitionFilter.id(partitionId));

			try {
				while (rs.next()) {
					count++;
				}
			}
			finally {
				rs.close();
			}
			fail("Expected timeout. Received " + count + " records after " + elapsedMillis(begin) + " ms");
		}
		catch (AerospikeException.Timeout te) {
			assertElapsed(begin);
		}
	}

	@Test
	public void queryListenerTimesOut() {
		QueryPolicy policy = new QueryPolicy(proxyClient.getQueryPolicyDefault());
		policy.totalTimeout = TOTAL_TIMEOUT_MS;

		Statement stmt = new Statement();
		stmt.setNamespace(args.namespace);
		stmt.setSetName(SET_NAME);

		AtomicInteger count = new AtomicInteger();
		long begin = System.nanoTime();

		try {
			proxyClient.query(policy, stmt, PartitionFilter.id(partitionId), (key, rec) -> count.incrementAndGet());
			fail("Expected timeout. Received " + count.get() + " records after " + elapsedMillis(begin) + " ms");
		}
		catch (AerospikeException.Timeout te) {
			assertElapsed(begin);
		}
	}

	private static void assertElapsed(long begin) {
		long elapsed = elapsedMillis(begin);
		assertTrue("Timeout took " + elapsed + " ms", elapsed < MAX_ELAPSED_MS);
	}

	private static long elapsedMillis(long begin) {
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
	}
}
