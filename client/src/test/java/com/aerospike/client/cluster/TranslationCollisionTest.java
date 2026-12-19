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
package com.aerospike.client.cluster;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.Host;
import com.aerospike.client.Log;
import com.aerospike.client.ResultCode;
import com.aerospike.client.TestMaps;
import com.aerospike.client.command.Buffer;
import com.aerospike.client.discovery.AddressTranslator;
import com.aerospike.client.discovery.Endpoint;
import com.aerospike.client.discovery.PassThroughAddressTranslator;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.util.ClientThreads;
import com.aerospike.client.util.Version;

public class TranslationCollisionTest {
	private static final String SKIP = "Skip address ";
	private final List<LogEntry> logs = new ArrayList<>();
	private final List<FakeNode> servers = new ArrayList<>();
	private final List<Node> nodes = new ArrayList<>();
	private AerospikeClient client;
	private Thread testThread;

	private static final class LogEntry {
		final Log.Level level;
		final String message;

		LogEntry(Log.Level level, String message) {
			this.level = level;
			this.message = message;
		}
	}

	static final class OneAddressTranslator implements AddressTranslator {
		private final int port;

		OneAddressTranslator(int port) {
			this.port = port;
		}

		@Override
		public Optional<Host> translate(Endpoint advertised) {
			return Optional.of(new Host("127.0.0.1", port));
		}
	}

	@Before
	public void setUp() {
		testThread = Thread.currentThread();
		ClientThreads.awaitExit();
		Log.setLevel(Log.Level.INFO);
		Log.setCallback((level, message) -> {
			if (Thread.currentThread() == testThread) {
				synchronized (logs) {
					logs.add(new LogEntry(level, message));
				}
			}
		});
	}

	@After
	public void tearDown() throws Exception {
		Log.setCallback(null);
		Log.setLevel(Log.Level.INFO);

		for (Node node : nodes) {
			node.close();
		}

		if (client != null) {
			client.close();
		}

		for (FakeNode server : servers) {
			server.close();
		}
		ClientThreads.awaitExit();
	}

	@Test
	public void staticMapCollisionInOneReplyCreatesNeither() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:" + b.port() + "]],[BB9C,,[10.0.0.3:" + b.port() + "]]]");
		ClientPolicy policy = policy();
		policy.ipMap = TestMaps.of("10.0.0.2", "127.0.0.1", "10.0.0.3", "127.0.0.1");
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);

		assertTrue(peers.nodes.isEmpty());
		assertEquals(0, b.accepted.get());
		assertEquals(-1, seed.getPeersGeneration());
		assertEquals(2, collisions().size());

		for (String message : collisions()) {
			assertNames(message, "BB9B", "BB9C", "127.0.0.1:" + b.port(), "static-map", "Give each node its own reachable address or mapping");
		}
		assertEquals(2, skips(Log.Level.WARN).size());
		assertEquals(Collections.emptyList(), skips(Log.Level.INFO));
	}

	@Test
	public void customTranslatorCollisionNamesClass() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:3000]],[BB9C,,[10.0.0.3:3000]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = new OneAddressTranslator(b.port());
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);

		assertTrue(peers.nodes.isEmpty());
		assertEquals(0, b.accepted.get());
		assertEquals(2, collisions().size());

		for (String message : collisions()) {
			assertNames(message, "BB9B", "BB9C", "127.0.0.1:" + b.port(), OneAddressTranslator.class.getName());
		}
	}

	@Test
	public void collisionWithLiveNodeKeepsLiveNode() throws Exception {
		FakeNode live = server("BB9L");
		FakeNode a = server("BB9A", "[[BB9P,,[10.0.0.2:" + live.port() + "]]]");
		ClientPolicy policy = policy();
		policy.ipMap = TestMaps.of("10.0.0.2", "127.0.0.1");
		Node seed = node(policy, a);
		Node liveNode = node(live);
		Cluster cluster = client.getCluster();
		cluster.nodesMap.put(liveNode.getName(), liveNode);
		await(() -> live.accepted.get() == 1);

		try {
			Peers peers = new Peers(16);
			seed.refreshPeers(peers);

			assertTrue(peers.nodes.isEmpty());
			assertEquals(1, live.accepted.get());
			assertSame(liveNode, cluster.nodesMap.get("BB9L"));
			assertTrue(liveNode.isActive());
			assertEquals(1, collisions().size());
			assertNames(collisions().get(0), "BB9P", "BB9L", "127.0.0.1:" + live.port(), "static-map");
		}
		finally {
			cluster.nodesMap.remove(liveNode.getName());
		}
	}

	@Test
	public void collisionWithSeedBeforeItJoinsCreatesNoNode() throws Exception {
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:3000]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = new OneAddressTranslator(a.port());
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);

		assertTrue(peers.nodes.isEmpty());
		assertTrue(client.getCluster().nodesMap.isEmpty());
		assertEquals(1, a.accepted.get());
		assertEquals(-1, seed.getPeersGeneration());
		assertEquals(1, collisions().size());
		assertNames(collisions().get(0), "BB9B", "BB9A", "127.0.0.1:" + a.port(), OneAddressTranslator.class.getName());
	}

	@Test
	public void distinctPortsOnSharedHostCreateEveryPeer() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode c = server("BB9C");
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:" + b.port() + "]],[BB9C,,[10.0.0.3:" + c.port() + "]]]");
		ClientPolicy policy = policy();
		policy.ipMap = TestMaps.of("10.0.0.2", "127.0.0.1", "10.0.0.3", "127.0.0.1");
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);
		nodes.addAll(peers.nodes.values());

		assertEquals(2, peers.nodes.size());
		assertEquals(new Host("127.0.0.1", b.port()), peers.nodes.get("BB9B").getHost());
		assertEquals(new Host("127.0.0.1", c.port()), peers.nodes.get("BB9C").getHost());
		assertEquals(5, seed.getPeersGeneration());
		assertEquals(Collections.emptyList(), warnings());
	}

	@Test
	public void collisionDoesNotAdvancePeersGenerationAndRepeats() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:" + b.port() + "]],[BB9C,,[10.0.0.3:" + b.port() + "]]]");
		ClientPolicy policy = policy();
		policy.ipMap = TestMaps.of("10.0.0.2", "127.0.0.1", "10.0.0.3", "127.0.0.1");
		Node seed = node(policy, a);

		for (int tend = 1; tend <= 3; tend++) {
			Peers peers = new Peers(16);
			seed.refreshPeers(peers);

			assertTrue(peers.nodes.isEmpty());
			assertEquals(-1, seed.getPeersGeneration());
			assertEquals(1, peers.refreshCount);
			assertEquals(2 * tend, collisions().size());
		}
		assertEquals(0, b.accepted.get());
	}

	@Test
	public void passThroughNewcomerOnLiveNodeEndpointCreatesNoNode() throws Exception {
		FakeNode live = server("BB9L");
		FakeNode a = server("BB9A", "[[BB9N,,[localhost:" + live.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);
		Node liveNode = node(live);
		Cluster cluster = client.getCluster();
		cluster.nodesMap.put(liveNode.getName(), liveNode);

		try {
			for (int tend = 1; tend <= 3; tend++) {
				Peers peers = new Peers(16);
				seed.refreshPeers(peers);
				nodes.addAll(peers.nodes.values());

				assertTrue(peers.nodes.keySet().toString(), peers.nodes.isEmpty());
				assertNoSharedName(cluster, peers);
				assertSame(liveNode, cluster.nodesMap.get("BB9L"));
				assertTrue(liveNode.isActive());
				assertEquals(-1, seed.getPeersGeneration());
				assertEquals(tend, collisions().size());
			}

			for (String message : collisions()) {
				assertNames(message, "BB9N", "BB9L", "localhost:" + live.port(), "pass-through");
			}
			assertEquals(Collections.emptyList(), skips(Log.Level.INFO));
			assertEquals(Collections.emptyList(), skips(Log.Level.WARN));
		}
		finally {
			cluster.nodesMap.remove(liveNode.getName());
		}
	}

	@Test
	public void passThroughNewcomerOnRefreshingNodeEndpointCreatesNoNode() throws Exception {
		FakeNode a = server("BB9A", "[[BB9N,,[localhost:0]]]");
		a.setPeers("[[BB9N,,[localhost:" + a.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);
		Cluster cluster = client.getCluster();
		cluster.nodesMap.put(seed.getName(), seed);

		try {
			Peers peers = new Peers(16);
			seed.refreshPeers(peers);
			nodes.addAll(peers.nodes.values());

			assertTrue(peers.nodes.keySet().toString(), peers.nodes.isEmpty());
			assertNoSharedName(cluster, peers);
			assertSame(seed, cluster.nodesMap.get("BB9A"));
			assertTrue(seed.isActive());
			assertEquals(-1, seed.getPeersGeneration());
			assertEquals(1, collisions().size());
			assertNames(collisions().get(0), "BB9N", "BB9A", "localhost:" + a.port(), "pass-through");
		}
		finally {
			cluster.nodesMap.remove(seed.getName());
		}
	}

	@Test
	public void addressOnNewcomerSocketCollidesAndNewcomerKept() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9B,,[127.0.0.1:" + b.port() + "]],[BB9N,,[localhost:" + b.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);
		nodes.addAll(peers.nodes.values());

		assertEquals(Arrays.asList("BB9B"), new ArrayList<>(peers.nodes.keySet()));
		assertTrue(peers.nodes.get("BB9B").isActive());
		assertEquals(-1, seed.getPeersGeneration());
		assertEquals(1, collisions().size());
		assertNames(collisions().get(0), "BB9N", "BB9B", "localhost:" + b.port(), "pass-through");
		assertEquals(Collections.emptyList(), skips(Log.Level.INFO));
	}

	@Test
	public void addressAnsweringAsListedPeerIsSkippedAndListedPeerJoins() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9N,,[localhost:" + b.port() + "]],[BB9B,,[127.0.0.1:" + b.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);
		nodes.addAll(peers.nodes.values());

		assertEquals(Arrays.asList("BB9B"), new ArrayList<>(peers.nodes.keySet()));
		assertEquals(-1, seed.getPeersGeneration());
		assertEquals(1, collisions().size());
		assertNames(collisions().get(0), "BB9N", "BB9B", "localhost:" + b.port(), "pass-through");
	}

	@Test
	public void passThroughPeerOnUnadvertisedNodeIsCreatedUnderItsName() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9N,,[localhost:" + b.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);
		nodes.addAll(peers.nodes.values());

		assertEquals(Arrays.asList("BB9B"), new ArrayList<>(peers.nodes.keySet()));
		assertEquals(5, seed.getPeersGeneration());
		assertEquals(1, warnings().size());
		assertNames(warnings().get(0), "Peer node BB9N is different than actual node BB9B");
	}

	@Test
	public void liveNodeSocketFirstStopsPeerAndOwnAddressIsNotTried() throws Exception {
		FakeNode live = server("BB9L");
		FakeNode p = server("BB9P");
		FakeNode a = server("BB9A", "[[BB9P,,[localhost:" + live.port() + ",127.0.0.1:" + p.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);
		Node liveNode = node(live);
		Cluster cluster = client.getCluster();
		cluster.nodesMap.put(liveNode.getName(), liveNode);

		try {
			Peers peers = new Peers(16);
			seed.refreshPeers(peers);
			nodes.addAll(peers.nodes.values());

			assertTrue(peers.nodes.keySet().toString(), peers.nodes.isEmpty());
			assertSame(liveNode, cluster.nodesMap.get("BB9L"));
			assertTrue(liveNode.isActive());
			assertEquals(-1, seed.getPeersGeneration());
			assertEquals(1, collisions().size());
			assertNames(collisions().get(0), "left node BB9P", "localhost:" + live.port() + " is used by BB9L",
				"Not tried: 127.0.0.1:" + p.port(), "pass-through");
			assertEquals(Collections.emptyList(), skips(Log.Level.INFO));
		}
		finally {
			cluster.nodesMap.remove(liveNode.getName());
		}
	}

	@Test
	public void aliasOnAnotherSocketFirstThenOwnAddressPeerJoins() throws Exception {
		FakeNode live = server("BB9L");
		FakeNode alias = server("BB9L");
		FakeNode p = server("BB9P");
		FakeNode a = server("BB9A", "[[BB9P,,[localhost:" + alias.port() + ",127.0.0.1:" + p.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);
		Node liveNode = node(live);
		Cluster cluster = client.getCluster();
		cluster.nodesMap.put(liveNode.getName(), liveNode);

		try {
			Peers peers = new Peers(16);
			seed.refreshPeers(peers);
			nodes.addAll(peers.nodes.values());

			assertEquals(Arrays.asList("BB9P"), new ArrayList<>(peers.nodes.keySet()));
			assertEquals(new Host("127.0.0.1", p.port()), peers.nodes.get("BB9P").getHost());
			assertSame(liveNode, cluster.nodesMap.get("BB9L"));
			assertTrue(liveNode.isActive());
			assertEquals(5, seed.getPeersGeneration());
			assertEquals(Collections.emptyList(), warnings());
			assertEquals(1, skips(Log.Level.INFO).size());
			assertNames(skips(Log.Level.INFO).get(0), "BB9P", "BB9L", "localhost:" + alias.port());
		}
		finally {
			cluster.nodesMap.remove(liveNode.getName());
		}
	}

	@Test
	public void twoNamesAtOneSocketCollide() throws Exception {
		FakeNode x = server("BB9X");
		FakeNode a = server("BB9A", "[[BB9P,,[localhost:" + x.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);
		Node liveNode = node("BB9L", x);
		Cluster cluster = client.getCluster();
		cluster.nodesMap.put(liveNode.getName(), liveNode);

		try {
			Peers peers = new Peers(16);
			seed.refreshPeers(peers);
			nodes.addAll(peers.nodes.values());

			assertTrue(peers.nodes.keySet().toString(), peers.nodes.isEmpty());
			assertSame(liveNode, cluster.nodesMap.get("BB9L"));
			assertTrue(liveNode.isActive());
			assertEquals(-1, seed.getPeersGeneration());
			assertEquals(1, collisions().size());
			assertNames(collisions().get(0), "BB9P", "BB9L", "localhost:" + x.port(), "pass-through");
		}
		finally {
			cluster.nodesMap.remove(liveNode.getName());
		}
	}

	@Test
	public void skipLogLevelFollowsTranslation() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:" + b.port() + "]],[BB9C,,[127.0.0.1:" + b.port() + "]]]");
		ClientPolicy policy = policy();
		policy.ipMap = TestMaps.of("10.0.0.2", "127.0.0.1");
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);

		assertTrue(peers.nodes.isEmpty());
		assertEquals(0, b.accepted.get());
		assertEquals(2, collisions().size());

		List<String> warn = skips(Log.Level.WARN);
		List<String> info = skips(Log.Level.INFO);
		assertEquals(warn.toString(), 1, warn.size());
		assertEquals(info.toString(), 1, info.size());
		assertNames(warn.get(0), SKIP + "127.0.0.1:" + b.port() + " of node BB9B", "BB9C", "static-map");
		assertNames(info.get(0), SKIP + "127.0.0.1:" + b.port() + " of node BB9C", "BB9B", "static-map");
	}

	@Test
	public void hostnamesDifferingInCaseCollide() throws Exception {
		FakeNode b = server("BB9B");
		FakeNode a = server("BB9A", "[[BB9N,,[LocalHost:" + b.port() + "]],[BB9B,,[localhost:" + b.port() +
			",127.0.0.1:" + b.port() + "]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);
		nodes.addAll(peers.nodes.values());

		assertEquals(Arrays.asList("BB9B"), new ArrayList<>(peers.nodes.keySet()));
		assertEquals(new Host("127.0.0.1", b.port()), peers.nodes.get("BB9B").getHost());
		assertEquals(1, b.accepted.get());
		assertEquals(1, collisions().size());
		assertNames(collisions().get(0), "BB9N", "BB9B", "LocalHost:" + b.port(), "pass-through");
		assertEquals(2, skips(Log.Level.INFO).size());
	}

	@Test
	public void connectSucceedsWhenCollisionLeavesSeedNode() throws Exception {
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:3000]]]");
		ClientPolicy policy = policy();
		policy.failIfNotConnected = true;
		policy.addressTranslator = new OneAddressTranslator(a.port());
		client = new AerospikeClient(policy, new Host("127.0.0.1", a.port()));

		Node[] list = client.getNodes();
		assertEquals(1, list.length);
		assertEquals("BB9A", list[0].getName());

		List<String> collisions = new ArrayList<>();

		for (String message : warnings()) {
			if (message.startsWith("Error -26,")) {
				collisions.add(message);
			}
		}
		assertEquals(warnings().toString(), 1, collisions.size());
		assertNames(collisions.get(0), "BB9B", "BB9A", "127.0.0.1:" + a.port());
	}

	@Test
	public void exceptionIsTranslationCollision() {
		AerospikeException.TranslationCollision tc = new AerospikeException.TranslationCollision(
			"BB9B", "BB9C", new Host("127.0.0.1", 3000), "static-map");

		assertEquals(ResultCode.TRANSLATION_COLLISION, tc.getResultCode());
		assertFalse(tc.getInDoubt());
		assertNames(tc.getMessage(), "BB9B", "BB9C", "127.0.0.1:3000", "static-map");
	}

	@Test
	public void messageWithOneSharedAddress() {
		AerospikeException.TranslationCollision tc = new AerospikeException.TranslationCollision(
			"BB9A", "BB9B", new Host("h1", 3000), "static-map");

		assertEquals("Error -26,0: Address translator static-map left node BB9A with no address of its own: " +
			"h1:3000 is used by BB9B. Give each node its own reachable address or mapping", tc.getMessage());
	}

	@Test
	public void messageListsAddressesNotTried() {
		AerospikeException.TranslationCollision tc = new AerospikeException.TranslationCollision(
			"BB9A", Arrays.asList(new Host("h1", 3000)), Arrays.asList("BB9B"),
			Arrays.asList(new Host("own.example.com", 3000), new Host("10.0.0.9", 3000)), "static-map");

		assertEquals("Error -26,0: Address translator static-map left node BB9A with no address of its own: " +
			"h1:3000 is used by BB9B. Not tried: own.example.com:3000, 10.0.0.9:3000. " +
			"Give each node its own reachable address or mapping", tc.getMessage());
	}

	@Test
	public void messageListsTwoSharedAddressesWithDifferentOwners() throws Exception {
		FakeNode a = server("BB9A", "[[BB9P,,[10.0.0.1:3000,10.0.0.2:3000]],[BB9B,,[10.0.0.1:3000]]," +
			"[BB9D,,[10.0.0.2:3000]]]");
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);

		assertTrue(peers.nodes.isEmpty());
		assertEquals(3, collisions().size());
		assertEquals("Error -26,0: Address translator pass-through left node BB9P with no address of its own: " +
			"10.0.0.1:3000 is used by BB9B, 10.0.0.2:3000 is used by BB9D. " +
			"Give each node its own reachable address or mapping", collisions().get(0));
		assertNames(collisions().get(1), "node BB9B", "10.0.0.1:3000 is used by BB9P");
		assertNames(collisions().get(2), "node BB9D", "10.0.0.2:3000 is used by BB9P");
	}

	@Test
	public void messageListsThreeSharedAddressesAndCountsTheRest() throws Exception {
		StringBuilder reply = new StringBuilder("[[BB9P,,[");

		for (int i = 1; i <= 5; i++) {
			reply.append((i > 1)? "," : "").append("10.0.0.").append(i).append(":3000");
		}
		reply.append("]]");

		for (int i = 1; i <= 5; i++) {
			reply.append(",[BB9").append(i).append(",,[10.0.0.").append(i).append(":3000]]");
		}
		reply.append(']');

		FakeNode a = server("BB9A", reply.toString());
		ClientPolicy policy = policy();
		policy.addressTranslator = PassThroughAddressTranslator.INSTANCE;
		Node seed = node(policy, a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);

		assertTrue(peers.nodes.isEmpty());
		assertEquals(6, collisions().size());
		assertEquals("Error -26,0: Address translator pass-through left node BB9P with no address of its own: " +
			"10.0.0.1:3000 is used by BB91, 10.0.0.2:3000 is used by BB92, 10.0.0.3:3000 is used by BB93 and 2 more. " +
			"Give each node its own reachable address or mapping", collisions().get(0));
	}

	@Test
	public void defaultTranslatorIsNamedStaticMap() throws Exception {
		FakeNode a = server("BB9A", "[[BB9B,,[10.0.0.2:3000]],[BB9C,,[10.0.0.2:3000]]]");
		Node seed = node(policy(), a);

		Peers peers = new Peers(16);
		seed.refreshPeers(peers);

		assertTrue(peers.nodes.isEmpty());
		assertEquals(2, collisions().size());
		assertEquals("Error -26,0: Address translator static-map left node BB9B with no address of its own: " +
			"10.0.0.2:3000 is used by BB9C. Give each node its own reachable address or mapping", collisions().get(0));
	}

	private static void assertNoSharedName(Cluster cluster, Peers peers) {
		for (String name : peers.nodes.keySet()) {
			assertFalse(name, cluster.nodesMap.containsKey(name));
		}
	}

	private static void assertNames(String message, String... parts) {
		for (String part : parts) {
			assertTrue(message, message.contains(part));
		}
	}

	private static ClientPolicy policy() {
		ClientPolicy policy = new ClientPolicy();
		policy.failIfNotConnected = false;
		policy.timeout = 1000;
		policy.tendInterval = 5000;
		return policy;
	}

	private FakeNode server(String name) throws IOException {
		return server(name, "[]");
	}

	private FakeNode server(String name, String peers) throws IOException {
		FakeNode server = new FakeNode(name, "5,3000," + peers);
		servers.add(server);
		return server;
	}

	private Node node(ClientPolicy policy, FakeNode server) throws Exception {
		client = new AerospikeClient(policy, new Host("127.0.0.1", 1));

		synchronized (logs) {
			logs.clear();
		}
		return node(server);
	}

	private Node node(FakeNode server) throws Exception {
		return node(server.name, server);
	}

	private Node node(String name, FakeNode server) throws Exception {
		InetSocketAddress address = new InetSocketAddress(InetAddress.getLoopbackAddress(), server.port());
		NodeValidator nv = new NodeValidator();
		nv.name = name;
		nv.primaryHost = new Host("127.0.0.1", server.port());
		nv.primaryAddress = address;
		nv.primaryConn = new Connection(address, 1000);
		nv.serverVersion = new Version("8.1.0.0");
		Node node = new Node(client.getCluster(), nv);
		nodes.add(node);
		return node;
	}

	private List<String> messages(Log.Level level) {
		List<String> list = new ArrayList<>();

		synchronized (logs) {
			for (LogEntry entry : logs) {
				if (level == null || entry.level == level) {
					list.add(entry.message);
				}
			}
		}
		return list;
	}

	private List<String> warnings() {
		return messages(Log.Level.WARN);
	}

	private List<String> collisions() {
		List<String> list = new ArrayList<>();

		for (String message : warnings()) {
			if (message.startsWith("Error -26,")) {
				list.add(message);
			}
			else {
				assertTrue(message, message.startsWith(SKIP));
			}
		}
		return list;
	}

	private List<String> skips(Log.Level level) {
		List<String> list = new ArrayList<>();

		for (String message : messages(level)) {
			if (message.startsWith(SKIP)) {
				list.add(message);
			}
		}
		return list;
	}

	private static void await(BooleanSupplier condition) throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

		while (! condition.getAsBoolean()) {
			assertTrue("condition not met in time", System.nanoTime() < deadline);
			Thread.sleep(5);
		}
	}

	private static final class FakeNode implements AutoCloseable {
		final String name;
		final AtomicInteger accepted = new AtomicInteger();
		private volatile String peers;
		private final ServerSocket server;
		private final List<Socket> sockets = new ArrayList<>();

		FakeNode(String name, String peers) throws IOException {
			this.name = name;
			this.peers = peers;
			this.server = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());

			Thread thread = new Thread(this::accept);
			thread.setDaemon(true);
			thread.start();
		}

		int port() {
			return server.getLocalPort();
		}

		void setPeers(String peers) {
			this.peers = "5,3000," + peers;
		}

		private void accept() {
			while (true) {
				Socket socket;

				try {
					socket = server.accept();
				}
				catch (IOException ioe) {
					return;
				}
				accepted.incrementAndGet();

				synchronized (sockets) {
					sockets.add(socket);
				}
				Thread thread = new Thread(() -> serve(socket));
				thread.setDaemon(true);
				thread.start();
			}
		}

		private void serve(Socket socket) {
			try {
				DataInputStream in = new DataInputStream(socket.getInputStream());
				OutputStream out = socket.getOutputStream();
				byte[] header = new byte[8];

				while (true) {
					in.readFully(header);
					byte[] request = new byte[(int)(Buffer.bytesToLong(header, 0) & 0xFFFFFFFFFFFFL)];
					in.readFully(request);

					StringBuilder sb = new StringBuilder();

					for (String command : new String(request, StandardCharsets.UTF_8).split("\n")) {
						if (! command.isEmpty()) {
							sb.append(command).append('\t').append(value(command)).append('\n');
						}
					}

					byte[] body = sb.toString().getBytes(StandardCharsets.UTF_8);
					byte[] response = new byte[8 + body.length];
					Buffer.longToBytes(body.length | (2L << 56) | (1L << 48), response, 0);
					System.arraycopy(body, 0, response, 8, body.length);
					out.write(response);
					out.flush();
				}
			}
			catch (EOFException eof) {
			}
			catch (IOException ioe) {
			}
		}

		private String value(String command) {
			switch (command) {
			case "node":
				return name;
			case "partition-generation":
			case "peers-generation":
				return "1";
			case "build":
				return "8.1.0.0";
			case "peers-clear-std":
				return peers;
			default:
				return "ok";
			}
		}

		@Override
		public void close() throws IOException {
			server.close();

			synchronized (sockets) {
				for (Socket socket : sockets) {
					socket.close();
				}
			}
		}
	}
}
