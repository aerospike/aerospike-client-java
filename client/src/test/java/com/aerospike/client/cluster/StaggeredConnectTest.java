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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.BindException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntUnaryOperator;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.Host;
import com.aerospike.client.async.StubNodeServer;
import com.aerospike.client.discovery.GuardedResolverProvider;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.policy.TlsPolicy;
import com.aerospike.client.util.ClientThreads;

/**
 * Seed and peer validation of a host name that resolves to several addresses starts a connect to one
 * address at a time, a delay apart or at once when the previous connect fails, and validates on the
 * first connection that completes. Each connect has the full connect timeout. Peer validation ends by
 * the tend interval.
 */
public class StaggeredConnectTest {
	private static final String NODE = "BB9D000000000001";
	private static final long MARGIN = 250;
	private static final int[] COUNTS = {1, 2, 3, 5, 10, 20};
	private static final String TLS_NAME = "tls-name";

	private InetAddress first;
	private InetAddress second;
	private final List<AutoCloseable> closeables = new ArrayList<>();
	private final List<String> hostnames = new ArrayList<>();
	private AerospikeClient client;

	@Before
	public void setUp() throws Exception {
		first = InetAddress.getByName("127.0.0.1");
		second = InetAddress.getByName("127.0.0.2");

		if (! canBind(second)) {
			second = InetAddress.getByName("::1");
		}
		Assume.assumeTrue("Neither 127.0.0.2 nor ::1 can be bound locally", canBind(second));
	}

	@After
	public void tearDown() throws Exception {
		if (client != null) {
			client.close();
		}

		for (AutoCloseable closeable : closeables) {
			closeable.close();
		}

		for (String hostname : hostnames) {
			GuardedResolverProvider.unregister(hostname);
		}
		ClientThreads.awaitExit();
	}

	@Test
	public void firstAddressAnswersWithOneConnect() throws Throwable {
		Cluster cluster = cluster(1000, 250);
		int port = freePort();
		StubNodeServer live = server(first, port, NODE);
		StubNodeServer other = server(second, port, NODE);
		String hostname = hostname("first", first, second);

		NodeValidator nv = new NodeValidator();
		validate(nv, cluster, new Host(hostname, port));

		assertEquals(first, nv.primaryAddress.getAddress());
		assertEquals(1, live.connections());
		assertEquals(0, other.connections());
	}

	@Test
	public void seedFirstAddressAnswersWithOneConnect() throws Throwable {
		Cluster cluster = cluster(1000, 250);
		int port = freePort();
		StubNodeServer live = server(first, port, NODE);
		StubNodeServer other = server(second, port, NODE);
		String hostname = hostname("seed-first", first, second);

		Node node = new NodeValidator().seedNode(cluster, new Host(hostname, port), null);
		int connections = live.connections();
		node.close();

		assertEquals(first, node.getAddress().getAddress());
		assertEquals(1, connections);
		assertEquals(0, other.connections());
	}

	@Test
	public void tlsRunsOnTheFirstConnection() throws Throwable {
		SSLContext context = tlsContext();
		Cluster cluster = tlsCluster(context);
		int port = freePort();
		StubNodeServer node = server(InetAddress.getLoopbackAddress(), 0, NODE);
		TlsServer live = new TlsServer(context, first, port, node.port());
		closeables.add(live);
		String hostname = hostname("tls", first, second);

		NodeValidator nv = new NodeValidator();
		validate(nv, cluster, new Host(hostname, TLS_NAME, port));

		assertEquals(NODE, nv.name);
		assertEquals(first, nv.primaryAddress.getAddress());
		assertEquals(1, live.connections());
	}

	@Test
	public void tendWakeKeepsTheFirstConnection() throws Throwable {
		int port = freePort();
		StubNodeServer live = server(first, port, NODE);
		String hostname = hostname("wake", first, second);

		ClientPolicy policy = new ClientPolicy();
		policy.timeout = 1000;
		policy.tendInterval = 5000;
		client = new AerospikeClient(policy, new Host(hostname, port));
		Cluster cluster = client.getCluster();
		Node node = cluster.getNodes()[0];
		int tends = tendCount(cluster);
		long begin = System.nanoTime();

		while (tendCount(cluster) < tends + 20) {
			assertTrue("20 woken tends did not complete in 3s", System.nanoTime() - begin < TimeUnit.SECONDS.toNanos(3));
			cluster.interruptTendSleep();
		}

		assertTrue(node.isActive());
		assertEquals(0, node.failures);
		assertEquals(1, live.connections());
	}

	@Test
	public void seedDelay() {
		assertDelays(new int[] {1000, 500, 333, 200, 100, 100}, n -> NodeValidator.seedDelay(1000, n));
		assertDelays(new int[] {5000, 2500, 1666, 1000, 500, 250}, n -> NodeValidator.seedDelay(5000, n));
		assertDelays(new int[] {250, 250, 250, 250, 250, 250}, n -> NodeValidator.seedDelay(0, n));
	}

	@Test
	public void peerDelay() {
		assertDelays(new int[] {250, 250, 250, 200, 100, 100}, n -> NodeValidator.peerDelay(1000, 1000, n));
		assertDelays(new int[] {250, 250, 250, 200, 100, 100}, n -> NodeValidator.peerDelay(5000, 1000, n));
		assertDelays(new int[] {250, 250, 250, 200, 100, 100}, n -> NodeValidator.peerDelay(0, 1000, n));
		assertDelays(new int[] {250, 250, 166, 100, 100, 100}, n -> NodeValidator.peerDelay(500, 1000, n));
		assertDelays(new int[] {250, 150, 100, 100, 100, 100}, n -> NodeValidator.peerDelay(300, 1000, n));
		assertDelays(new int[] {250, 150, 100, 100, 100, 100}, n -> NodeValidator.peerDelay(0, 300, n));
	}

	@Test
	public void hungAddressDelaysNextByStagger() throws Throwable {
		Cluster cluster = cluster(3000, 1000);
		int port = freePort();
		InetAddress hung = hung(second, "192.0.2.1", port);
		StubNodeServer live = server(first, port, NODE);
		String hostname = hostname("hung", hung, first);

		NodeValidator nv = new NodeValidator();
		long begin = System.nanoTime();
		long elapsed = validate(nv, cluster, new Host(hostname, port));
		long started = TimeUnit.NANOSECONDS.toMillis(live.firstAccept() - begin);

		assertTrue("second address started at " + started + "ms", started >= 250 && started < 250 + MARGIN);
		assertTrue("validateNode took " + elapsed + "ms", elapsed < 250 + MARGIN);
		assertEquals(NODE, nv.name);
		assertEquals(first, nv.primaryAddress.getAddress());
	}

	@Test
	public void delayIsNotDividedBetweenAddresses() throws Throwable {
		Cluster cluster = cluster(3000, 1000);
		int port = freePort();
		InetAddress hung1 = hung(second, "192.0.2.1", port);
		InetAddress hung2 = hung(InetAddress.getByName("127.0.0.3"), "192.0.2.2", port);
		StubNodeServer live = server(first, port, NODE);
		String hostname = hostname("three", hung1, hung2, first);

		NodeValidator nv = new NodeValidator();
		long begin = System.nanoTime();
		validate(nv, cluster, new Host(hostname, port));
		long started = TimeUnit.NANOSECONDS.toMillis(live.firstAccept() - begin);

		assertTrue("third address started at " + started + "ms", started >= 2 * 250 && started < 2 * 250 + MARGIN);
		assertEquals(first, nv.primaryAddress.getAddress());
	}

	@Test
	public void seedWithSeveralAddressesConnectsStaggered() throws Throwable {
		Cluster cluster = cluster(1200, 250);
		int port = freePort();
		InetAddress hung = hung(second, "192.0.2.1", port);
		StubNodeServer live = server(first, port, NODE);
		String hostname = hostname("seed", hung, first);

		long begin = System.nanoTime();
		Node node = new NodeValidator().seedNode(cluster, new Host(hostname, port), null);
		long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
		long started = TimeUnit.NANOSECONDS.toMillis(live.firstAccept() - begin);
		node.close();

		// The seed delay is connect timeout / addresses, not capped at 250 ms or bound by the tend interval.
		assertTrue("second address started at " + started + "ms", started >= 600 && started < 600 + MARGIN);
		assertTrue("seedNode took " + elapsed + "ms", elapsed < 600 + MARGIN);
		assertEquals(NODE, node.getName());
		assertEquals(first, node.getAddress().getAddress());
	}

	@Test
	public void peerDelayKeepsTheFloorWithManyAddresses() throws Throwable {
		Cluster cluster = cluster(1000, 1000);
		int port = freePort();
		StubNodeServer live = server(first, port, NODE);
		String hostname = hostname("peer-floor", manyAddresses(port, 9, first, 10));

		NodeValidator nv = new NodeValidator();
		long begin = System.nanoTime();
		validate(nv, cluster, new Host(hostname, port));
		long started = TimeUnit.NANOSECONDS.toMillis(live.firstAccept() - begin);

		// 1000 ms / 20 addresses is 50 ms, raised to the 100 ms floor, so the 10th address starts at 900 ms.
		assertTrue("10th address started at " + started + "ms", started >= 900 - 50 && started < 900 + MARGIN);
		assertEquals(first, nv.primaryAddress.getAddress());
	}

	@Test
	public void seedDelayKeepsTheFloorWithManyAddresses() throws Throwable {
		Cluster cluster = cluster(1000, 250);
		int port = freePort();
		StubNodeServer live = server(first, port, NODE);
		String hostname = hostname("seed-floor", manyAddresses(port, 2, first, 17));

		long begin = System.nanoTime();
		Node node = new NodeValidator().seedNode(cluster, new Host(hostname, port), null);
		long started = TimeUnit.NANOSECONDS.toMillis(live.firstAccept() - begin);
		node.close();

		assertTrue("3rd address started at " + started + "ms", started >= 200 - 50 && started < 200 + MARGIN);
		assertEquals(first, node.getAddress().getAddress());
	}

	@Test
	public void seedConnectTimeoutIsNotCutToTheDelay() throws Throwable {
		Cluster cluster = cluster(1000, 250);
		int port = freePort();
		String hostname = hostname("seed-timeout", hung(first, "192.0.2.1", port), hung(second, "192.0.2.2", port));

		long begin = System.nanoTime();

		try {
			new NodeValidator().seedNode(cluster, new Host(hostname, port), null);
			fail("seedNode succeeded");
		}
		catch (AerospikeException e) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			// The second connect starts after the 500 ms delay and still has the full 1000 ms.
			assertTrue("seedNode took " + elapsed + "ms", elapsed >= 500 + 1000 - 50 && elapsed < 500 + 1000 + MARGIN);
		}
	}

	@Test
	public void refusedAddressStartsNextAtOnce() throws Throwable {
		Cluster cluster = cluster(1000, 250);
		int port = freePort();
		StubNodeServer live = server(second, port, NODE);
		String hostname = hostname("refused", first, second);

		NodeValidator nv = new NodeValidator();
		long begin = System.nanoTime();
		validate(nv, cluster, new Host(hostname, port));
		long started = TimeUnit.NANOSECONDS.toMillis(live.firstAccept() - begin);

		assertTrue("second address started at " + started + "ms", started < 50);
		assertEquals(second, nv.primaryAddress.getAddress());
	}

	@Test
	public void everyAddressHungFailsWhenLastConnectTimesOut() throws Throwable {
		Cluster cluster = cluster(300, 2000);
		int port = freePort();
		String hostname = hostname("dead", hung(first, "192.0.2.1", port), hung(second, "192.0.2.2", port));

		long begin = System.nanoTime();

		try {
			new NodeValidator().validateNode(cluster, new Host(hostname, port));
			fail("validateNode succeeded");
		}
		catch (AerospikeException.Connection e) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			// The second connect starts after the 150 ms delay and has the full timeout.
			assertTrue("validateNode took " + elapsed + "ms", elapsed >= 150 + 300 - 50 && elapsed < 150 + 300 + MARGIN);
			assertTrue(e.getMessage(), e.getMessage().contains(hostname + ' ' + port));
			assertTrue(e.getMessage(), e.getMessage().contains("2 addresses"));
			assertTrue(e.getMessage(), e.getMessage().contains("300ms"));
		}
	}

	@Test
	public void lastValidAddressIsPreferred() throws Throwable {
		Cluster cluster = cluster(1000, 250);
		int port = freePort();
		server(first, port, NODE);
		server(second, port, NODE);
		String hostname = hostname("prefer", first, second);

		NodeValidator nv = new NodeValidator();
		validate(nv, cluster, new Host(hostname, port));
		InetAddress chosen = nv.primaryAddress.getAddress();
		InetAddress other = chosen.equals(first) ? second : first;

		GuardedResolverProvider.register(hostname, other, chosen);

		for (int i = 0; i < 10; i++) {
			nv = new NodeValidator();
			validate(nv, cluster, new Host(hostname, port));
			assertEquals("call " + i, chosen, nv.primaryAddress.getAddress());
		}
		assertEquals(10, GuardedResolverProvider.lookups(hostname));
	}

	@Test
	public void singleAddressConnectsAsBefore() throws Throwable {
		Cluster cluster = cluster(600, 250);
		int port = freePort();
		server(first, port, NODE);
		String hostname = hostname("single", first);

		NodeValidator nv = new NodeValidator();
		validate(nv, cluster, new Host(hostname, port));
		assertEquals(first, nv.primaryAddress.getAddress());
		assertEquals(hostname, nv.hostname);
		assertEquals(1, GuardedResolverProvider.lookups(hostname));

		int hungPort = freePort();
		String hung = hostname("single-hung", hung(first, "192.0.2.1", hungPort));
		long elapsed = failedValidate(cluster, new Host(hung, hungPort));

		assertTrue("validateNode took " + elapsed + "ms, not the connect timeout", elapsed >= 600 - 50);
		assertEquals(1, GuardedResolverProvider.lookups(hung));
	}

	@Test
	public void ipLiteralConnectsAsBefore() throws Throwable {
		Cluster cluster = cluster(600, 250);
		int port = freePort();
		server(first, port, NODE);
		int lookups = GuardedResolverProvider.lookups();

		NodeValidator nv = new NodeValidator();
		GuardedResolverProvider.arm();

		try {
			validate(nv, cluster, new Host("127.0.0.1", port));
		}
		finally {
			GuardedResolverProvider.disarm();
		}
		assertEquals(first, nv.primaryAddress.getAddress());
		assertEquals(null, nv.hostname);

		int hungPort = freePort();
		String literal = hung(first, "192.0.2.1", hungPort).getHostAddress();
		long elapsed = failedValidate(cluster, new Host(literal, hungPort));

		assertTrue("validateNode took " + elapsed + "ms, not the connect timeout", elapsed >= 600 - 50);
		assertEquals(lookups, GuardedResolverProvider.lookups());
	}

	@Test
	public void connectTimeoutIsNotSplitBetweenAddresses() throws Throwable {
		Cluster cluster = cluster(400, 2000);
		int port = freePort();
		String hostname = hostname("timeout", hung(first, "192.0.2.1", port), hung(second, "192.0.2.2", port));

		long begin = System.nanoTime();

		try {
			new NodeValidator().validateNode(cluster, new Host(hostname, port));
			fail("validateNode succeeded");
		}
		catch (AerospikeException.Connection e) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			assertTrue("validateNode took " + elapsed + "ms", elapsed >= 200 + 400 - 50 && elapsed < 200 + 400 + MARGIN);
			assertTrue(e.getMessage(), e.getMessage().contains("400ms"));
		}
	}

	@Test
	public void connectsEndByTheTendInterval() throws Throwable {
		Cluster cluster = cluster(1000, 400);
		int port = freePort();
		String hostname = hostname("bound", hung(first, "192.0.2.1", port), hung(second, "192.0.2.2", port));

		long begin = System.nanoTime();

		try {
			new NodeValidator().validateNode(cluster, new Host(hostname, port));
			fail("validateNode succeeded");
		}
		catch (AerospikeException.Connection e) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			assertTrue("validateNode took " + elapsed + "ms", elapsed >= 400 - 50 && elapsed < 400 + MARGIN);
			assertTrue(e.getMessage(), e.getMessage().contains("tend interval 400ms"));
		}
	}

	@Test
	public void peerStalledOnInfoFailsByTheTendInterval() throws Throwable {
		Cluster cluster = cluster(3000, 400);
		int port = freePort();
		stalled(first, port);
		String hostname = hostname("stalled", first, second);

		long begin = System.nanoTime();

		try {
			new NodeValidator().validateNode(cluster, new Host(hostname, port));
			fail("validateNode succeeded");
		}
		catch (AerospikeException e) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			assertTrue("validateNode took " + elapsed + "ms", elapsed >= 400 - 50 && elapsed < 400 + MARGIN);
		}
	}

	@Test
	public void seedStalledOnInfoWaitsTheConnectTimeout() throws Throwable {
		Cluster cluster = cluster(1000, 250);
		int port = freePort();
		stalled(first, port);
		String hostname = hostname("seed-stalled", first, second);

		long begin = System.nanoTime();

		try {
			new NodeValidator().seedNode(cluster, new Host(hostname, port), null);
			fail("seedNode succeeded");
		}
		catch (AerospikeException e) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			assertTrue("seedNode took " + elapsed + "ms", elapsed >= 1000 - 50 && elapsed < 1000 + MARGIN);
		}
	}

	private static int tendCount(Cluster cluster) throws Exception {
		Field field = Cluster.class.getDeclaredField("tendCount");
		field.setAccessible(true);
		return field.getInt(cluster);
	}

	private static void assertDelays(int[] expected, IntUnaryOperator delay) {
		for (int i = 0; i < COUNTS.length; i++) {
			assertEquals("n = " + COUNTS[i], expected[i], delay.applyAsInt(COUNTS[i]));
		}
	}

	/**
	 * Listener that completes connects in its accept backlog and never reads or answers.
	 */
	private void stalled(InetAddress address, int port) throws IOException {
		closeables.add(new ServerSocket(port, 8, address));
	}

	/**
	 * Context whose key and only trusted certificate are a new self-signed certificate for TLS_NAME.
	 */
	private static SSLContext tlsContext() throws Exception {
		File keytool = new File(System.getProperty("java.home"), "bin/keytool");
		Assume.assumeTrue("No keytool in " + keytool.getParent(), keytool.canExecute());

		Path dir = Files.createTempDirectory("staggered-tls");
		File store = dir.resolve("node.p12").toFile();
		char[] password = "password".toCharArray();

		try {
			Process process = new ProcessBuilder(keytool.getPath(), "-genkeypair", "-alias", "node", "-keyalg", "EC",
				"-dname", "CN=" + TLS_NAME, "-ext", "SAN=dns:" + TLS_NAME, "-validity", "2", "-storetype", "PKCS12",
				"-keystore", store.getPath(), "-storepass", "password", "-keypass", "password")
				.redirectErrorStream(true).start();
			ByteArrayOutputStream output = new ByteArrayOutputStream();
			transfer(process.getInputStream(), output);
			assertEquals(output.toString(), 0, process.waitFor());

			KeyStore keyStore = KeyStore.getInstance("PKCS12");

			try (InputStream in = Files.newInputStream(store.toPath())) {
				keyStore.load(in, password);
			}

			KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
			keys.init(keyStore, password);
			TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
			trust.init(keyStore);

			SSLContext context = SSLContext.getInstance("TLS");
			context.init(keys.getKeyManagers(), trust.getTrustManagers(), null);
			return context;
		}
		finally {
			store.delete();
			dir.toFile().delete();
		}
	}

	private Cluster tlsCluster(SSLContext context) throws Exception {
		ClientPolicy policy = new ClientPolicy();
		policy.timeout = 1000;
		policy.tendInterval = 1000;
		policy.failIfNotConnected = false;
		policy.tlsPolicy = new TlsPolicy();
		policy.tlsPolicy.context = context;
		client = new AerospikeClient(policy, new Host("127.0.0.1", TLS_NAME, freePort()));
		return client.getCluster();
	}

	private Cluster cluster(int timeout, int tendInterval) throws Exception {
		StubNodeServer seed = new StubNodeServer();
		closeables.add(seed);

		ClientPolicy policy = new ClientPolicy();
		policy.timeout = timeout;
		policy.tendInterval = tendInterval;
		client = new AerospikeClient(policy, new Host("127.0.0.1", seed.port()));
		return client.getCluster();
	}

	private static void transfer(InputStream in, OutputStream out) throws IOException {
		byte[] buffer = new byte[8192];
		int count;

		while ((count = in.read(buffer)) >= 0) {
			out.write(buffer, 0, count);
		}
	}

	private static long validate(NodeValidator nv, Cluster cluster, Host host) throws Throwable {
		long begin = System.nanoTime();
		nv.validateNode(cluster, host);
		long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
		nv.primaryConn.close();
		return elapsed;
	}

	private static long failedValidate(Cluster cluster, Host host) throws Throwable {
		long begin = System.nanoTime();

		try {
			new NodeValidator().validateNode(cluster, host);
			fail("validateNode succeeded");
		}
		catch (AerospikeException.Connection e) {
		}
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
	}

	private String hostname(String prefix, InetAddress... addresses) throws Exception {
		String hostname = prefix + '-' + System.nanoTime() + ".connect.test";
		GuardedResolverProvider.register(hostname, addresses);
		hostnames.add(hostname);
		return hostname;
	}

	/**
	 * The live address with the given number of silent addresses (see hung) before and after it.
	 */
	private InetAddress[] manyAddresses(int port, int before, InetAddress live, int after) throws IOException {
		InetAddress[] addresses = new InetAddress[before + 1 + after];

		for (int i = 0; i < addresses.length; i++) {
			addresses[i] = (i == before) ? live : hung(InetAddress.getByName("127.0.1." + (i + 1)), "192.0.2." + (i + 1), port);
		}
		return addresses;
	}

	private StubNodeServer server(InetAddress address, int port, String name) throws IOException {
		StubNodeServer server = new StubNodeServer(address, port, name);
		closeables.add(server);
		return server;
	}

	private InetAddress hung(InetAddress loopback, String testNet, int port) throws IOException {
		return hung(closeables, loopback, testNet, port);
	}

	/**
	 * Address whose connect to the port never completes: the loopback address with a listener whose
	 * accept backlog is full, where the kernel drops further SYNs (Linux), or else the given
	 * TEST-NET-1 address (RFC 5737), which is routed nowhere (macOS resets connects to a full backlog,
	 * and binds only 127.0.0.1 of the loopback range).
	 */
	static InetAddress hung(List<AutoCloseable> closeables, InetAddress loopback, String testNet, int port)
		throws IOException {

		ServerSocket listener = null;

		try {
			listener = new ServerSocket(port, 1, loopback);
			closeables.add(listener);

			for (int i = 0; i < 64; i++) {
				Socket socket = new Socket();
				closeables.add(socket);
				socket.connect(new InetSocketAddress(loopback, port), 200);
			}
		}
		catch (SocketTimeoutException ste) {
			return loopback;
		}
		catch (IOException ioe) {
		}

		if (listener != null) {
			listener.close();
		}

		InetAddress address = InetAddress.getByName(testNet);

		try (Socket socket = new Socket()) {
			socket.connect(new InetSocketAddress(address, port), 200);
		}
		catch (SocketTimeoutException ste) {
			return address;
		}
		catch (IOException ioe) {
		}
		Assume.assumeTrue("No connect hangs: the accept backlog of " + loopback + ' ' + port +
			" did not fill and " + testNet + " is not routed nowhere", false);
		return null;
	}

	/**
	 * Free port on both test addresses.
	 */
	private int freePort() throws IOException {
		for (int i = 0; i < 100; i++) {
			int port;

			try (ServerSocket socket = new ServerSocket(0, 1, second)) {
				port = socket.getLocalPort();
			}

			try (ServerSocket socket = new ServerSocket(port, 1, first)) {
				return port;
			}
			catch (BindException be) {
			}
		}
		throw new IOException("No port free on both " + first + " and " + second);
	}

	/**
	 * TLS listener that forwards each connection to a plain node server port.
	 */
	private static final class TlsServer implements AutoCloseable {
		private final ServerSocket server;
		private final List<Socket> sockets = new CopyOnWriteArrayList<>();
		private final AtomicInteger connections = new AtomicInteger();
		private final int nodePort;

		private TlsServer(SSLContext context, InetAddress address, int port, int nodePort) throws IOException {
			this.server = context.getServerSocketFactory().createServerSocket(port, 8, address);
			this.nodePort = nodePort;
			start(this::accept);
		}

		private int connections() {
			return connections.get();
		}

		private void accept() {
			try {
				while (true) {
					Socket socket = server.accept();
					connections.incrementAndGet();
					sockets.add(socket);
					Socket node = new Socket(InetAddress.getLoopbackAddress(), nodePort);
					sockets.add(node);
					start(() -> copy(socket, node));
					start(() -> copy(node, socket));
				}
			}
			catch (IOException ioe) {
			}
		}

		private static void copy(Socket from, Socket to) {
			try {
				transfer(from.getInputStream(), to.getOutputStream());
			}
			catch (IOException ioe) {
			}

			try {
				to.close();
			}
			catch (IOException ioe) {
			}
		}

		private static void start(Runnable runnable) {
			Thread thread = new Thread(runnable, "staggered-tls");
			thread.setDaemon(true);
			thread.start();
		}

		@Override
		public void close() throws IOException {
			server.close();

			for (Socket socket : sockets) {
				socket.close();
			}
		}
	}

	private static boolean canBind(InetAddress address) {
		try (ServerSocket socket = new ServerSocket(0, 1, address)) {
			return true;
		}
		catch (IOException ioe) {
			return false;
		}
	}
}
