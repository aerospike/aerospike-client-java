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
package com.aerospike.test.tls;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import org.junit.After;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.Host;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.async.EventLoop;
import com.aerospike.client.async.EventLoopType;
import com.aerospike.client.async.EventPolicy;
import com.aerospike.client.async.NettyEventLoops;
import com.aerospike.client.async.NettyTlsContext;
import com.aerospike.client.cluster.Connection;
import com.aerospike.client.listener.WriteListener;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.policy.TlsPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.aerospike.test.util.TestBase;

import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;

/**
 * TLS protocol selection and client certificate rejection, sync and netty. The client reaches the
 * server through a JSSE TLS listener on 127.0.0.1 that terminates TLS and forwards plain TCP to the
 * server under test. Each test configures the listener's protocols and whether it rejects the
 * client certificate after the handshake, as a TLS 1.3 server does when the certificate is
 * blacklisted. The negotiated protocol is read from the listener's SSLSession.
 */
public class TestTlsProtocol extends TestBase {
	private static final String TLS_NAME = "tls-protocol-test";
	private static final String TLS12 = "TLSv1.2";
	private static final String TLS13 = "TLSv1.3";
	private static final int TIMEOUT = 5000;

	private static SSLContext clientContext;
	private static KeyStore keyStore;
	private static final char[] password = "password".toCharArray();

	private final List<Closeable> closeables = new ArrayList<>();

	@BeforeClass
	public static void certificates() throws Exception {
		Assume.assumeTrue("TLS listener forwards plain TCP; server under test uses TLS", args.tlsPolicy == null);

		File keytool = new File(System.getProperty("java.home"), "bin/keytool");
		Assume.assumeTrue("No keytool in " + keytool.getParent(), keytool.canExecute());

		Path dir = Files.createTempDirectory("tls-protocol");
		File store = dir.resolve("node.p12").toFile();

		try {
			Process process = new ProcessBuilder(keytool.getPath(), "-genkeypair", "-alias", "node", "-keyalg", "EC",
				"-dname", "CN=" + TLS_NAME, "-ext", "SAN=dns:" + TLS_NAME, "-validity", "2", "-storetype", "PKCS12",
				"-keystore", store.getPath(), "-storepass", "password", "-keypass", "password")
				.redirectErrorStream(true).start();
			ByteArrayOutputStream output = new ByteArrayOutputStream();
			copy(process.getInputStream(), output);
			assertEquals(output.toString(), 0, process.waitFor());

			keyStore = KeyStore.getInstance("PKCS12");

			try (InputStream in = Files.newInputStream(store.toPath())) {
				keyStore.load(in, password);
			}
		}
		finally {
			store.delete();
			dir.toFile().delete();
		}

		TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		trust.init(keyStore);
		clientContext = SSLContext.getInstance("TLS");
		clientContext.init(keyManagers(), trust.getTrustManagers(), null);
	}

	@After
	public void close() {
		for (int i = closeables.size() - 1; i >= 0; i--) {
			try {
				closeables.get(i).close();
			}
			catch (Exception e) {
			}
		}
	}

	@Test
	public void defaultProtocols() {
		assertArrayEquals(new String[] {TLS12, TLS13}, new TlsPolicy().protocols);
	}

	@Test
	public void defaultNegotiatesTls13Sync() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), false);
		putGet(client, "default13");
		assertNegotiated(listener, TLS13);
	}

	@Test
	public void defaultNegotiatesTls12Sync() throws Exception {
		Listener listener = listener(TLS12);
		AerospikeClient client = client(listener, tlsPolicy(), false);
		putGet(client, "default12");
		assertNegotiated(listener, TLS12);
	}

	@Test
	public void defaultNegotiatesTls13Netty() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), true);
		int tend = listener.accepted.get();
		putAsync(client, "default13");
		assertTrue("no netty connection", listener.accepted.get() > tend);
		assertNegotiated(listener, TLS13);
	}

	@Test
	public void defaultNegotiatesTls12Netty() throws Exception {
		Listener listener = listener(TLS12);
		AerospikeClient client = client(listener, tlsPolicy(), true);
		int tend = listener.accepted.get();
		putAsync(client, "default12");
		assertTrue("no netty connection", listener.accepted.get() > tend);
		assertNegotiated(listener, TLS12);
	}

	@Test
	public void tls13OnlyFailsAgainstTls12Sync() throws Exception {
		Listener listener = listener(TLS12);
		TlsPolicy policy = tlsPolicy(TLS13);

		try {
			new Connection(policy, TLS_NAME, listener.address(), TIMEOUT).close();
			fail("TLSv1.3 connected to a TLSv1.2 only listener");
		}
		catch (AerospikeException.Connection ae) {
			assertProtocolError(ae);
		}
		assertTrue(listener.waitHandshakeFailures(1));
		assertEquals(0, listener.protocols.size());
	}

	@Test
	public void tls13OnlyFailsAgainstTls12Netty() throws Exception {
		Listener listener = listener(TLS12);
		TlsPolicy policy = tlsPolicy();
		policy.nettyContext = new NettyTlsContext(tlsPolicy(TLS13));
		AerospikeClient client = client(listener, policy, true);
		int handshakes = listener.protocols.size();

		WritePolicy wp = writePolicy(1);

		try {
			putAsync(client, wp, new Key(args.namespace, args.set, "tls13only"));
			fail("TLSv1.3 connected to a TLSv1.2 only listener");
		}
		catch (AerospikeException.Connection ae) {
			assertProtocolError(ae);
			assertFalse(ae.getInDoubt());
		}
		assertEquals(handshakes, listener.protocols.size());
		assertTrue(listener.waitHandshakeFailures(2));
	}

	@Test
	public void tls12And13ConnectsToEither() throws Exception {
		for (String server : new String[] {TLS12, TLS13}) {
			Listener listener = listener(server);
			AerospikeClient client = client(listener, tlsPolicy(TLS12, TLS13), true);
			putGet(client, "either" + server);
			putAsync(client, "either" + server);
			new Connection(tlsPolicy(TLS12, TLS13), TLS_NAME, listener.address(), TIMEOUT).close();
			assertNegotiated(listener, server);
			assertTrue(listener.protocols.size() >= 3);
		}
	}

	@Test
	public void rejectedEveryConnectionIsNotInDoubtSync() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), false);
		listener.reject(-1);

		try {
			client.put(writePolicy(2), new Key(args.namespace, args.set, "rejectall"), new Bin("v", 1));
			fail("Write succeeded although every connection was rejected");
		}
		catch (AerospikeException.Connection ae) {
			assertRejected(ae, listener, 3);
		}
	}

	@Test
	public void rejectedFirstConnectionIsRetriedSync() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), false);
		listener.reject(1);

		Key key = new Key(args.namespace, args.set, "rejectfirst");
		client.put(writePolicy(2), key, new Bin("v", 7));

		assertEquals(1, listener.rejected.get());
		Record record = client.get(null, key);
		assertNotNull(record);
		assertEquals(7, record.getInt("v"));
	}

	@Test
	public void rejectedEveryConnectionIsNotInDoubtNetty() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), true);
		listener.reject(-1);

		try {
			putAsync(client, writePolicy(2), new Key(args.namespace, args.set, "rejectall"));
			fail("Write succeeded although every connection was rejected");
		}
		catch (AerospikeException.Connection ae) {
			assertRejected(ae, listener, 3);
		}
	}

	@Test
	public void rejectedFirstConnectionIsRetriedNetty() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), true);
		listener.reject(1);

		Key key = new Key(args.namespace, args.set, "rejectfirstnetty");
		putAsync(client, writePolicy(2), key);

		assertEquals(1, listener.rejected.get());
		Record record = client.get(null, key);
		assertNotNull(record);
		assertEquals(1, record.getInt("v"));
	}

	@Test
	public void rejectionRespectsTotalTimeoutSync() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), false);
		listener.reject(-1);

		WritePolicy wp = writePolicy(100);
		wp.totalTimeout = 1000;
		wp.sleepBetweenRetries = 400;
		long begin = System.nanoTime();

		try {
			client.put(wp, new Key(args.namespace, args.set, "rejecttimeout"), new Bin("v", 1));
			fail("Write succeeded although every connection was rejected");
		}
		catch (AerospikeException.Connection ae) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			assertFalse(ae.getInDoubt());
			assertTrue(causes(ae), hasCause(ae, SSLException.class));
			assertTrue("elapsed " + elapsed, elapsed < 2000);
			assertTrue("iterations " + ae.getIteration(), ae.getIteration() >= 2 && ae.getIteration() <= 4);
			assertTrue(listener.waitRejected(ae.getIteration()));
		}
	}

	@Test
	public void sslErrorAfterResponseIsInDoubtSync() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), false);
		Key key = new Key(args.namespace, args.set, "garble");
		WritePolicy wp = writePolicy(0);
		client.put(wp, key, new Bin("v", 1));
		int accepted = listener.accepted.get();
		listener.garble.set(true);

		try {
			client.put(wp, key, new Bin("v", 2));
			fail("Write succeeded on a corrupted TLS stream");
		}
		catch (AerospikeException.Connection ae) {
			assertTrue(ae.getInDoubt());
			assertTrue(hasCause(ae, SSLException.class));
		}
		assertEquals(accepted, listener.accepted.get());
		assertEquals(1, listener.garbled.get());
	}

	@Test
	public void sslErrorAfterResponseIsInDoubtNetty() throws Exception {
		Listener listener = listener(TLS13);
		AerospikeClient client = client(listener, tlsPolicy(), true);
		Key key = new Key(args.namespace, args.set, "garblenetty");
		WritePolicy wp = writePolicy(0);
		putAsync(client, wp, key);
		int accepted = listener.accepted.get();
		listener.garble.set(true);

		try {
			putAsync(client, wp, key);
			fail("Write succeeded on a corrupted TLS stream");
		}
		catch (AerospikeException ae) {
			assertTrue(ae.getInDoubt());
			assertTrue(hasCause(ae, SSLException.class));
		}
		assertEquals(accepted, listener.accepted.get());
		assertEquals(1, listener.garbled.get());
	}

	private void assertRejected(AerospikeException ae, Listener listener, int attempts) throws InterruptedException {
		assertFalse(ae.getInDoubt());
		assertTrue(causes(ae), hasCause(ae, SSLException.class));
		assertEquals(attempts, ae.getIteration());
		assertTrue(listener.waitRejected(attempts));
	}

	private static void assertProtocolError(AerospikeException ae) {
		assertTrue(causes(ae), hasCause(ae, SSLHandshakeException.class));
	}

	private static void assertNegotiated(Listener listener, String protocol) {
		assertTrue("no handshake", listener.protocols.size() > 0);

		for (String p : listener.protocols) {
			assertEquals(protocol, p);
		}
	}

	private static String causes(Throwable t) {
		StringBuilder sb = new StringBuilder();

		while (t != null) {
			if (sb.length() > 0) {
				sb.append(" <- ");
			}
			sb.append(t.getClass().getName()).append(": ").append(t.getMessage());
			t = t.getCause();
		}
		return sb.toString();
	}

	private static boolean hasCause(Throwable t, Class<?> type) {
		while (t != null) {
			if (type.isInstance(t)) {
				return true;
			}
			t = t.getCause();
		}
		return false;
	}

	private Listener listener(String... protocols) throws IOException {
		Listener listener = new Listener(protocols);
		closeables.add(listener);
		return listener;
	}

	private AerospikeClient client(Listener listener, TlsPolicy tlsPolicy, boolean netty) {
		ClientPolicy policy = new ClientPolicy();
		policy.user = args.user;
		policy.password = args.password;
		policy.authMode = args.authMode;
		policy.tlsPolicy = tlsPolicy;
		policy.timeout = TIMEOUT;
		policy.failIfNotConnected = true;
		// Every rejected connection counts as a node error; do not let backoff replace the retries.
		policy.maxErrorRate = 0;

		if (netty) {
			EventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
			closeables.add(() -> group.shutdownGracefully());
			policy.eventLoops = new NettyEventLoops(new EventPolicy(), group, EventLoopType.NETTY_NIO);
		}

		AerospikeClient client = new AerospikeClient(policy, new Host("127.0.0.1", TLS_NAME, listener.port()));
		closeables.add(client);
		return client;
	}

	private static TlsPolicy tlsPolicy(String... protocols) {
		TlsPolicy policy = new TlsPolicy();
		policy.context = clientContext;

		if (protocols.length > 0) {
			policy.protocols = protocols;
		}
		return policy;
	}

	private static WritePolicy writePolicy(int maxRetries) {
		WritePolicy policy = new WritePolicy();
		policy.socketTimeout = TIMEOUT;
		policy.totalTimeout = TIMEOUT * 2;
		policy.maxRetries = maxRetries;
		policy.sleepBetweenRetries = 0;
		return policy;
	}

	private static void putGet(AerospikeClient client, String userKey) {
		Key key = new Key(args.namespace, args.set, userKey);
		client.put(null, key, new Bin("v", userKey));
		Record record = client.get(null, key);
		assertNotNull(record);
		assertEquals(userKey, record.getString("v"));
	}

	private static void putAsync(AerospikeClient client, String userKey) throws Exception {
		putAsync(client, writePolicy(1), new Key(args.namespace, args.set, userKey));
	}

	private static void putAsync(AerospikeClient client, WritePolicy policy, Key key) throws Exception {
		EventLoop eventLoop = client.getCluster().eventLoops.next();
		CompletableFuture<Key> future = new CompletableFuture<>();

		client.put(eventLoop, new WriteListener() {
			@Override
			public void onSuccess(Key key) {
				future.complete(key);
			}

			@Override
			public void onFailure(AerospikeException ae) {
				future.completeExceptionally(ae);
			}
		}, policy, key, new Bin("v", 1));

		try {
			future.get(TIMEOUT * 4, TimeUnit.MILLISECONDS);
		}
		catch (ExecutionException ee) {
			throw (AerospikeException)ee.getCause();
		}
	}

	private static KeyManager[] keyManagers() throws Exception {
		KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
		keys.init(keyStore, password);
		return keys.getKeyManagers();
	}

	private static void copy(InputStream in, OutputStream out) throws IOException {
		byte[] buf = new byte[8192];
		int n;

		while ((n = in.read(buf)) >= 0) {
			out.write(buf, 0, n);
			out.flush();
		}
	}

	/**
	 * TLS listener on an ephemeral loopback port that requires a client certificate, terminates
	 * TLS and forwards each request to the server under test. A new server SSLContext per
	 * connection prevents session resumption, so every connection runs a full handshake.
	 */
	private static final class Listener implements Closeable {
		private static final int MSG_TYPE = 3;

		final AtomicInteger accepted = new AtomicInteger();
		final AtomicInteger rejected = new AtomicInteger();
		final AtomicInteger handshakeFailures = new AtomicInteger();
		final AtomicInteger garbled = new AtomicInteger();
		final AtomicBoolean garble = new AtomicBoolean();
		final List<String> protocols = new CopyOnWriteArrayList<>();
		private final AtomicInteger rejectCount = new AtomicInteger();
		private final String[] enabled;
		private final ServerSocket server;
		private final List<Socket> sockets = new CopyOnWriteArrayList<>();

		Listener(String... enabled) throws IOException {
			this.enabled = enabled;
			this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());

			Thread t = new Thread(this::acceptLoop, "tls-listener");
			t.setDaemon(true);
			t.start();
		}

		int port() {
			return server.getLocalPort();
		}

		InetSocketAddress address() {
			return new InetSocketAddress(InetAddress.getLoopbackAddress(), port());
		}

		/**
		 * Reject the client certificate on the next count connections, or on every connection
		 * when count is negative.
		 */
		void reject(int count) {
			rejectCount.set(count);
		}

		boolean waitRejected(int count) throws InterruptedException {
			long end = System.currentTimeMillis() + TIMEOUT;

			while (rejected.get() < count && System.currentTimeMillis() < end) {
				Thread.sleep(10);
			}
			return rejected.get() == count;
		}

		boolean waitHandshakeFailures(int count) throws InterruptedException {
			long end = System.currentTimeMillis() + TIMEOUT;

			while (handshakeFailures.get() < count && System.currentTimeMillis() < end) {
				Thread.sleep(10);
			}
			return handshakeFailures.get() >= count;
		}

		private boolean nextReject() {
			while (true) {
				int count = rejectCount.get();

				if (count == 0) {
					return false;
				}

				if (count < 0 || rejectCount.compareAndSet(count, count - 1)) {
					return true;
				}
			}
		}

		private void acceptLoop() {
			while (!server.isClosed()) {
				try {
					Socket plain = server.accept();
					sockets.add(plain);
					accepted.incrementAndGet();
					boolean reject = nextReject();
					Thread t = new Thread(() -> serve(plain, reject), "tls-listener-conn");
					t.setDaemon(true);
					t.start();
				}
				catch (IOException e) {
				}
			}
		}

		private void serve(Socket plain, boolean reject) {
			try {
				SSLContext context = SSLContext.getInstance("TLS");
				context.init(keyManagers(), new TrustManager[] {new ClientTrust(reject)}, null);

				SSLSocket ssl = (SSLSocket)context.getSocketFactory().createSocket(plain, null, plain.getPort(), false);
				sockets.add(ssl);
				ssl.setUseClientMode(false);
				ssl.setEnabledProtocols(enabled);
				ssl.setNeedClientAuth(true);

				try {
					ssl.startHandshake();
				}
				catch (IOException e) {
					if (reject) {
						rejected.incrementAndGet();
						// Keep the TCP connection open so the client's request is accepted and the
						// alert arrives on its first read.
						Thread.sleep(500);
					}
					else {
						handshakeFailures.incrementAndGet();
					}
					close(plain);
					return;
				}

				protocols.add(ssl.getSession().getProtocol());

				Socket target = new Socket(args.host, args.port);
				sockets.add(target);
				AtomicBoolean responded = new AtomicBoolean();
				Thread t = new Thread(() -> pumpResponses(target, ssl, responded), "tls-listener-pump");
				t.setDaemon(true);
				t.start();
				pumpRequests(ssl, plain, target, responded);
			}
			catch (Exception e) {
			}
			finally {
				close(plain);
			}
		}

		private void pumpRequests(SSLSocket ssl, Socket plain, Socket target, AtomicBoolean responded)
			throws IOException {
			DataInputStream in = new DataInputStream(ssl.getInputStream());
			OutputStream out = target.getOutputStream();
			byte[] header = new byte[8];

			try {
				while (true) {
					in.readFully(header);
					long proto = 0;

					for (int i = 0; i < 8; i++) {
						proto = (proto << 8) | (header[i] & 0xFF);
					}

					int size = (int)(proto & 0xFFFFFFFFFFFFL);
					byte[] body = new byte[size];
					in.readFully(body);

					if (header[1] == MSG_TYPE && responded.get() && garble.compareAndSet(true, false)) {
						// Corrupt the TLS stream of a connection that has already answered a command.
						garbled.incrementAndGet();
						OutputStream raw = plain.getOutputStream();
						raw.write(new byte[] {23, 3, 3, 0, 32});
						raw.write(new byte[32]);
						raw.flush();
						Thread.sleep(500);
						return;
					}

					out.write(header);
					out.write(body);
					out.flush();
				}
			}
			catch (InterruptedException ie) {
				Thread.currentThread().interrupt();
			}
			finally {
				close(target);
				close(ssl);
			}
		}

		private static void pumpResponses(Socket target, SSLSocket ssl, AtomicBoolean responded) {
			byte[] buf = new byte[8192];

			try {
				InputStream in = target.getInputStream();
				OutputStream out = ssl.getOutputStream();
				int n;

				while ((n = in.read(buf)) >= 0) {
					out.write(buf, 0, n);
					out.flush();
					responded.set(true);
				}
			}
			catch (IOException e) {
			}
			finally {
				close(target);
			}
		}

		@Override
		public void close() {
			close(server);

			for (Closeable s : sockets) {
				close(s);
			}
		}

		private static void close(Closeable c) {
			try {
				c.close();
			}
			catch (IOException e) {
			}
		}
	}

	/**
	 * Accept any client certificate, or reject every one as a server does after the handshake.
	 */
	private static final class ClientTrust implements X509TrustManager {
		private final boolean reject;

		ClientTrust(boolean reject) {
			this.reject = reject;
		}

		@Override
		public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
			if (reject) {
				throw new CertificateException("Client certificate rejected");
			}
		}

		@Override
		public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
			throw new CertificateException("Not a client");
		}

		@Override
		public X509Certificate[] getAcceptedIssuers() {
			return new X509Certificate[0];
		}
	}
}
