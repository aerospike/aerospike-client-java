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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.FileInputStream;
import java.io.FileWriter;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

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

import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;

/**
 * TLS 1.3 beside TLS 1.2 against a real Enterprise server with access control off that asks
 * every client for a certificate. Run by test/tls/run_tls13.sh, which starts the server with
 * each protocols setting. Skipped unless the environment below is set:
 * <ul>
 * <li>TLS13_SERVER: the server's protocols setting, for example TLSv1.2,TLSv1.3</li>
 * <li>TLS13_DIR: directory with ca.crt, client.p12, checker.p12 and the cert-blacklist file
 * blacklist.txt</li>
 * <li>TLS13_CLIENT_SERIAL: serial number of the certificate in client.p12</li>
 * <li>TLS13_NAME, TLS13_HOST, TLS13_PORT, TLS13_NAMESPACE: server tls-name, address and namespace</li>
 * <li>TLS13_PHASE: "versions" or "blacklist". The blacklist phase refuses client.p12 for the rest
 * of the server's life, so it runs last.</li>
 * </ul>
 */
public class TestTls13RealServer {
	private static final String TLS12 = "TLSv1.2";
	private static final String TLS13 = "TLSv1.3";
	private static final int TIMEOUT = 5000;
	private static final int LOAD = 200;
	private static final int BURST_WORKERS = 64;
	private static final long BURST_MS = 5000;
	private static final long BURST_PACE_MS = 25;
	private static final int BURST_WRITE_TIMEOUT = 10000;

	private static String server;
	private static String phase;
	private static String dir;
	private static String tlsName;
	private static String host;
	private static int port;
	private static String namespace;
	private static boolean server12;
	private static boolean server13;

	@BeforeClass
	public static void init() {
		server = System.getenv("TLS13_SERVER");
		Assume.assumeTrue("TLS13_SERVER is not set", server != null && ! server.isEmpty());
		phase = required("TLS13_PHASE");
		dir = required("TLS13_DIR");
		tlsName = required("TLS13_NAME");
		host = required("TLS13_HOST");
		port = Integer.parseInt(required("TLS13_PORT"));
		namespace = required("TLS13_NAMESPACE");
		server12 = server.contains(TLS12);
		server13 = server.contains(TLS13);
	}

	@Test
	public void defaultSettingsUseTheVersionTheServerPicks() throws Exception {
		Assume.assumeTrue(phase.equals("versions"));
		String newest = server13 ? TLS13 : TLS12;

		for (boolean netty : new boolean[] {false, true}) {
			Recording recording = new Recording(context("client"));
			TlsPolicy tp = new TlsPolicy();
			tp.context = recording;

			try (Netty loops = new Netty(netty); AerospikeClient client = client(tp, loops)) {
				load(client, netty ? loops : null, "default-" + mode(netty));
			}

			List<String> versions = netty ? recording.engines : recording.sockets;
			System.out.println("TLS13-RESULT check=default mode=" + mode(netty) + " server=" + server +
				" negotiated=" + versions);
			assertFalse("no " + mode(netty) + " connection", versions.isEmpty());

			for (String v : versions) {
				assertEquals(newest, v);
			}
		}
	}

	@Test
	public void aClientLimitedToOneVersionConnectsOnlyWhereItIsAllowed() throws Exception {
		Assume.assumeTrue(phase.equals("versions"));

		for (String version : new String[] {TLS12, TLS13}) {
			boolean allowed = server.contains(version);

			// Sync: a connection opens only over the version.
			TlsPolicy tp = new TlsPolicy();
			tp.context = context("client");
			tp.protocols = new String[] {version};
			String outcome;

			try {
				new Connection(tp, tlsName, new InetSocketAddress(host, port), TIMEOUT).close();
				outcome = "connected";
				assertTrue("sync client limited to " + version + " connected to " + server, allowed);

				try (AerospikeClient client = client(tp, null)) {
					load(client, null, "limited-sync-" + version);
				}
			}
			catch (AerospikeException.Connection ae) {
				outcome = "refused: " + messages(ae);
				assertFalse("sync client limited to " + version + " failed: " + messages(ae), allowed);
				assertTrue(messages(ae), protocolError(ae));
			}
			System.out.println("TLS13-RESULT check=limited mode=sync client=" + version + " server=" + server +
				" outcome=" + outcome);

			// Netty: the cluster tends with the default protocols; the event loop commands use the version.
			TlsPolicy limited = new TlsPolicy();
			limited.context = context("client");
			limited.protocols = new String[] {version};
			TlsPolicy tpn = new TlsPolicy();
			tpn.context = context("client");
			tpn.nettyContext = new NettyTlsContext(limited);

			try (Netty loops = new Netty(true); AerospikeClient client = client(tpn, loops)) {
				try {
					WritePolicy wp = new WritePolicy();
					wp.maxRetries = 1;
					putAsync(client, loops, wp, new Key(namespace, "tls13", "limited-netty-" + version));
					outcome = "connected";
					assertTrue("netty client limited to " + version + " connected to " + server, allowed);
				}
				catch (AerospikeException ae) {
					outcome = "refused: " + messages(ae);
					assertFalse("netty client limited to " + version + " failed: " + messages(ae), allowed);
					assertTrue(messages(ae), protocolError(ae));
				}
			}
			System.out.println("TLS13-RESULT check=limited mode=netty client=" + version + " server=" + server +
				" outcome=" + outcome);
		}
	}

	/**
	 * With access control off, a client whose certificate is put on the server's blacklist goes
	 * on over the connections it has, and every connection it opens from then on is refused.
	 * No write may be reported in doubt unless the server has it.
	 */
	@Test
	public void aRejectedCertificateLeavesNoWriteInDoubtThatTheServerNeverRead() throws Exception {
		Assume.assumeTrue(phase.equals("blacklist"));

		try (Netty loops = new Netty(true);
			AerospikeClient sync = client(bothVersions("client"), null);
			AerospikeClient netty = client(bothVersions("client"), loops);
			AerospikeClient checker = client(bothVersions("checker"), null)) {

			// A light load, so the clients hold a few connections.
			AtomicBoolean stop = new AtomicBoolean();
			Thread light = new Thread(() -> {
				int i = 0;

				while (! stop.get()) {
					try {
						sync.put(null, new Key(namespace, "tls13", "light"), new Bin("v", i));
						putAsync(netty, loops, new WritePolicy(), new Key(namespace, "tls13", "light-netty"));
					}
					catch (Exception e) {
					}
					i++;
					sleep(20);
				}
			});
			light.start();
			sleep(1000);

			// The server reads the blacklist again every second (tls-refresh-period 1).
			try (FileWriter w = new FileWriter(dir + "/blacklist.txt", true)) {
				w.write(required("TLS13_CLIENT_SERIAL") + "\n");
			}
			sleep(3000);

			Burst syncBurst = burst(sync, null, "sync");
			Burst nettyBurst = burst(netty, loops, "netty");
			stop.set(true);
			light.join();

			int syncNeverRead = neverRead(checker, syncBurst);
			int nettyNeverRead = neverRead(checker, nettyBurst);

			// The server does refuse the certificate by now.
			try (AerospikeClient refused = client(bothVersions("client"), null)) {
				fail("the blacklist did not take effect: a new client connected");
			}
			catch (AerospikeException ae) {
			}

			assertEquals("sync writes were reported in doubt that the server never read", 0, syncNeverRead);
			assertEquals("netty writes were reported in doubt that the server never read", 0, nettyNeverRead);
		}
	}

	private static final class Burst {
		final AtomicInteger ok = new AtomicInteger();
		final AtomicInteger failed = new AtomicInteger();
		final List<String> inDoubt = new CopyOnWriteArrayList<>();
		final Map<String,String[]> kinds = new TreeMap<>();
		final String mode;

		Burst(String mode) {
			this.mode = mode;
		}

		synchronized void kind(AerospikeException ae) {
			String kind = "code=" + ae.getResultCode() + " in_doubt=" + ae.getInDoubt();
			String[] entry = kinds.get(kind);

			if (entry == null) {
				kinds.put(kind, new String[] {"1", messages(ae)});
			}
			else {
				entry[0] = String.valueOf(Integer.parseInt(entry[0]) + 1);
			}
		}
	}

	private static Burst burst(AerospikeClient client, Netty loops, String mode) throws Exception {
		Burst burst = new Burst(mode);
		long end = System.currentTimeMillis() + BURST_MS;
		List<Thread> workers = new ArrayList<>();

		for (int w = 0; w < BURST_WORKERS; w++) {
			final int worker = w;
			Thread t = new Thread(() -> {
				WritePolicy policy = new WritePolicy();
				policy.socketTimeout = BURST_WRITE_TIMEOUT;
				policy.totalTimeout = BURST_WRITE_TIMEOUT;
				int i = 0;
				long next = System.currentTimeMillis();

				while (System.currentTimeMillis() < end) {
					long wait = next - System.currentTimeMillis();

					if (wait > 0) {
						sleep(wait);
					}
					next = Math.max(next + BURST_PACE_MS, System.currentTimeMillis());

					String name = "burst-" + mode + "-" + worker + "-" + i++;
					Key key = new Key(namespace, "tls13", name);

					try {
						if (loops == null) {
							client.put(policy, key, new Bin("v", 1));
						}
						else {
							putAsync(client, loops, policy, key);
						}
						burst.ok.incrementAndGet();
					}
					catch (AerospikeException ae) {
						burst.failed.incrementAndGet();

						if (ae.getInDoubt()) {
							burst.inDoubt.add(name);
						}
						burst.kind(ae);
					}
					catch (Exception e) {
						burst.failed.incrementAndGet();
						burst.kind(new AerospikeException(e));
					}
				}
			});
			t.start();
			workers.add(t);
		}

		for (Thread t : workers) {
			t.join();
		}
		return burst;
	}

	private static int neverRead(AerospikeClient checker, Burst burst) {
		int neverRead = 0;

		for (String name : burst.inDoubt) {
			if (! checker.exists(null, new Key(namespace, "tls13", name))) {
				neverRead++;
			}
		}
		System.out.println("TLS13-RESULT check=blacklist mode=" + burst.mode + " server=" + server +
			" ok=" + burst.ok.get() + " failed=" + burst.failed.get() + " in_doubt=" + burst.inDoubt.size() +
			" in_doubt_never_read=" + neverRead);

		for (Map.Entry<String,String[]> e : burst.kinds.entrySet()) {
			System.out.println("TLS13-SAMPLE mode=" + burst.mode + " " + e.getKey() + " count=" + e.getValue()[0] +
				" " + e.getValue()[1]);
		}
		return neverRead;
	}

	private static void load(AerospikeClient client, Netty loops, String tag) throws Exception {
		for (int i = 0; i < LOAD; i++) {
			Key key = new Key(namespace, "tls13", tag + "-" + i);

			if (loops == null) {
				client.put(null, key, new Bin("v", 1));
			}
			else {
				putAsync(client, loops, new WritePolicy(), key);
			}
			Record record = client.get(null, key);
			assertNotNull(record);
			assertEquals(1, record.getInt("v"));
		}
	}

	private static AerospikeClient client(TlsPolicy tp, Netty loops) {
		ClientPolicy policy = new ClientPolicy();
		policy.tlsPolicy = tp;
		policy.timeout = TIMEOUT;
		policy.failIfNotConnected = true;
		policy.maxErrorRate = 0;

		if (loops != null) {
			policy.eventLoops = loops.eventLoops;
		}
		return new AerospikeClient(policy, new Host(host, tlsName, port));
	}

	private static TlsPolicy bothVersions(String cert) throws Exception {
		TlsPolicy tp = new TlsPolicy();
		tp.context = context(cert);
		tp.protocols = new String[] {TLS12, TLS13};
		return tp;
	}

	private static void putAsync(AerospikeClient client, Netty loops, WritePolicy policy, Key key) throws Exception {
		EventLoop eventLoop = loops.eventLoops.next();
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
			future.get(BURST_WRITE_TIMEOUT * 3L, TimeUnit.MILLISECONDS);
		}
		catch (ExecutionException ee) {
			throw (AerospikeException)ee.getCause();
		}
	}

	private static boolean protocolError(Throwable t) {
		while (t != null) {
			if (t instanceof SSLHandshakeException || (t instanceof SSLException &&
				String.valueOf(t.getMessage()).contains("protocol"))) {
				return true;
			}
			t = t.getCause();
		}
		return false;
	}

	private static String messages(Throwable t) {
		StringBuilder sb = new StringBuilder();

		while (t != null) {
			if (sb.length() > 0) {
				sb.append(" <- ");
			}
			sb.append(t.getClass().getSimpleName()).append(": ").append(String.valueOf(t.getMessage()).replace('\n', ' '));
			t = t.getCause();
		}
		return sb.toString();
	}

	private static String mode(boolean netty) {
		return netty ? "netty" : "sync";
	}

	private static String required(String name) {
		String value = System.getenv(name);
		assertNotNull(name + " is not set", value);
		return value;
	}

	private static void sleep(long ms) {
		try {
			Thread.sleep(ms);
		}
		catch (InterruptedException ie) {
			Thread.currentThread().interrupt();
		}
	}

	private static SSLContext context(String cert) throws Exception {
		X509Certificate ca;

		try (InputStream is = new FileInputStream(dir + "/ca.crt")) {
			ca = (X509Certificate)CertificateFactory.getInstance("X.509").generateCertificate(is);
		}

		KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
		trustStore.load(null, null);
		trustStore.setCertificateEntry("ca", ca);
		TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		tmf.init(trustStore);

		char[] password = "password".toCharArray();
		KeyStore keyStore = KeyStore.getInstance("PKCS12");

		try (InputStream is = new FileInputStream(dir + "/" + cert + ".p12")) {
			keyStore.load(is, password);
		}
		KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
		kmf.init(keyStore, password);

		SSLContext ctx = SSLContext.getInstance("TLS");
		ctx.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
		return ctx;
	}

	private static final class Netty implements AutoCloseable {
		final EventLoopGroup group;
		final NettyEventLoops eventLoops;

		Netty(boolean enabled) {
			if (enabled) {
				group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
				eventLoops = new NettyEventLoops(new EventPolicy(), group, EventLoopType.NETTY_NIO);
			}
			else {
				group = null;
				eventLoops = null;
			}
		}

		@Override
		public void close() {
			if (group != null) {
				group.shutdownGracefully();
			}
		}
	}

	/**
	 * SSLContext that records the protocol each client socket and engine negotiates.
	 */
	private static final class Recording extends SSLContext {
		final List<String> sockets;
		final List<String> engines;

		Recording(SSLContext delegate) {
			this(delegate, new CopyOnWriteArrayList<>(), new CopyOnWriteArrayList<>());
		}

		private Recording(SSLContext delegate, List<String> sockets, List<String> engines) {
			super(new Spi(delegate, sockets, engines), delegate.getProvider(), delegate.getProtocol());
			this.sockets = sockets;
			this.engines = engines;
		}
	}

	private static final class Spi extends SSLContextSpi {
		private final SSLContext delegate;
		private final List<String> sockets;
		private final List<String> engines;

		Spi(SSLContext delegate, List<String> sockets, List<String> engines) {
			this.delegate = delegate;
			this.sockets = sockets;
			this.engines = engines;
		}

		@Override
		protected void engineInit(javax.net.ssl.KeyManager[] km, javax.net.ssl.TrustManager[] tm, SecureRandom sr) {
			throw new UnsupportedOperationException();
		}

		@Override
		protected SSLSocketFactory engineGetSocketFactory() {
			return new RecordingSocketFactory(delegate.getSocketFactory(), sockets);
		}

		@Override
		protected SSLServerSocketFactory engineGetServerSocketFactory() {
			return delegate.getServerSocketFactory();
		}

		@Override
		protected SSLEngine engineCreateSSLEngine() {
			return new RecordingEngine(delegate.createSSLEngine(), engines);
		}

		@Override
		protected SSLEngine engineCreateSSLEngine(String host, int port) {
			return new RecordingEngine(delegate.createSSLEngine(host, port), engines);
		}

		@Override
		protected SSLSessionContext engineGetServerSessionContext() {
			return delegate.getServerSessionContext();
		}

		@Override
		protected SSLSessionContext engineGetClientSessionContext() {
			return delegate.getClientSessionContext();
		}

		@Override
		protected SSLParameters engineGetDefaultSSLParameters() {
			return delegate.getDefaultSSLParameters();
		}

		@Override
		protected SSLParameters engineGetSupportedSSLParameters() {
			return delegate.getSupportedSSLParameters();
		}
	}

	private static final class RecordingSocketFactory extends SSLSocketFactory {
		private final SSLSocketFactory delegate;
		private final List<String> protocols;

		RecordingSocketFactory(SSLSocketFactory delegate, List<String> protocols) {
			this.delegate = delegate;
			this.protocols = protocols;
		}

		private Socket record(Socket socket) {
			((SSLSocket)socket).addHandshakeCompletedListener(e -> protocols.add(e.getSession().getProtocol()));
			return socket;
		}

		@Override
		public Socket createSocket() throws java.io.IOException {
			return record(delegate.createSocket());
		}

		@Override
		public Socket createSocket(Socket s, String host, int port, boolean autoClose) throws java.io.IOException {
			return record(delegate.createSocket(s, host, port, autoClose));
		}

		@Override
		public Socket createSocket(String host, int port) throws java.io.IOException {
			return record(delegate.createSocket(host, port));
		}

		@Override
		public Socket createSocket(String host, int port, java.net.InetAddress localHost, int localPort)
			throws java.io.IOException {
			return record(delegate.createSocket(host, port, localHost, localPort));
		}

		@Override
		public Socket createSocket(java.net.InetAddress host, int port) throws java.io.IOException {
			return record(delegate.createSocket(host, port));
		}

		@Override
		public Socket createSocket(java.net.InetAddress address, int port, java.net.InetAddress localAddress,
			int localPort) throws java.io.IOException {
			return record(delegate.createSocket(address, port, localAddress, localPort));
		}

		@Override
		public String[] getDefaultCipherSuites() {
			return delegate.getDefaultCipherSuites();
		}

		@Override
		public String[] getSupportedCipherSuites() {
			return delegate.getSupportedCipherSuites();
		}
	}

	private static final class RecordingEngine extends SSLEngine {
		private final SSLEngine delegate;
		private final List<String> protocols;
		private boolean recorded;

		RecordingEngine(SSLEngine delegate, List<String> protocols) {
			super(delegate.getPeerHost(), delegate.getPeerPort());
			this.delegate = delegate;
			this.protocols = protocols;
		}

		private SSLEngineResult record(SSLEngineResult result) {
			if (! recorded && result.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.FINISHED) {
				recorded = true;
				protocols.add(delegate.getSession().getProtocol());
			}
			return result;
		}

		@Override
		public SSLEngineResult wrap(ByteBuffer[] srcs, int offset, int length, ByteBuffer dst) throws SSLException {
			return record(delegate.wrap(srcs, offset, length, dst));
		}

		@Override
		public SSLEngineResult unwrap(ByteBuffer src, ByteBuffer[] dsts, int offset, int length) throws SSLException {
			return record(delegate.unwrap(src, dsts, offset, length));
		}

		@Override
		public Runnable getDelegatedTask() {
			return delegate.getDelegatedTask();
		}

		@Override
		public void closeInbound() throws SSLException {
			delegate.closeInbound();
		}

		@Override
		public boolean isInboundDone() {
			return delegate.isInboundDone();
		}

		@Override
		public void closeOutbound() {
			delegate.closeOutbound();
		}

		@Override
		public boolean isOutboundDone() {
			return delegate.isOutboundDone();
		}

		@Override
		public String[] getSupportedCipherSuites() {
			return delegate.getSupportedCipherSuites();
		}

		@Override
		public String[] getEnabledCipherSuites() {
			return delegate.getEnabledCipherSuites();
		}

		@Override
		public void setEnabledCipherSuites(String[] suites) {
			delegate.setEnabledCipherSuites(suites);
		}

		@Override
		public String[] getSupportedProtocols() {
			return delegate.getSupportedProtocols();
		}

		@Override
		public String[] getEnabledProtocols() {
			return delegate.getEnabledProtocols();
		}

		@Override
		public void setEnabledProtocols(String[] protocols) {
			delegate.setEnabledProtocols(protocols);
		}

		@Override
		public SSLSession getSession() {
			return delegate.getSession();
		}

		@Override
		public SSLSession getHandshakeSession() {
			return delegate.getHandshakeSession();
		}

		@Override
		public void beginHandshake() throws SSLException {
			delegate.beginHandshake();
		}

		@Override
		public SSLEngineResult.HandshakeStatus getHandshakeStatus() {
			return delegate.getHandshakeStatus();
		}

		@Override
		public void setUseClientMode(boolean mode) {
			delegate.setUseClientMode(mode);
		}

		@Override
		public boolean getUseClientMode() {
			return delegate.getUseClientMode();
		}

		@Override
		public void setNeedClientAuth(boolean need) {
			delegate.setNeedClientAuth(need);
		}

		@Override
		public boolean getNeedClientAuth() {
			return delegate.getNeedClientAuth();
		}

		@Override
		public void setWantClientAuth(boolean want) {
			delegate.setWantClientAuth(want);
		}

		@Override
		public boolean getWantClientAuth() {
			return delegate.getWantClientAuth();
		}

		@Override
		public void setEnableSessionCreation(boolean flag) {
			delegate.setEnableSessionCreation(flag);
		}

		@Override
		public boolean getEnableSessionCreation() {
			return delegate.getEnableSessionCreation();
		}

		@Override
		public SSLParameters getSSLParameters() {
			return delegate.getSSLParameters();
		}

		@Override
		public void setSSLParameters(SSLParameters params) {
			delegate.setSSLParameters(params);
		}
	}
}
