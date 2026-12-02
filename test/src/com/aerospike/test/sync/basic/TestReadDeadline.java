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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.Bin;
import com.aerospike.client.Host;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.Record;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.policy.Policy;
import com.aerospike.test.sync.TestSync;

/**
 * Sync command response reads are bounded by totalTimeout when the server response
 * trickles in slower than the socket timeout would ever detect.
 */
public class TestReadDeadline extends TestSync {
	private static final String BIN_NAME = "rdbin";
	private static final int KEY_COUNT = 4;
	private static final int TOTAL_TIMEOUT_MS = 500;
	private static final int MAX_ELAPSED_MS = 2000;
	// Slow enough that unpatched reads outlast totalTimeout, fast enough that they still finish.
	private static final int BYTE_DELAY_MS = 20;

	private static SlowProxy proxy;
	private static AerospikeClient proxyClient;
	private static Key[] keys;

	@BeforeClass
	public static void prepare() throws Exception {
		Assume.assumeTrue("Proxy inspects clear-text frames", args.tlsPolicy == null);

		Host host = Host.parseHosts(args.host, args.port)[0];
		proxy = new SlowProxy(host.name, host.port);

		ClientPolicy policy = new ClientPolicy();
		args.setClientPolicy(policy);
		proxyClient = new AerospikeClient(policy, new Host("127.0.0.1", proxy.getPort()));

		Node[] nodes = proxyClient.getNodes();

		for (Node node : nodes) {
			if (node.getHost().port != proxy.getPort()) {
				fail("Node " + node + " bypasses the proxy: cluster must be a single node reachable only through the seed");
			}
		}

		char[] chars = new char[64];
		Arrays.fill(chars, 'x');
		String value = new String(chars);

		keys = new Key[KEY_COUNT];

		for (int i = 0; i < KEY_COUNT; i++) {
			keys[i] = new Key(args.namespace, args.set, "readdeadline" + i);
			client.put(null, keys[i], new Bin(BIN_NAME, value));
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
				client.delete(null, key);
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
	public void getTimesOut() {
		Policy policy = new Policy(proxyClient.getReadPolicyDefault());
		policy.totalTimeout = TOTAL_TIMEOUT_MS;

		long begin = System.nanoTime();

		try {
			Record rec = proxyClient.get(policy, keys[0]);
			fail("Expected timeout. Received " + rec + " after " + elapsedMillis(begin) + " ms");
		}
		catch (AerospikeException.Timeout te) {
			assertElapsed(begin);
		}
	}

	@Test
	public void batchGetTimesOut() {
		BatchPolicy policy = new BatchPolicy(proxyClient.getBatchPolicyDefault());
		policy.totalTimeout = TOTAL_TIMEOUT_MS;

		long begin = System.nanoTime();

		try {
			Record[] recs = proxyClient.get(policy, keys);
			fail("Expected timeout. Received " + recs.length + " records after " + elapsedMillis(begin) + " ms");
		}
		catch (AerospikeException.BatchRecords br) {
			assertElapsed(begin);
			assertTimeoutCause(br);
		}
	}

	@Test
	public void batchWriteTimesOutInDoubt() {
		BatchPolicy policy = new BatchPolicy(proxyClient.getBatchParentPolicyWriteDefault());
		policy.totalTimeout = TOTAL_TIMEOUT_MS;

		long begin = System.nanoTime();

		try {
			proxyClient.operate(policy, null, keys, Operation.put(new Bin(BIN_NAME, "written")));
			fail("Expected timeout after " + elapsedMillis(begin) + " ms");
		}
		catch (AerospikeException.BatchRecordArray bra) {
			assertElapsed(begin);
			assertTimeoutCause(bra);
			assertEquals(KEY_COUNT, bra.records.length);

			for (BatchRecord br : bra.records) {
				assertTrue("Record not in doubt: " + br, br.inDoubt);
			}
		}
	}

	private static void assertTimeoutCause(AerospikeException ae) {
		assertTrue("Unexpected cause: " + ae.getCause(), ae.getCause() instanceof AerospikeException.Timeout);
	}

	private static void assertElapsed(long begin) {
		long elapsed = elapsedMillis(begin);
		assertTrue("Timeout took " + elapsed + " ms", elapsed < MAX_ELAPSED_MS);
	}

	private static long elapsedMillis(long begin) {
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
	}

	/**
	 * TCP proxy to one server. When armed, record responses (proto type 3 and 4) are forwarded
	 * one byte at a time. Info and admin frames are always forwarded at full speed so cluster
	 * tending is unaffected.
	 */
	private static final class SlowProxy implements Runnable {
		private static final int MSG_TYPE = 3;
		private static final int MSG_TYPE_COMPRESSED = 4;

		private final ServerSocket server;
		private final String targetHost;
		private final int targetPort;
		volatile boolean armed;

		SlowProxy(String targetHost, int targetPort) throws IOException {
			this.targetHost = targetHost;
			this.targetPort = targetPort;
			server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
			Thread t = new Thread(this, "slow-proxy-accept");
			t.setDaemon(true);
			t.start();
		}

		int getPort() {
			return server.getLocalPort();
		}

		void close() {
			try {
				server.close();
			}
			catch (IOException ignored) {
			}
		}

		@Override
		public void run() {
			while (!server.isClosed()) {
				try {
					Socket clientSide = server.accept();
					Socket serverSide = new Socket();
					serverSide.setTcpNoDelay(true);
					serverSide.connect(new InetSocketAddress(targetHost, targetPort), 5000);
					clientSide.setTcpNoDelay(true);
					start(() -> copyRequests(clientSide, serverSide));
					start(() -> copyResponses(serverSide, clientSide));
				}
				catch (IOException e) {
					// Server socket closed or target unreachable.
				}
			}
		}

		private static void start(Runnable r) {
			Thread t = new Thread(r, "slow-proxy-pump");
			t.setDaemon(true);
			t.start();
		}

		private static void copyRequests(Socket from, Socket to) {
			byte[] buf = new byte[8192];

			try {
				InputStream in = from.getInputStream();
				OutputStream out = to.getOutputStream();
				int n;

				while ((n = in.read(buf)) >= 0) {
					out.write(buf, 0, n);
					out.flush();
				}
			}
			catch (IOException ignored) {
			}
			finally {
				closeQuietly(from);
				closeQuietly(to);
			}
		}

		private void copyResponses(Socket from, Socket to) {
			byte[] header = new byte[8];

			try {
				InputStream in = from.getInputStream();
				OutputStream out = to.getOutputStream();

				while (readFully(in, header, 8)) {
					int type = header[1] & 0xff;
					long size = 0;

					for (int i = 2; i < 8; i++) {
						size = (size << 8) | (header[i] & 0xff);
					}

					byte[] body = new byte[(int)size];

					if (!readFully(in, body, body.length)) {
						break;
					}

					if (armed && (type == MSG_TYPE || type == MSG_TYPE_COMPRESSED)) {
						writeSlowly(out, header);
						writeSlowly(out, body);
					}
					else {
						out.write(header);
						out.write(body);
						out.flush();
					}
				}
			}
			catch (IOException | InterruptedException ignored) {
			}
			finally {
				closeQuietly(from);
				closeQuietly(to);
			}
		}

		private static void writeSlowly(OutputStream out, byte[] bytes) throws IOException, InterruptedException {
			for (byte b : bytes) {
				out.write(b);
				out.flush();
				Thread.sleep(BYTE_DELAY_MS);
			}
		}

		private static boolean readFully(InputStream in, byte[] buf, int length) throws IOException {
			int pos = 0;

			while (pos < length) {
				int n = in.read(buf, pos, length - pos);

				if (n < 0) {
					return false;
				}
				pos += n;
			}
			return true;
		}

		private static void closeQuietly(Socket s) {
			try {
				s.close();
			}
			catch (IOException ignored) {
			}
		}
	}
}
