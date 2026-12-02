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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.aerospike.client.command.Command;

public class ConnectionReadDeadlineTest {
	private static final int LENGTH = 20;
	private static final int BYTE_DELAY_MS = 50;
	private static final int SOCKET_TIMEOUT_MS = 30000;

	private ServerSocket server;
	private Thread sender;
	private Connection conn;

	@Before
	public void setUp() throws Exception {
		server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
		sender = new Thread(() -> {
			try (Socket s = server.accept()) {
				OutputStream out = s.getOutputStream();

				for (int i = 0; i < LENGTH; i++) {
					out.write(i);
					out.flush();
					Thread.sleep(BYTE_DELAY_MS);
				}
				// Hold the socket open until the client closes it.
				s.getInputStream().read();
			}
			catch (Exception e) {
				// Client closed the connection.
			}
		});
		sender.setDaemon(true);
		sender.start();
		conn = new Connection(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getLocalPort()), SOCKET_TIMEOUT_MS);
	}

	@After
	public void tearDown() throws Exception {
		if (conn != null) {
			conn.close();
		}
		server.close();
		sender.join(5000);
	}

	@Test
	public void slowReadThrowsReadTimeoutAtDeadline() throws Exception {
		byte[] buffer = new byte[LENGTH];
		long begin = System.nanoTime();
		long deadline = begin + TimeUnit.MILLISECONDS.toNanos(300);

		try {
			conn.readFully(buffer, LENGTH, Command.STATE_READ_DETAIL, deadline, SOCKET_TIMEOUT_MS);
			fail("Expected ReadTimeout");
		}
		catch (Connection.ReadTimeout rt) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			assertTrue("elapsed " + elapsed + " ms", elapsed < 800);
			assertTrue(rt.offset > 0 && rt.offset < LENGTH);
			assertEquals(LENGTH, rt.length);
			assertEquals(Command.STATE_READ_DETAIL, rt.state);
		}
	}

	@Test
	public void slowReadWithZeroSocketTimeoutThrowsReadTimeoutAtDeadline() throws Exception {
		conn.setTimeout(0);

		byte[] buffer = new byte[LENGTH];
		long begin = System.nanoTime();
		long deadline = begin + TimeUnit.MILLISECONDS.toNanos(300);

		try {
			conn.readFully(buffer, LENGTH, Command.STATE_READ_DETAIL, deadline, 0);
			fail("Expected ReadTimeout");
		}
		catch (Connection.ReadTimeout rt) {
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
			assertTrue("elapsed " + elapsed + " ms", elapsed < 800);
		}
	}

	@Test
	public void passedDeadlineThrowsReadTimeoutBeforeRead() throws Exception {
		byte[] buffer = new byte[LENGTH];

		try {
			conn.readFully(buffer, LENGTH, Command.STATE_READ_HEADER, System.nanoTime() - 1, SOCKET_TIMEOUT_MS);
			fail("Expected ReadTimeout");
		}
		catch (Connection.ReadTimeout rt) {
			assertEquals(0, rt.offset);
			assertEquals(Command.STATE_READ_HEADER, rt.state);
		}
	}

	@Test
	public void zeroDeadlineReadsAllBytes() throws Exception {
		byte[] buffer = new byte[LENGTH];
		conn.readFully(buffer, LENGTH, Command.STATE_READ_DETAIL, 0, SOCKET_TIMEOUT_MS);

		byte[] expected = new byte[LENGTH];

		for (int i = 0; i < LENGTH; i++) {
			expected[i] = (byte)i;
		}
		assertArrayEquals(expected, buffer);
	}
}
