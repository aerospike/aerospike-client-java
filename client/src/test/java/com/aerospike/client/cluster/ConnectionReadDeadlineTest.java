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
import static org.junit.Assume.assumeTrue;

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
import com.aerospike.client.command.RecordParser;

public class ConnectionReadDeadlineTest {
	private static final int LENGTH = 20;
	private static final int BYTE_DELAY_MS = 50;
	private static final int SOCKET_TIMEOUT_MS = 30000;
	private static final int TOTAL_TIMEOUT_MS = 300;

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
			conn.readFully(buffer, LENGTH, Command.STATE_READ_DETAIL, SOCKET_TIMEOUT_MS, TOTAL_TIMEOUT_MS, deadline);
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
			conn.readFully(buffer, LENGTH, Command.STATE_READ_DETAIL, 0, TOTAL_TIMEOUT_MS, deadline);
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
			conn.readFully(buffer, LENGTH, Command.STATE_READ_HEADER, SOCKET_TIMEOUT_MS, TOTAL_TIMEOUT_MS, System.nanoTime() - 1);
			fail("Expected ReadTimeout");
		}
		catch (Connection.ReadTimeout rt) {
			assertEquals(0, rt.offset);
			assertEquals(Command.STATE_READ_HEADER, rt.state);
		}
	}

	@Test
	public void zeroTotalTimeoutReadsAllBytes() throws Exception {
		byte[] buffer = new byte[LENGTH];
		conn.readFully(buffer, LENGTH, Command.STATE_READ_DETAIL, SOCKET_TIMEOUT_MS, 0, 0);

		byte[] expected = new byte[LENGTH];

		for (int i = 0; i < LENGTH; i++) {
			expected[i] = (byte)i;
		}
		assertArrayEquals(expected, buffer);
	}

	@Test
	public void zeroDeadlineIsEnforcedWhenTotalTimeoutSet() throws Exception {
		// System.nanoTime() may be negative, so a real deadline can be exactly zero.
		assumeTrue(System.nanoTime() > 0);

		try {
			conn.readFully(new byte[LENGTH], LENGTH, Command.STATE_READ_DETAIL, SOCKET_TIMEOUT_MS, TOTAL_TIMEOUT_MS, 0);
			fail("Expected ReadTimeout");
		}
		catch (Connection.ReadTimeout rt) {
			assertEquals(0, rt.offset);
		}
	}

	@Test
	public void deadlineIgnoredWhenTotalTimeoutZero() throws Exception {
		byte[] buffer = new byte[LENGTH];
		conn.readFully(buffer, LENGTH, Command.STATE_READ_DETAIL, SOCKET_TIMEOUT_MS, 0, System.nanoTime() - 1);
		assertEquals(LENGTH - 1, buffer[LENGTH - 1]);
	}

	@Test
	public void recordParserEnforcesZeroDeadline() throws Exception {
		assumeTrue(System.nanoTime() > 0);

		try {
			new RecordParser(conn, new byte[LENGTH], SOCKET_TIMEOUT_MS, TOTAL_TIMEOUT_MS, 0);
			fail("Expected ReadTimeout");
		}
		catch (Connection.ReadTimeout rt) {
			assertEquals(Command.STATE_READ_HEADER, rt.state);
			assertEquals(0, rt.offset);
		}
	}
}
