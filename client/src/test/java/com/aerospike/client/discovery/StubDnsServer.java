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
package com.aerospike.client.discovery;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;

/**
 * In-process DNS server on a loopback UDP port, for tests. Answers A, AAAA and SRV queries from
 * in-memory records, with an optional additional section; unknown names get NXDOMAIN. Optionally
 * answers over TCP on the same port, truncates UDP answers, or returns raw responses.
 */
public final class StubDnsServer implements AutoCloseable {
	/**
	 * Build a raw response to a query.
	 */
	public interface Responder {
		byte[] respond(byte[] query);
	}

	public static final int A = 1;
	public static final int CNAME = 5;
	public static final int AAAA = 28;
	public static final int SRV = 33;
	public static final int NOERROR = 0;
	public static final int SERVFAIL = 2;
	public static final int NXDOMAIN = 3;
	public static final int NO_ANSWER = -1;

	private final DatagramSocket socket;
	private final Thread thread;
	private final Map<String,List<byte[]>> answers = new ConcurrentHashMap<>();
	private final Map<String,List<byte[]>> additional = new ConcurrentHashMap<>();
	private final Map<String,Integer> rcodes = new ConcurrentHashMap<>();
	private final Map<String,Responder> responders = new ConcurrentHashMap<>();
	private final List<String> queries = new CopyOnWriteArrayList<>();
	private final List<String> tcpQueries = new CopyOnWriteArrayList<>();
	private volatile boolean silent;
	private volatile boolean truncated;
	private final Socket reserved;
	private ServerSocket tcp;
	private Thread tcpThread;

	public StubDnsServer() throws SocketException {
		this(false);
	}

	/**
	 * @param silent	receive queries and never answer
	 */
	public StubDnsServer(boolean silent) throws SocketException {
		this.silent = silent;

		// Take a port below the ephemeral ranges (49152 on macOS, 32768 on Linux): on macOS a client's
		// wildcard socket can be given the port of a loopback-only server, and then receives its own query.
		// Hold the same TCP port, bound but not listening, so a later hangTcp() can always take it.
		DatagramSocket udp = null;
		Socket tcpPort = null;

		for (int i = 0; tcpPort == null; i++) {
			if (i == 100) {
				throw new SocketException("No loopback port free for both UDP and TCP");
			}

			int port = ThreadLocalRandom.current().nextInt(20000, 32000);

			try {
				udp = new DatagramSocket(port, InetAddress.getLoopbackAddress());
			}
			catch (SocketException se) {
				continue;
			}

			Socket s = new Socket();

			try {
				s.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
				tcpPort = s;
			}
			catch (IOException ioe) {
				closeQuietly(s);
				udp.close();
			}
		}
		this.socket = udp;
		this.reserved = tcpPort;
		this.thread = new Thread(this::run, "stub-dns");
		this.thread.setDaemon(true);
		this.thread.start();
	}

	public String address() {
		return "127.0.0.1:" + socket.getLocalPort();
	}

	public void setSilent(boolean silent) {
		this.silent = silent;
	}

	/**
	 * Answer every query with the truncated flag and no records, so the client retries over TCP.
	 */
	public StubDnsServer truncate() {
		this.truncated = true;
		return this;
	}

	/**
	 * Listen on the same TCP port and never answer. Connections complete in the backlog.
	 */
	public StubDnsServer hangTcp() throws Exception {
		reserved.close();
		tcp = new ServerSocket(socket.getLocalPort(), 50, InetAddress.getLoopbackAddress());
		return this;
	}

	/**
	 * Answer over TCP on the same port, with the records and without truncation.
	 */
	public StubDnsServer serveTcp() throws Exception {
		reserved.close();
		tcp = new ServerSocket(socket.getLocalPort(), 50, InetAddress.getLoopbackAddress());
		tcpThread = new Thread(this::runTcp, "stub-dns-tcp");
		tcpThread.setDaemon(true);
		tcpThread.start();
		return this;
	}

	/**
	 * Answer queries for name and type with the bytes built by responder, over UDP and TCP.
	 */
	public StubDnsServer raw(String name, int type, Responder responder) {
		responders.put(key(name, type), responder);
		return this;
	}

	/**
	 * Add a record with any owner and type to the answer section for name and type.
	 */
	public StubDnsServer answerRecord(String name, int type, String owner, int rrType, byte[] rdata) {
		answers.computeIfAbsent(key(name, type), k -> new CopyOnWriteArrayList<>()).add(record(owner, rrType, rdata));
		return this;
	}

	public StubDnsServer cname(String name, int type, String target) {
		return answerRecord(name, type, name, CNAME, encodeName(target));
	}

	public StubDnsServer a(String name, String... addresses) throws Exception {
		for (String address : addresses) {
			answer(name, A, InetAddress.getByName(address).getAddress());
		}
		return this;
	}

	public StubDnsServer aaaa(String name, String... addresses) throws Exception {
		for (String address : addresses) {
			answer(name, AAAA, InetAddress.getByName(address).getAddress());
		}
		return this;
	}

	public StubDnsServer srv(String name, int priority, int weight, int port, String target) {
		ByteBuffer bb = ByteBuffer.allocate(6);
		bb.putShort((short)priority).putShort((short)weight).putShort((short)port);
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		writeBytes(out, bb.array());
		writeBytes(out, encodeName(target));
		answer(name, SRV, out.toByteArray());
		return this;
	}

	/**
	 * Add an A record for target to the additional section of every answer for name.
	 */
	public StubDnsServer additionalA(String name, String target, String address) throws Exception {
		additional.computeIfAbsent(key(name, SRV), k -> new CopyOnWriteArrayList<>())
			.add(record(target, A, InetAddress.getByName(address).getAddress()));
		return this;
	}

	/**
	 * Set the response code for one name and type, or {@link #NO_ANSWER} to never answer it.
	 */
	public StubDnsServer rcode(String name, int type, int rcode) {
		rcodes.put(key(name, type), rcode);
		return this;
	}

	public void clear() {
		answers.clear();
		additional.clear();
		rcodes.clear();
	}

	/**
	 * Return the queries received, each as {@code name/type}.
	 */
	public List<String> queries() {
		return queries;
	}

	/**
	 * Return the queries received over TCP, each as {@code name/type}.
	 */
	public List<String> tcpQueries() {
		return tcpQueries;
	}

	public int port() {
		return socket.getLocalPort();
	}

	private void answer(String name, int type, byte[] rdata) {
		answers.computeIfAbsent(key(name, type), k -> new CopyOnWriteArrayList<>()).add(record(name, type, rdata));
	}

	private static String key(String name, int type) {
		String n = name.toLowerCase(Locale.ROOT);
		return (n.endsWith(".")? n : n + '.') + '/' + type;
	}

	private void run() {
		byte[] buf = new byte[512];

		while (! socket.isClosed()) {
			try {
				DatagramPacket packet = new DatagramPacket(buf, buf.length);
				socket.receive(packet);
				byte[] response = respond(Arrays.copyOf(packet.getData(), packet.getLength()), queries, truncated);

				if (response != null) {
					socket.send(new DatagramPacket(response, response.length, packet.getSocketAddress()));
				}
			}
			catch (Exception e) {
				if (socket.isClosed()) {
					return;
				}
			}
		}
	}

	private void runTcp() {
		while (! tcp.isClosed()) {
			try (Socket client = tcp.accept()) {
				DataInputStream in = new DataInputStream(client.getInputStream());
				byte[] query = new byte[in.readUnsignedShort()];
				in.readFully(query);
				byte[] response = respond(query, tcpQueries, false);

				if (response != null) {
					DataOutputStream out = new DataOutputStream(client.getOutputStream());
					out.writeShort(response.length);
					out.write(response);
					out.flush();
				}
			}
			catch (Exception e) {
				if (tcp.isClosed()) {
					return;
				}
			}
		}
	}

	private byte[] respond(byte[] query, List<String> received, boolean truncate) {
		ByteBuffer in = ByteBuffer.wrap(query);
		short id = in.getShort();
		short flags = in.getShort();
		in.getShort();
		in.getShort();
		in.getShort();
		in.getShort();
		int qstart = in.position();
		String qname = decodeName(in);
		int qtype = in.getShort() & 0xFFFF;
		in.getShort();
		int qend = in.position();
		String key = key(qname, qtype);
		received.add(key);

		if (silent) {
			return null;
		}

		Responder responder = responders.get(key);

		if (responder != null) {
			return responder.respond(query);
		}

		List<byte[]> an = answers.getOrDefault(key, Collections.emptyList());
		List<byte[]> ar = additional.getOrDefault(key, Collections.emptyList());
		Integer rcode = rcodes.get(key);

		if (rcode == null) {
			rcode = (an.isEmpty() && ! hasName(qname))? NXDOMAIN : NOERROR;
		}

		if (rcode == NO_ANSWER) {
			return null;
		}

		if (rcode != NOERROR || truncate) {
			an = Collections.emptyList();
			ar = Collections.emptyList();
		}

		ByteArrayOutputStream out = new ByteArrayOutputStream();
		ByteBuffer hdr = ByteBuffer.allocate(12);
		hdr.putShort(id);
		hdr.putShort((short)(0x8000 | 0x0400 | (truncate? 0x0200 : 0) | (flags & 0x0100) | 0x0080 | rcode));
		hdr.putShort((short)1).putShort((short)an.size()).putShort((short)0).putShort((short)ar.size());
		writeBytes(out, hdr.array());
		out.write(query, qstart, qend - qstart);

		for (byte[] rr : an) {
			writeBytes(out, rr);
		}
		for (byte[] rr : ar) {
			writeBytes(out, rr);
		}
		return out.toByteArray();
	}

	private boolean hasName(String name) {
		String prefix = key(name, 0);
		prefix = prefix.substring(0, prefix.length() - 1);

		for (String key : answers.keySet()) {
			if (key.startsWith(prefix)) {
				return true;
			}
		}
		return false;
	}

	static byte[] record(String name, int type, byte[] rdata) {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		writeBytes(out, encodeName(name));
		ByteBuffer bb = ByteBuffer.allocate(10);
		bb.putShort((short)type).putShort((short)1).putInt(60).putShort((short)rdata.length);
		writeBytes(out, bb.array());
		writeBytes(out, rdata);
		return out.toByteArray();
	}

	private static void writeBytes(ByteArrayOutputStream out, byte[] bytes) {
		out.write(bytes, 0, bytes.length);
	}

	static byte[] encodeName(String name) {
		ByteArrayOutputStream out = new ByteArrayOutputStream();

		for (String label : name.split("\\.")) {
			if (label.isEmpty()) {
				continue;
			}
			byte[] bytes = label.getBytes(StandardCharsets.US_ASCII);
			out.write(bytes.length);
			writeBytes(out, bytes);
		}
		out.write(0);
		return out.toByteArray();
	}

	private static String decodeName(ByteBuffer in) {
		List<String> labels = new ArrayList<>();
		int len;

		while ((len = in.get() & 0xFF) != 0) {
			byte[] bytes = new byte[len];
			in.get(bytes);
			labels.add(new String(bytes, StandardCharsets.US_ASCII));
		}
		return String.join(".", labels) + '.';
	}

	@Override
	public void close() throws Exception {
		reserved.close();

		if (tcp != null) {
			tcp.close();
		}
		socket.close();
		thread.join(1000);

		if (tcpThread != null) {
			tcpThread.join(1000);
		}
	}

	private static void closeQuietly(Socket s) {
		try {
			s.close();
		}
		catch (IOException ignore) {
		}
	}
}
