/*
 * Copyright 2012-2025 Aerospike, Inc.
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

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Host;
import com.aerospike.client.Info;
import com.aerospike.client.Log;
import com.aerospike.client.admin.AdminCommand;
import com.aerospike.client.admin.AdminCommand.LoginCommand;
import com.aerospike.client.command.Buffer;
import com.aerospike.client.discovery.TranslationMissMode;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.util.Crypto;
import com.aerospike.client.util.Util;
import com.aerospike.client.util.Version;

public final class NodeValidator {
	private static final int STAGGER_DELAY = 250;
	private static final int CONNECTED = 0;
	private static final int PENDING = 1;
	private static final int FAILED = 2;

	Node fallback;
	String name;
	String hostname;
	Host primaryHost;
	InetSocketAddress primaryAddress;
	Connection primaryConn;
	byte[] sessionToken;
	long sessionExpiration;
	int features;
	Version serverVersion;

	/**
	 * Return first valid node referenced by seed host aliases. In most cases, aliases
	 * reference a single node.  If round robin DNS configuration is used, the seed host
	 * may have several addresses that reference different nodes in the cluster.
	 */
	public Node seedNode(Cluster cluster, Host host, Peers peers) throws Throwable {
		name = null;
		hostname = null;
		primaryHost = null;
		primaryAddress = null;
		primaryConn = null;
		sessionToken = null;
		sessionExpiration = 0;
		features = 0;

		InetAddress[] addresses = getAddresses(host);
		List<InetAddress> remaining = new ArrayList<InetAddress>(Arrays.asList(addresses));
		int timeout = connectTimeout(cluster);
		Throwable exception = null;

		while (! remaining.isEmpty()) {
			InetAddress address = (addresses.length > 1)? connectFirst(host, remaining, timeout, 0) : remaining.remove(0);

			if (address == null) {
				break;
			}

			try {
				validateAddress(cluster, address, host.tlsName, host.port, true, 0);
				setHostname(host, address);

				Node node = new Node(cluster, this);

				if (validatePeers(peers, node)) {
					return node;
				}
			}
			catch (Throwable e) {
				// Log exception and continue to next alias.
				if (Log.debugEnabled()) {
					Log.debug("Address " + address + ' ' + host.port + " failed: " + Util.getErrorMessage(e));
				}

				if (exception == null) {
					exception = e;
				}
			}
		}

		// Fallback signifies node exists, but is suspect.
		// Return null so other seeds can be tried.
		if (fallback != null) {
			return null;
		}

		if (exception != null) {
			throw exception;
		}
		throw noConnection(host, addresses.length, timeout);
	}

	private boolean validatePeers(Peers peers, Node node) {
		if (peers == null) {
			return true;
		}

		try {
			peers.refreshCount = 0;
			node.refreshPeers(peers);
		}
		catch (Throwable e) {
			node.close();
			throw e;
		}

		if (node.peersCount == 0) {
			// Node is suspect because multiple seeds are used and node does not have any peers.
			if (fallback == null) {
				fallback = node;
			}
			else {
				node.close();
			}
			return false;
		}

		// Node is valid. Drop fallback if it exists.
		if (fallback != null) {
			if (Log.infoEnabled()) {
				Log.info("Skip orphan node: " + fallback);
			}
			fallback.close();
			fallback = null;
		}
		return true;
	}

	/**
	 * Verify that a host alias references a valid node.
	 */
	public void validateNode(Cluster cluster, Host host) throws Throwable {
		InetAddress[] addresses = getAddresses(host);

		if (addresses.length > 1) {
			validateAny(cluster, host, addresses);
			return;
		}
		Throwable exception = null;

		for (InetAddress address : addresses) {
			try {
				validateAddress(cluster, address, host.tlsName, host.port, false, 0);
				setHostname(host, address);
				cluster.validAddresses.put(host.name + ':' + host.port, address);
				return;
			}
			catch (Throwable e) {
				// Log exception and continue to next alias.
				if (Log.debugEnabled()) {
					Log.debug("Address " + address + ' ' + host.port + " failed: " + Util.getErrorMessage(e));
				}

				if (exception == null) {
					exception = e;
				}
			}
		}
		// Exception can't be null here because getAddresses() will throw exception
		// if aliases length is zero.
		throw exception;
	}

	/**
	 * Validate the first address of a host with several addresses whose connect completes. Connects
	 * are started one at a time, the last validated address first, then in DNS order. When the address
	 * fails validation, the remaining addresses are tried the same way. All connects end by the tend
	 * interval, so one host cannot hold the tend for longer than that.
	 */
	private void validateAny(Cluster cluster, Host host, InetAddress[] addresses) throws Throwable {
		InetAddress preferred = cluster.validAddresses.get(host.name + ':' + host.port);
		List<InetAddress> remaining = new ArrayList<InetAddress>(addresses.length);

		if (preferred != null) {
			for (InetAddress address : addresses) {
				if (address.equals(preferred)) {
					remaining.add(address);
					break;
				}
			}
		}

		for (InetAddress address : addresses) {
			if (! address.equals(preferred)) {
				remaining.add(address);
			}
		}

		int timeout = connectTimeout(cluster);
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(cluster.tendInterval);
		Throwable exception = null;

		while (true) {
			InetAddress address = connectFirst(host, remaining, timeout, deadline);

			if (address == null) {
				break;
			}

			try {
				validateAddress(cluster, address, host.tlsName, host.port, false, 0);
				setHostname(host, address);
				cluster.validAddresses.put(host.name + ':' + host.port, address);
				return;
			}
			catch (Throwable e) {
				if (Log.debugEnabled()) {
					Log.debug("Address " + address + ' ' + host.port + " failed: " + Util.getErrorMessage(e));
				}

				if (exception == null) {
					exception = e;
				}
			}
		}

		if (exception != null) {
			throw exception;
		}
		throw new AerospikeException.Connection("No connection to " + host + " completed for " + addresses.length +
			" addresses with connect timeout " + timeout + "ms within tend interval " + cluster.tendInterval + "ms");
	}

	private static int connectTimeout(Cluster cluster) {
		return (cluster.connectTimeout > 0) ? cluster.connectTimeout : cluster.tendInterval;
	}

	private static AerospikeException.Connection noConnection(Host host, int count, int timeout) {
		return new AerospikeException.Connection("No connection to " + host + " completed for " + count +
			" addresses with connect timeout " + timeout + "ms");
	}

	/**
	 * Return the first address whose connect completes, or null when every connect fails or times out.
	 * Connects are started one at a time in list order, the next one when the stagger delay passes or
	 * at once when an earlier connect fails. Each connect has the full timeout, cut short by the deadline
	 * when one is given (0 means none). The returned address and the addresses whose connect failed are
	 * removed from the list.
	 */
	private static InetAddress connectFirst(Host host, List<InetAddress> addresses, int timeout, long deadline)
		throws IOException {

		long delay = TimeUnit.MILLISECONDS.toNanos(STAGGER_DELAY);
		long limit = TimeUnit.MILLISECONDS.toNanos(timeout);
		InetAddress connected = null;
		int next = 0;

		try (Selector selector = Selector.open()) {
			try {
				long start = System.nanoTime();

				while (connected == null) {
					long now = System.nanoTime();
					long expire = 0;
					boolean pending = false;

					for (SelectionKey key : selector.keys()) {
						if (! key.isValid()) {
							continue;
						}

						Attempt attempt = (Attempt)key.attachment();

						if (now - attempt.expire >= 0) {
							if (Log.debugEnabled()) {
								Log.debug("Address " + attempt.address + ' ' + host.port + " failed: connect timed out");
							}
							key.channel().close();
							addresses.remove(attempt.address);
							next--;
							start = now;
						}
						else if (! pending || attempt.expire - expire < 0) {
							expire = attempt.expire;
							pending = true;
						}
					}

					boolean open = deadline == 0 || now - deadline < 0;

					if (open && next < addresses.size() && now - start >= 0) {
						InetAddress address = addresses.get(next);
						long end = now + limit;

						if (deadline != 0 && end - deadline > 0) {
							end = deadline;
						}
						int state = startConnect(selector, address, host.port, end);

						if (state == CONNECTED) {
							connected = address;
							break;
						}

						if (state == PENDING) {
							next++;
							start = now + delay;
						}
						else {
							addresses.remove(next);
						}
						continue;
					}

					boolean more = open && next < addresses.size() && (deadline == 0 || start - deadline < 0);

					if (! pending && ! more) {
						break;
					}

					long wake = (more && (! pending || start - expire < 0)) ? start : expire;
					selector.select(Math.max(1, TimeUnit.NANOSECONDS.toMillis(wake - now + 999999)));

					for (SelectionKey key : selector.selectedKeys()) {
						SocketChannel channel = (SocketChannel)key.channel();
						InetAddress address = ((Attempt)key.attachment()).address;

						try {
							if (! channel.finishConnect()) {
								continue;
							}

							if (connected == null) {
								connected = address;
							}
						}
						catch (IOException e) {
							if (Log.debugEnabled()) {
								Log.debug("Address " + address + ' ' + host.port + " failed: " + Util.getErrorMessage(e));
							}
							addresses.remove(address);
							next--;
							start = System.nanoTime();
						}
						channel.close();
					}
					selector.selectedKeys().clear();
				}
			}
			finally {
				for (SelectionKey key : selector.keys()) {
					if (key.isValid()) {
						key.channel().close();
					}
				}
			}
		}

		if (connected != null) {
			addresses.remove(connected);
		}
		return connected;
	}

	private static int startConnect(Selector selector, InetAddress address, int port, long expire) throws IOException {
		SocketChannel channel = SocketChannel.open();

		try {
			channel.configureBlocking(false);

			if (channel.connect(new InetSocketAddress(address, port))) {
				channel.close();
				return CONNECTED;
			}
			channel.register(selector, SelectionKey.OP_CONNECT, new Attempt(address, expire));
			return PENDING;
		}
		catch (IOException e) {
			channel.close();

			if (Log.debugEnabled()) {
				Log.debug("Address " + address + ' ' + port + " failed: " + Util.getErrorMessage(e));
			}
			return FAILED;
		}
	}

	/**
	 * Verify that one address of a host references a valid node. The connect, login and info
	 * requests end within the timeout.
	 */
	void validateAlias(Cluster cluster, Host host, InetAddress address, int timeout) throws Exception {
		validateAddress(cluster, address, host.tlsName, host.port, false, timeout);
		setHostname(host, address);
	}

	private void setHostname(Host host, InetAddress address) {
		hostname = (isHostname(host.name) && address.equals(primaryAddress.getAddress())) ? host.name : null;
	}

	private static boolean isHostname(String name) {
		if (name.indexOf(':') >= 0) {
			return false;
		}

		for (int i = 0; i < name.length(); i++) {
			char c = name.charAt(i);

			if (c != '.' && ! Character.isDigit(c)) {
				return true;
			}
		}
		return false;
	}

	private static InetAddress[] getAddresses(Host host) {
		InetAddress[] addresses;

		try {
			addresses = InetAddress.getAllByName(host.name);
		}
		catch (UnknownHostException uhe) {
			throw new AerospikeException.Connection("Invalid host: " + host);
		}

		if (addresses.length == 0) {
			throw new AerospikeException.Connection("Failed to find addresses for " + host);
		}
		return addresses;
	}

	private String getB64userAgent(Cluster cluster) {
		String appIdValue;
		ClientPolicy clientPolicy = cluster.client.getClientPolicy();
		if (clientPolicy.appId != null) {
			appIdValue = clientPolicy.appId;
		} else {
			byte[] userBytes = cluster.getUser();
			if (userBytes != null && userBytes.length > 0) {
				appIdValue = Buffer.utf8ToString(userBytes, 0, userBytes.length);
			} else {
				appIdValue = "not-set";
			}
		}
		String userAgent = "1,java-" + cluster.client.getVersion() + "," + appIdValue;
		return Crypto.encodeBase64(userAgent.getBytes());
	}

	private void validateAddress(Cluster cluster, InetAddress address, String tlsName, int port, boolean detectLoadBalancer,
		int timeout) throws Exception {

		long deadline = (timeout > 0) ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout) : 0;
		boolean strictSeed = detectLoadBalancer && cluster.translationOnMiss == TranslationMissMode.STRICT;
		InetSocketAddress socketAddress = new InetSocketAddress(address, port);
		Connection conn = (cluster.tlsPolicy != null) ?
			new Connection(cluster.tlsPolicy, tlsName, socketAddress, (timeout > 0) ? timeout : cluster.connectTimeout) :
			new Connection(socketAddress, (timeout > 0) ? timeout : cluster.connectTimeout);

		try {
			conn.setDeadline(deadline);

			if (cluster.authEnabled) {
				// Login
				LoginCommand admin = new LoginCommand(cluster, conn);
				sessionToken = admin.sessionToken;
				sessionExpiration = admin.sessionExpiration;

				if (cluster.tlsPolicy != null && cluster.tlsPolicy.forLoginOnly) {
					// Switch to using non-TLS socket.
					SwitchClear sc = new SwitchClear(cluster, conn, tlsName, sessionToken, deadline);
					conn.close();
					address = sc.clearAddress;
					socketAddress = sc.clearSocketAddress;
					conn = sc.clearConn;

					// Disable load balancer detection since non-TLS address has already
					// been retrieved and translated via service info command.
					detectLoadBalancer = false;
					strictSeed = false;
				}
			}

			List<String> commands = new ArrayList<String>(6);
			commands.add("node");
			commands.add("partition-generation");
			commands.add("build");

			boolean validateCluster = cluster.validateClusterName();
			if (validateCluster) {
				commands.add("cluster-name");
			}

			String addressCommand = null;

			if (detectLoadBalancer && address.isLoopbackAddress()) {
				// Disable load balancer detection for localhost.
				detectLoadBalancer = false;
			}

			if (detectLoadBalancer || cluster.useServicesAlternate || strictSeed) {
				// Seed may be load balancer with changing address. Determine real address.
				// The alternate address list must also contain the node itself.
				// A strict seed must also have a translation for its own address.
				addressCommand = (cluster.tlsPolicy != null)?
					cluster.useServicesAlternate ? "service-tls-alt" : "service-tls-std" :
					cluster.useServicesAlternate ? "service-clear-alt" : "service-clear-std";

				commands.add(addressCommand);
			}

			// Issue commands.
			HashMap<String,String> map = Info.request(conn, commands);

			// Node returned results.
			this.primaryHost = new Host(address.getHostAddress(), tlsName, port);
			this.primaryAddress = socketAddress;
			this.primaryConn = conn;

			validateNode(map);
			validatePartitionGeneration(map);
			validateServerBuildVersion(map);

			boolean sendUserAgent = serverVersion.isGreaterOrEqual(Version.SERVER_VERSION_8_1);
			if (sendUserAgent) {
				Info.request(conn, "user-agent-set:value=" + getB64userAgent(cluster));
			}
			setFeatures(serverVersion);

			if (validateCluster) {
				validateClusterName(cluster, map);
			}

			if (cluster.useServicesAlternate) {
				validateAlternateAddress(map, addressCommand);
			}

			if (detectLoadBalancer) {
				setAddress(cluster, map, addressCommand, tlsName);
			}
			else if (strictSeed) {
				String result = map.get(addressCommand);

				if (result != null && result.length() > 0) {
					translateHosts(cluster, this.name, tlsName, Host.parseServiceHosts(result));
				}
			}

			if (deadline != 0) {
				conn.setDeadline(0);
				conn.setTimeout(cluster.connectTimeout);
			}
		}
		catch (Throwable e) {
			conn.close();
			throw e;
		}
	}

	private void validateNode(HashMap<String,String> map) {
		this.name = map.get("node");

		if (this.name == null) {
			throw new AerospikeException.InvalidNode("Node name is null");
		}
	}

	private void validatePartitionGeneration(HashMap<String,String> map) {
		String genString = map.get("partition-generation");
		int gen;

		try {
			gen = Integer.parseInt(genString);
		}
		catch (Throwable e) {
			throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost + " returned invalid partition-generation: " + genString);
		}

		if (gen == -1) {
			throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost + " is not yet fully initialized");
		}
	}

	private void validateServerBuildVersion(HashMap<String,String> map) {
		String build = map.get("build");
		serverVersion = Version.convertStringToVersion(build, name, primaryAddress);
	}

/*
		private void SetFeatures(Version serverVersion)
		{
			if (serverVersion >= Node.SERVER_VERSION_PSCAN)
			{
				features |= Node.HAS_PARTITION_SCAN;
			}
			else
			{
				// This client requires partition scan support. Partition scans were first
				// supported in server version 4.9. Do not allow any server node into the
				// cluster that is running server version < 4.9.
				if ((this.features & Node.HAS_PARTITION_SCAN) == 0)
				{
					throw new AerospikeException("Node " + this.name + ' ' + this.primaryHost +
						" version < 4.9. This client requires server version >= 4.9");
				}
			}

			if (serverVersion >= Node.SERVER_VERSION_QUERY_SHOW)
			{
				features |= Node.HAS_QUERY_SHOW;
			}

			if (serverVersion >= Node.SERVER_VERSION_PQUERY_BATCH_ANY)
			{
				features |= Node.HAS_BATCH_ANY;
				features |= Node.HAS_PARTITION_QUERY;
			}
		} 
 */


	private void setFeatures(Version serverVersion) {
		if (serverVersion.isGreaterOrEqual(Version.SERVER_VERSION_PSCAN)) {
			this.features |= Node.HAS_PARTITION_SCAN;
		} else {
			// This client requires partition scan support. Partition scans were first
			// supported in server version 4.9. Do not allow any server node into the
			// cluster that is running server version < 4.9.
			if ((this.features & Node.HAS_PARTITION_SCAN) == 0) {
				throw new AerospikeException("Node " + this.name + ' ' + this.primaryHost +
					" version < 4.9. This client requires server version >= 4.9");
			}
		}

		if (serverVersion.isGreaterOrEqual(Version.SERVER_VERSION_QUERY_SHOW)) {
			features |= Node.HAS_QUERY_SHOW;
		}

		if (serverVersion.isGreaterOrEqual(Version.SERVER_VERSION_PQUERY_BATCH_ANY)) {
			features |= Node.HAS_BATCH_ANY;
			features |= Node.HAS_PARTITION_QUERY;
		}

		if (serverVersion.isGreaterOrEqual(Version.SERVER_VERSION_8_1_2)) {
			features |= Node.HAS_QUERY_OPS_PROJECTION_EXT;
		}

		if (serverVersion.isGreaterOrEqual(Version.SERVER_VERSION_8_2_1)) {
			features |= Node.HAS_QUERY_ORDER_BY;
			features |= Node.HAS_VECTOR;
		}
	}

	private void validateClusterName(Cluster cluster, HashMap<String,String> map) {
		String id = map.get("cluster-name");

		if (id == null || ! cluster.clusterName.equals(id)) {
			throw new AerospikeException.InvalidNode("Node " + this.name + ' ' + this.primaryHost + ' ' +
					" expected cluster name '" + cluster.clusterName + "' received '" + id + "'");
		}
	}

	private void validateAlternateAddress(HashMap<String,String> map, String addressCommand) {
		String result = map.get(addressCommand);

		if (result == null || result.length() == 0) {
			throw new AerospikeException.AlternateAddressMissing(this.name, this.primaryHost);
		}
	}

	private void setAddress(Cluster cluster, HashMap<String,String> map, String addressCommand, String tlsName) {
		String result = map.get(addressCommand);

		if (result == null || result.length() == 0) {
			// Server does not support service level call (service-clear-std, ...).
			// Load balancer detection is not possible.
			return;
		}

		List<Host> hosts = translateHosts(cluster, this.name, tlsName, Host.parseServiceHosts(result));

		// Search real hosts for seed.
		for (Host h : hosts) {
			if (h.equals(this.primaryHost)) {
				// Found seed which is not a load balancer.
				return;
			}
		}

		// Seed not found, so seed is probably a load balancer.
		// Find first valid real host.
		for (Host h : hosts) {
			try {
				InetAddress[] addresses = InetAddress.getAllByName(h.name);

				for (InetAddress address : addresses) {
					try {
						InetSocketAddress socketAddress = new InetSocketAddress(address, h.port);
						Connection conn = (cluster.tlsPolicy != null) ?
							new Connection(cluster.tlsPolicy, tlsName, socketAddress, cluster.connectTimeout) :
							new Connection(socketAddress, cluster.connectTimeout);

						try {
							if (this.sessionToken != null) {
								if (! AdminCommand.authenticate(cluster,  conn, this.sessionToken)) {
									throw new AerospikeException("Authentication failed");
								}
							}

							// Authenticated connection.  Set real host.
							this.primaryHost = new Host(address.getHostAddress(), tlsName, h.port);
							this.primaryAddress = socketAddress;
							this.primaryConn.close();
							this.primaryConn = conn;
							return;
						}
						catch (Throwable e) {
							conn.close();
						}
					}
					catch (Throwable e) {
						// Try next address.
					}
				}
			}
			catch (Throwable e) {
				// Try next host.
			}
		}

		// Failed to find a valid address. IP Address is probably internal on the cloud
		// because the server access-address is not configured.  Log warning and continue
		// with original seed.
		if (Log.infoEnabled()) {
			Log.info("Invalid address " + result + ". access-address is probably not configured on server.");
		}
	}

	/**
	 * Translate the addresses a node advertises. A strict miss or a translator failure skips the
	 * address. When no address is left, the first of them is thrown.
	 */
	private static List<Host> translateHosts(Cluster cluster, String nodeName, String tlsName, List<Host> hosts) {
		List<Host> translated = new ArrayList<Host>(hosts.size());
		AerospikeException miss = null;

		for (Host host : hosts) {
			try {
				translated.add(cluster.translateAddress(nodeName, tlsName, host.name, host.port));
			}
			catch (AerospikeException.TranslationMiss | Cluster.TranslatorFailure e) {
				if (miss == null) {
					miss = e;
				}
			}
		}

		if (miss != null && translated.isEmpty()) {
			throw miss;
		}
		return translated;
	}

	private static int timeout(Cluster cluster, long deadline) {
		if (deadline == 0) {
			return cluster.connectTimeout;
		}

		long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

		if (remaining <= 0) {
			throw new AerospikeException.Connection("Validation did not complete in time");
		}
		return (int)remaining;
	}

	private static final class Attempt {
		private final InetAddress address;
		private final long expire;

		private Attempt(InetAddress address, long expire) {
			this.address = address;
			this.expire = expire;
		}
	}

	private static final class SwitchClear {
		private InetAddress clearAddress;
		private InetSocketAddress clearSocketAddress;
		private Connection clearConn;

		// Switch from TLS connection to non-TLS connection.
		private SwitchClear(Cluster cluster, Connection conn, String tlsName, byte[] sessionToken, long deadline)
			throws Exception {
			// Obtain non-TLS addresses.
			String command = cluster.useServicesAlternate ? "service-clear-alt" : "service-clear-std";
			HashMap<String,String> map = Info.request(conn, command, "node");
			String result = map.get(command);
			String nodeName = map.get("node");
			List<Host> hosts = Host.parseServiceHosts(result);
			Host clearHost;
			AerospikeException miss = null;
			int translated = 0;

			// Find first valid non-TLS host.
			for (Host host : hosts) {
				try {
					clearHost = cluster.translateAddress(nodeName, tlsName, host.name, host.port);
					translated++;

					InetAddress[] addresses = InetAddress.getAllByName(clearHost.name);

					for (InetAddress ia : addresses) {
						try {
							clearAddress = ia;
							clearSocketAddress = new InetSocketAddress(clearAddress, clearHost.port);
							clearConn = new Connection(clearSocketAddress, timeout(cluster, deadline));

							try {
								clearConn.setDeadline(deadline);

								if (sessionToken != null) {
									if (! AdminCommand.authenticate(cluster, clearConn, sessionToken)) {
										throw new AerospikeException("Authentication failed");
									}
								}
								return;  // Authenticated clear connection.
							}
							catch (Throwable e) {
								clearConn.close();
							}
						}
						catch (Throwable e) {
							// Try next address.
						}
					}
				}
				catch (AerospikeException.TranslationMiss | Cluster.TranslatorFailure e) {
					if (miss == null) {
						miss = e;
					}
				}
				catch (Throwable e) {
					// Try next host.
				}
			}

			if (miss != null && translated == 0) {
				throw miss;
			}
			throw new AerospikeException("Invalid non-TLS address: " + result);
		}
	}
}
