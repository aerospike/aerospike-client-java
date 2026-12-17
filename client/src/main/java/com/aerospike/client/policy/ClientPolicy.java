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
package com.aerospike.client.policy;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Log;
import com.aerospike.client.async.EventLoops;
import com.aerospike.client.configuration.ConfigurationProvider;
import com.aerospike.client.configuration.serializers.Configuration;
import com.aerospike.client.configuration.serializers.DynamicConfiguration;
import com.aerospike.client.configuration.serializers.StaticConfiguration;
import com.aerospike.client.configuration.serializers.dynamicconfig.DynamicClientConfig;
import com.aerospike.client.configuration.serializers.staticconfig.StaticClientConfig;
import com.aerospike.client.configuration.serializers.staticconfig.StaticDiscoveryConfig;
import com.aerospike.client.configuration.serializers.staticconfig.StaticTranslationConfig;
import com.aerospike.client.discovery.AddressTranslator;
import com.aerospike.client.discovery.AwsEc2TagSeedCandidateProvider;
import com.aerospike.client.discovery.DiscoveryExecutionMode;
import com.aerospike.client.discovery.DnsSeedCandidateProvider;
import com.aerospike.client.discovery.PassThroughAddressTranslator;
import com.aerospike.client.discovery.PortMapAddressTranslator;
import com.aerospike.client.discovery.SeedCandidateProvider;
import com.aerospike.client.discovery.SeedMergePolicy;
import com.aerospike.client.discovery.StaticMapAddressTranslator;
import com.aerospike.client.discovery.TranslationMissMode;
import com.aerospike.client.util.Util;

/**
 * Container object for client policy Command.
 */
public class ClientPolicy {
	/**
	 * Optional event loops to use in asynchronous commands.
	 * <p>
	 * Default: null (async methods are disabled)
	 */
	public EventLoops eventLoops;

	/**
	 * User authentication to cluster.  Leave null for clusters running without restricted access.
	 * <p>
	 * Default: null
	 */
	public String user;

	/**
	 * Password authentication to cluster.  The password will be stored by the client and sent to server
	 * in hashed format.  Leave null for clusters running without restricted access.
	 * <p>
	 * Default: null
	 */
	public String password;

	/**
	 * Expected cluster name. If populated and {@link #validateClusterName} is true, the clusterName
	 * must match the cluster-name field in the service section in each server configuration. This
	 * ensures that the specified seed nodes belong to the expected cluster on startup.  If not,
	 * the client will refuse to add the node to the client's view of the cluster.
	 * <p>
	 * Default: null
	 */
	public String clusterName;

	/**
	 * Authentication mode.
	 * <p>
	 * Default: AuthMode.INTERNAL
	 */
	public AuthMode authMode = AuthMode.INTERNAL;

	/**
	 * Cluster tend info call timeout in milliseconds.  The timeout when opening a connection
	 * to the server node for the first time and when polling each node for cluster status.
	 * <p>
	 * Default: 1000
	 */
	public int timeout = 1000;

	/**
	 * Login timeout in milliseconds.  The timeout is used when user authentication is enabled and
	 * a node login is being performed.
	 * <p>
	 * Default: 5000
	 */
	public int loginTimeout = 5000;

	/**
	 * Cluster close timeout in milliseconds. Time to wait for pending async commands to complete
	 * when {@link com.aerospike.client.AerospikeClient#close()} is called. If close() is called
	 * from an event loop thread, the wait is not applied because that would cause deadlock.
	 * The possible values are:
	 * <ul>
	 * <li>-1: Close cluster immediately</li>
	 * <li>0: Wait indefinitely for pending async commands to complete before closing the cluster</li>
	 * <li>> 0: Wait milliseconds for pending async commands to complete before closing the cluster</li>
	 * </ul>
	 * Default: 0
	 */
	public int closeTimeout;

	/**
	 * Minimum number of synchronous connections allowed per server node.  Preallocate min connections
	 * on client node creation.  The client will periodically allocate new connections if count falls
	 * below min connections.
	 * <p>
	 * Server proto-fd-idle-ms and client {@link ClientPolicy#maxSocketIdle} should be set to zero
	 * (no reap) if minConnsPerNode is greater than zero.  Reaping connections can defeat the purpose
	 * of keeping connections in reserve for a future burst of activity.
	 * <p>
	 * <p>
	 * Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
     * the server will stop automatically reaping based on socket idle timeouts.
	 * <p>
	 * Default: 0
	 */
	public int minConnsPerNode;

	/**
	 * Maximum number of synchronous connections allowed per server node.  Commands will go
	 * through retry logic and potentially fail with "ResultCode.NO_MORE_CONNECTIONS" if the maximum
	 * number of connections would be exceeded.
	 * <p>
	 * The number of connections used per node depends on concurrent commands in progress
	 * plus sub-commands used for parallel multi-node commands (batch, scan, and query).
	 * One connection will be used for each command.
	 * <p>
	 * Default: 100
	 */
	public int maxConnsPerNode = 100;

	/**
	 * Minimum number of asynchronous connections allowed per server node.  Preallocate min connections
	 * on client node creation.  The client will periodically allocate new connections if count falls
	 * below min connections.
	 * <p>
	 * Server proto-fd-idle-ms and client {@link ClientPolicy#maxSocketIdle} should be set to zero
	 * (no reap) if asyncMinConnsPerNode is greater than zero.  Reaping connections can defeat the purpose
	 * of keeping connections in reserve for a future burst of activity.
	 * <p>
	 * Default: 0
	 */
	public int asyncMinConnsPerNode;

	/**
	 * Maximum number of asynchronous connections allowed per server node.  Commands will go
	 * through retry logic and potentially fail with "ResultCode.NO_MORE_CONNECTIONS" if the maximum
	 * number of connections would be exceeded.
	 * <p>
	 * The number of connections used per node depends on concurrent commands in progress
	 * plus sub-commands used for parallel multi-node commands (batch, scan, and query).
	 * One connection will be used for each command.
	 * <p>
	 * If the value is -1, the value will be set to {@link ClientPolicy#maxConnsPerNode}.
	 * <p>
	 * Default: -1 (Use maxConnsPerNode)
	 */
	public int asyncMaxConnsPerNode = -1;

	/**
	 * Number of synchronous connection pools used for each node.  Machines with 8 cpu cores or
	 * less usually need just one connection pool per node.  Machines with a large number of cpu
	 * cores may have their synchronous performance limited by contention for pooled connections.
	 * Contention for pooled connections can be reduced by creating multiple mini connection pools
	 * per node.
	 * <p>
	 * Default: 1
	 */
	public int connPoolsPerNode = 1;

	/**
	 * Maximum socket idle in seconds.  Socket connection pools will discard sockets
	 * that have been idle longer than the maximum.
	 * <p>
	 * Connection pools are now implemented by a LIFO stack.  Connections at the tail of the
	 * stack will always be the least used.  These connections are checked for maxSocketIdle
	 * once every 30 tend iterations (usually 30 seconds).
	 * <p>
	 * If server's proto-fd-idle-ms is greater than zero, then maxSocketIdle should be
	 * at least a few seconds less than the server's proto-fd-idle-ms, so the client does not
	 * attempt to use a socket that has already been reaped by the server.
	 * <p>
	 * If server's proto-fd-idle-ms is zero (no reap), then maxSocketIdle should also be zero.
	 * Connections retrieved from a pool in commands will not be checked for maxSocketIdle
	 * when maxSocketIdle is zero.  Idle connections will still be trimmed down from peak
	 * connections to min connections (minConnsPerNode and asyncMinConnsPerNode) using a
	 * hard-coded 55 second limit in the cluster tend thread.
	 * <p>
	 * <p>
	 * Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
     * the server will stop automatically reaping based on socket idle timeouts.
	 * <p>
	 * Default: 0
	 */
	public int maxSocketIdle = 0;

	/**
	 * Maximum number of errors allowed per node per {@link #errorRateWindow} before backoff
	 * algorithm throws {@link com.aerospike.client.AerospikeException.Backoff} on database
	 * commands to that node. If maxErrorRate is zero, there is no error limit and
	 * the exception will never be thrown.
	 * <p>
	 * The counted error types are any error that causes the connection to close (socket errors
	 * and client timeouts) and {@link com.aerospike.client.ResultCode#DEVICE_OVERLOAD}.
	 * <p>
	 * Default: 100
	 */
	public int maxErrorRate = 100;

	/**
	 * The number of cluster tend iterations that defines the window for {@link #maxErrorRate}.
	 * One tend iteration is defined as {@link #tendInterval} plus the time to tend all nodes.
	 * At the end of the window, the error count is reset to zero and backoff state is removed
	 * on all nodes.
	 * <p>
	 * Default: 1
	 */
	public int errorRateWindow = 1;

	/**
	 * Interval in milliseconds between cluster tends by maintenance thread.
	 * <p>
	 * Default: 1000
	 */
	public int tendInterval = 1000;

	/**
	 * Should cluster instantiation fail if the client fails to connect to a seed or
	 * all the seed's peers.
	 * <p>
	 * If true, throw an exception if all seed connections fail or a seed is valid,
	 * but all peers from that seed are not reachable.
	 * <p>
	 * If false, a partial cluster will be created and the client will automatically connect
	 * to the remaining nodes when they become available.
	 * <p>
	 * Default: true
	 */
	public boolean failIfNotConnected = true;

	/**
	 * When validateClusterName is true and {@link #clusterName} is populated, verify that
	 * clusterName matches the cluster-name field in the service section in each server
	 * configuration. This ensures that the specified seed nodes belong to the expected cluster on
	 * startup. If not, the client will refuse to add the node to the client's view of the cluster.
	 * <p>
	 * Default: true
	 */
	public boolean validateClusterName = true;

	/**
	 * Default read policy that is used when read command's policy is null.
	 */
	public Policy readPolicyDefault = new Policy();

	/**
	 * Default write policy that is used when write command's policy is null.
	 */
	public WritePolicy writePolicyDefault = new WritePolicy();

	/**
	 * Default scan policy that is used when scan command's policy is null.
	 *
	 * @deprecated
	 * Use {@link #queryPolicyDefault} with the query API instead.
	 */
	@Deprecated
	public ScanPolicy scanPolicyDefault = new ScanPolicy();

	/**
	 * Default query policy that is used when query command's policy is null.
	 */
	public QueryPolicy queryPolicyDefault = new QueryPolicy();

	/**
	 * Default parent policy used in batch read commands. Parent policy fields
	 * include socketTimeout, totalTimeout, maxRetries, etc...
	 */
	public BatchPolicy batchPolicyDefault = BatchPolicy.ReadDefault();

	/**
	 * Default parent policy used in batch write commands. Parent policy fields
	 * include socketTimeout, totalTimeout, maxRetries, etc...
	 */
	public BatchPolicy batchParentPolicyWriteDefault = BatchPolicy.WriteDefault();

	/**
	 * Default write policy used in batch operate commands.
	 * Write policy fields include generation, expiration, durableDelete, etc...
	 */
	public BatchWritePolicy batchWritePolicyDefault = new BatchWritePolicy();

	/**
	 * Default delete policy used in batch delete commands.
	 */
	public BatchDeletePolicy batchDeletePolicyDefault = new BatchDeletePolicy();

	/**
	 * Default user defined function policy used in batch UDF excecute commands.
	 */
	public BatchUDFPolicy batchUDFPolicyDefault = new BatchUDFPolicy();

	/**
	 * Default transaction policy when verifying record versions in a batch.
	 */
	public TxnVerifyPolicy txnVerifyPolicyDefault = new TxnVerifyPolicy();

	/**
	 * Default transaction policy when rolling the transaction records forward (commit)
	 * or back (abort) in a batch.
	 */
	public TxnRollPolicy txnRollPolicyDefault = new TxnRollPolicy();

	/**
	 * Default info policy that is used when info command's policy is null.
	 */
	public InfoPolicy infoPolicyDefault = new InfoPolicy();

	/**
	 * TLS secure connection policy for TLS enabled servers.
	 * TLS connections are only supported for AerospikeClient synchronous commands.
	 * <p>
	 * Default: null (Use normal sockets)
	 */
	public TlsPolicy tlsPolicy;

	/**
	 * TCP keep-alive configuration. If assigned, enable TCP keep-alive when using
	 * the native Netty epoll library.
	 * <p>
	 * Default: null (Do not enable TCP keep-alive)
	 */
	public TCPKeepAlive keepAlive;

	/**
	 * An IP translation table is used in cases where different clients use different server
	 * IP addresses.  This may be necessary when using clients from both inside and outside
	 * a local area network.  Default is no translation.
	 * <p>
	 * The key is the IP address returned from friend info requests to other servers.  The
	 * value is the real IP address used to connect to the server.
	 * <p>
	 * Default: null (no IP address translation)
	 * <p>
	 * YAML key: {@code static.client.ip_map}
	 */
	public Map<String,String> ipMap;

	/**
	 * Source of the seed hosts used to discover the cluster. When set, its hosts are combined with
	 * the seed hosts passed to the client constructor according to {@link #discoveryMergePolicy}.
	 * <p>
	 * Default: null (use {@link com.aerospike.client.discovery.StaticSeedCandidateProvider} with
	 * the seed hosts passed to the client constructor)
	 * <p>
	 * YAML key: {@code static.client.discovery.provider}: {@code static}, this default; {@code dns},
	 * {@link com.aerospike.client.discovery.DnsSeedCandidateProvider} built from the
	 * {@code static.client.discovery.dns} block; {@code aws-tags},
	 * {@link com.aerospike.client.discovery.AwsEc2TagSeedCandidateProvider} built from the
	 * {@code static.client.discovery.aws} block; or a name registered with
	 * {@link #registerSeedCandidateProvider}. Other providers are set in code. A provider built from
	 * YAML is built once, at client construction, and kept when the file is reloaded.
	 * <p>
	 * {@link SeedCandidateProvider#close()} is called on the provider once after
	 * {@link com.aerospike.client.AerospikeClient#close()}.
	 */
	public SeedCandidateProvider seedCandidateProvider;

	/**
	 * Translator applied to every server advertised address before the client connects to it.
	 * When set, {@link #ipMap} is ignored. Built-in translators:
	 * <ul>
	 * <li>{@code static-map}: {@link com.aerospike.client.discovery.StaticMapAddressTranslator},
	 * advertised host to host, port kept.</li>
	 * <li>{@code port-map}: {@link com.aerospike.client.discovery.PortMapAddressTranslator},
	 * advertised {@code host:port} or node name to {@code host:port}.</li>
	 * <li>{@code pass-through}: {@link com.aerospike.client.discovery.PassThroughAddressTranslator},
	 * every advertised address unchanged, for servers that advertise a client-reachable address and
	 * port per node.</li>
	 * </ul>
	 * <p>
	 * Default: null (use {@link com.aerospike.client.discovery.StaticMapAddressTranslator} with
	 * {@link #ipMap})
	 * <p>
	 * YAML keys: {@code static.client.translation.provider} ({@code static-map}, {@code port-map},
	 * {@code pass-through} or a name registered with {@link #registerAddressTranslator}) with
	 * {@code static.client.translation.static_map} or {@code static.client.translation.port_map}.
	 * <p>
	 * {@link AddressTranslator#close()} is called on the translator once after
	 * {@link com.aerospike.client.AerospikeClient#close()}, or when client construction fails.
	 */
	public AddressTranslator addressTranslator;

	/**
	 * Action taken when the address translator has no mapping for a server advertised endpoint.
	 * Applies to every translator, including the default
	 * {@link com.aerospike.client.discovery.StaticMapAddressTranslator} built from {@link #ipMap}.
	 * YAML key: {@code static.client.translation.on_miss}.
	 * <ul>
	 * <li>{@link TranslationMissMode#PASS_THROUGH} ({@code pass_through}): connect to the advertised
	 * endpoint unchanged, as {@link #ipMap} does for an unmapped address. When
	 * {@link #addressTranslator} is set, the miss is logged at warning level once per node and
	 * advertised endpoint.</li>
	 * <li>{@link TranslationMissMode#STRICT} ({@code strict}): do not connect to the advertised
	 * endpoint and do not create a node for it. The miss fails with
	 * {@link com.aerospike.client.AerospikeException.TranslationMiss}, which names the node, the
	 * advertised endpoint and the translator. A missed peer is logged at warning level and
	 * retried on the next cluster tend. A seed whose own advertised addresses all miss is not used:
	 * the miss is logged at warning level and the next seed is tried. When no seed is left and
	 * {@link #failIfNotConnected} is true, client construction fails with that exception.</li>
	 * </ul>
	 * A null value is treated as {@link TranslationMissMode#PASS_THROUGH}.
	 * <p>
	 * Default: {@link TranslationMissMode#PASS_THROUGH}
	 */
	public TranslationMissMode translationOnMiss = TranslationMissMode.PASS_THROUGH;

	/**
	 * Where periodic {@link #seedCandidateProvider} refreshes run when the provider's
	 * {@link SeedCandidateProvider#needsPeriodicRefresh()} returns true. When it returns false, the
	 * provider is called once, on the thread that constructs the client, and no thread is started
	 * in either mode.
	 * <ul>
	 * <li>{@link DiscoveryExecutionMode#THREAD}: the client starts one daemon thread, named
	 * {@code discovery}, that makes every refresh, the first one included, and publishes the seed
	 * list. The cluster tend thread only reads the published list and never calls the provider, so a
	 * slow provider never delays tend. Each call is measured against
	 * {@link #discoveryRefreshTimeout}. The thread stops when the client is closed.</li>
	 * <li>{@link DiscoveryExecutionMode#TEND}: the client starts no thread for discovery. The
	 * provider is called at client construction on the constructing thread, then on the cluster
	 * tend thread every {@link #discoveryRefreshInterval} / {@link #tendInterval} tend iterations,
	 * bounded by {@link #discoveryTendRefreshDeadline}. The provider must return true from
	 * {@link SeedCandidateProvider#supportsDeadline()}; otherwise client construction fails, as it
	 * does for {@link com.aerospike.client.discovery.AwsEc2TagSeedCandidateProvider}.</li>
	 * </ul>
	 * A null value is treated as {@link DiscoveryExecutionMode#THREAD}.
	 * <p>
	 * Default: {@link DiscoveryExecutionMode#THREAD}
	 * <p>
	 * YAML key: {@code static.client.discovery.execution_mode} ({@code thread} or {@code tend})
	 */
	public DiscoveryExecutionMode discoveryExecutionMode = DiscoveryExecutionMode.THREAD;

	/**
	 * Interval in milliseconds between periodic {@link #seedCandidateProvider} refreshes, made on
	 * the thread selected by {@link #discoveryExecutionMode}. When the provider's
	 * {@link SeedCandidateProvider#needsPeriodicRefresh()} returns true, this value must be greater
	 * or equal to {@link #tendInterval}; otherwise client construction fails. No periodic refresh is
	 * scheduled when the provider does not need it.
	 * <p>
	 * Default: 30000
	 * <p>
	 * YAML key: {@code static.client.discovery.refresh_interval_ms}
	 */
	public int discoveryRefreshInterval = 30000;

	/**
	 * Time limit in milliseconds for each {@link #seedCandidateProvider} call in
	 * {@link DiscoveryExecutionMode#THREAD} mode. The limit is measured, not enforced: a call is
	 * never interrupted. Closing the client waits at most this long for a call in flight. A call that returns later logs a warning and increments an overrun count;
	 * its result is still published when the call succeeds, including an empty result, which the
	 * {@link #discoveryMergePolicy} then applies. The last good seed list is kept only when the call
	 * throws. There is no limit on the number of overruns.
	 * <p>
	 * Client construction waits at most this long for the first refresh. If it has not completed by
	 * then, the client continues with the seeds left by {@link #discoveryMergePolicy}, or fails with
	 * {@link com.aerospike.client.ResultCode#SEED_DISCOVERY_FAILED} when none are left; a first
	 * refresh that completes later is published for later re-seeds.
	 * <p>
	 * When the provider needs periodic refresh in thread mode, this value must be greater than zero,
	 * and the DNS and AWS EC2 seed provider timeouts must not exceed it; otherwise client
	 * construction fails. Ignored in {@link DiscoveryExecutionMode#TEND} mode. The default covers a
	 * cold {@code aws-tags} EC2 call, which takes several hundred milliseconds.
	 * <p>
	 * Default: 10000
	 * <p>
	 * YAML key: {@code static.client.discovery.refresh_timeout_ms}
	 */
	public int discoveryRefreshTimeout = 10000;

	/**
	 * Deadline in milliseconds for one periodic {@link #seedCandidateProvider} refresh on the
	 * tend thread in {@link DiscoveryExecutionMode#TEND} mode. The deadline is measured, not
	 * enforced: an overrunning call is never interrupted and blocks tend for its full duration. On
	 * overrun, a warning is logged and the overrun is counted; the call's result is still published
	 * when the call succeeds. The last good seed list is kept only when the call throws. After three
	 * consecutive overruns, the provider is no longer called from tend for the life of the client
	 * instance and the last published seed list is kept. A new client instance starts with no overruns.
	 * <p>
	 * When the provider needs periodic refresh in tend mode, this value must be greater than zero
	 * and less or equal to {@link #tendInterval} / 2; otherwise client construction fails. Ignored
	 * in {@link DiscoveryExecutionMode#THREAD} mode.
	 * <p>
	 * Default: 100
	 * <p>
	 * YAML key: {@code static.client.discovery.tend_refresh_deadline_ms}
	 */
	public int discoveryTendRefreshDeadline = 100;

	/**
	 * How the seed hosts passed to the client constructor (static seeds) and the hosts returned by
	 * {@link #seedCandidateProvider} (discovered seeds) are combined into the seed list. The seed
	 * list is used at cluster initialization and whenever the client re-seeds because no nodes
	 * are active; it is rebuilt only when the provider is called.
	 * <ul>
	 * <li>{@link SeedMergePolicy#MERGE}: static seeds first, then discovered seeds. An empty
	 * discovery result leaves the static seeds. Use for migration, resilience and a known-good
	 * endpoint while discovery catches up.</li>
	 * <li>{@link SeedMergePolicy#REPLACE}: as MERGE at initialization; afterwards each successful
	 * refresh's discovered seeds replace the list and static seeds are no longer tried. An empty
	 * refresh result empties the list. Use for greenfield cloud-native deployments where static
	 * seeds are legacy.</li>
	 * <li>{@link SeedMergePolicy#DISCOVERY_ONLY}: discovered seeds only; static seeds are used only
	 * when discovery returns an empty result. Use when the static seeds are an emergency fallback
	 * only.</li>
	 * </ul>
	 * Duplicate hosts (same name and port) are removed, keeping the first occurrence. When no
	 * provider is configured, every value yields the seed hosts passed to the client constructor.
	 * <p>
	 * Default: {@link SeedMergePolicy#MERGE}
	 * <p>
	 * YAML key: {@code static.client.discovery.merge_policy} ({@code merge}, {@code replace} or
	 * {@code discovery_only})
	 */
	public SeedMergePolicy discoveryMergePolicy = SeedMergePolicy.MERGE;

	/**
	 * Underlying thread pool used in synchronous batch, scan, and query commands. These commands
	 * are often sent to multiple server nodes in parallel threads.  A thread pool improves
	 * performance because threads do not have to be created/destroyed for each command.
	 * The default, null, indicates that the following daemon thread pool will be used:
	 * <pre>
	 * threadPool = Executors.newCachedThreadPool(new ThreadFactory() {
	 *     public final Thread newThread(Runnable runnable) {
	 *			Thread thread = new Thread(runnable);
	 *			thread.setDaemon(true);
	 *			return thread;
	 *		}
	 *	});
	 * </pre>
	 * Daemon threads automatically terminate when the program terminates.
	 * <p>
	 * This field is honoured by the JDK 8 artifact (aerospike-client-jdk8) and ignored by the
	 * JDK 21 artifact (aerospike-client-jdk21), which runs these commands in virtual threads.
	 * It is deprecated because the JDK 21 artifact ignores it.
	 * <p>
	 * Default: null (use Executors.newCachedThreadPool)
	 */
	@Deprecated
	public ExecutorService threadPool;

	/**
	 * Is threadPool shared between other client instances or classes.  If threadPool is
	 * not shared (default), threadPool will be shutdown when the client instance is closed.
	 * <p>
	 * If threadPool is shared, threadPool will not be shutdown when the client instance is
	 * closed. This shared threadPool should be shutdown manually before the program
	 * terminates.  Shutdown is recommended, but not absolutely required if threadPool is
	 * constructed to use daemon threads.
	 * <p>
	 * This field is honoured by the JDK 8 artifact (aerospike-client-jdk8) and ignored by the
	 * JDK 21 artifact (aerospike-client-jdk21). It is deprecated because the JDK 21 artifact
	 * ignores it.
	 * <p>
	 * Default: false
	 */
	@Deprecated
	public boolean sharedThreadPool;

	/**
	 * Flag to signify if alternate IP address discovery info commands should be used.
	 * <p>
	 * If false, use:<br>
	 * 	IP address: service-clear-std<br>
	 * 	TLS IP address: service-tls-std<br>
	 * 	Peers addresses: peers-clear-std<br>
	 * 	Peers TLS addresses: peers-tls-std
	 * 	<p>
	 * If true, use:<br>
	 * 	IP address: service-clear-alt<br>
	 * 	TLS IP address: service-tls-alt<br>
	 * 	Peers addresses: peers-clear-alt<br>
	 * 	Peers TLS addresses: peers-tls-alt
	 * 	<p>
	 * Default: false (use original "services" info request)
	 * <p>
	 * YAML keys: {@code static.client.use_services_alternate} and
	 * {@code dynamic.client.use_service_alternative}
	 */
	public boolean useServicesAlternate;

	/**
	 * For testing purposes only.  Do not modify.
	 * <p>
	 * Should the AerospikeClient instance communicate with the first seed node only
	 * instead of using the data partition map to determine which node to send the
	 * database command.
	 * <p>
	 * Default: false
	 */
	public boolean forceSingleNode;

	/**
	 * Track server rack data.  This field is useful when directing read commands to the server node
	 * that contains the key and exists on the same rack as the client.  This serves to lower cloud
	 * provider costs when nodes are distributed across different racks/data centers.
	 * <p>
	 * {@link ClientPolicy#rackId} or {@link ClientPolicy#rackIds}, {@link Replica#PREFER_RACK}
	 * and server rack configuration must also be set to enable this functionality.
	 * <p>
	 * Default: false
	 */
	public boolean rackAware;

	/**
	 * Rack where this client instance resides. If {@link ClientPolicy#rackIds} is set, rackId is ignored.
	 * <p>
	 * {@link ClientPolicy#rackAware}, {@link Replica#PREFER_RACK} and server rack
	 * configuration must also be set to enable this functionality.
	 * <p>
	 * Default: 0
	 */
	public int rackId;

	/**
	 * List of acceptable racks in order of preference. Nodes in rackIds[0] are chosen first.
	 * If a node is not found in rackIds[0], then nodes in rackIds[1] are searched, and so on.
	 * If rackIds is set, {@link ClientPolicy#rackId} is ignored.
	 * <p>
	 * {@link ClientPolicy#rackAware}, {@link Replica#PREFER_RACK} and server rack
	 * configuration must also be set to enable this functionality.
	 * <p>
	 * Default: null
	 */
	public List<Integer> rackIds;

	/**
	 * Application ID. Metrics are loosely tied to this. Changing the appId will not reset the metric counters.
	 */
	public String appId;

	private static final String DISCOVERY_PROVIDER = "static.client.discovery.provider";
	private static final String DISCOVERY_DNS = "static.client.discovery.dns";
	private static final String DISCOVERY_AWS = "static.client.discovery.aws";
	private static final String TRANSLATION_PROVIDER = "static.client.translation.provider";

	private Map<String,Function<Map<String,Object>,SeedCandidateProvider>> seedCandidateProviderFactories;
	private Map<String,Function<Map<String,Object>,AddressTranslator>> addressTranslatorFactories;
	private Registered<SeedCandidateProvider> registeredSeedCandidateProvider;
	private Registered<AddressTranslator> registeredAddressTranslator;

	/**
	 * Copy client policy from another client policy AND override certain policy attributes if they exist in the
	 * configProvider. Any policy overrides will not get logged.
	 */
	public ClientPolicy(ClientPolicy other, ConfigurationProvider configProvider) {
		this(other);
		updateFromConfig(configProvider, false);
	}

	/**
	 * Copy client policy from another client policy AND override certain policy attributes if they exist in the
	 * configProvider. Any default policy overrides will get logged.
	 */
	public ClientPolicy(ClientPolicy other, ConfigurationProvider configProvider, boolean isDefaultPolicy) {
		this(other);
		updateFromConfig(configProvider, isDefaultPolicy);
	}

	/**
	 * Copy client policy from another client policy.
	 */
	public ClientPolicy(ClientPolicy other) {
		this.eventLoops = other.eventLoops;
		this.user = other.user;
		this.password = other.password;
		this.clusterName = other.clusterName;
		this.authMode = other.authMode;
		this.timeout = other.timeout;
		this.loginTimeout = other.loginTimeout;
		this.closeTimeout = other.closeTimeout;
		this.minConnsPerNode = other.minConnsPerNode;
		this.maxConnsPerNode = other.maxConnsPerNode;
		this.asyncMinConnsPerNode = other.asyncMinConnsPerNode;
		this.asyncMaxConnsPerNode = other.asyncMaxConnsPerNode;
		this.connPoolsPerNode = other.connPoolsPerNode;
		this.maxSocketIdle = other.maxSocketIdle;
		this.maxErrorRate = other.maxErrorRate;
		this.errorRateWindow = other.errorRateWindow;
		this.tendInterval = other.tendInterval;
		this.failIfNotConnected = other.failIfNotConnected;
		this.validateClusterName = other.validateClusterName;
		this.readPolicyDefault = new Policy(other.readPolicyDefault);
		this.writePolicyDefault = new WritePolicy(other.writePolicyDefault);
		this.scanPolicyDefault = new ScanPolicy(other.scanPolicyDefault);
		this.queryPolicyDefault = new QueryPolicy(other.queryPolicyDefault);
		this.batchPolicyDefault = new BatchPolicy(other.batchPolicyDefault);
		this.batchParentPolicyWriteDefault = new BatchPolicy(other.batchParentPolicyWriteDefault);
		this.batchWritePolicyDefault = new BatchWritePolicy(other.batchWritePolicyDefault);
		this.batchDeletePolicyDefault = new BatchDeletePolicy(other.batchDeletePolicyDefault);
		this.batchUDFPolicyDefault = new BatchUDFPolicy(other.batchUDFPolicyDefault);
		this.txnVerifyPolicyDefault = new TxnVerifyPolicy(other.txnVerifyPolicyDefault);
		this.txnRollPolicyDefault = new TxnRollPolicy(other.txnRollPolicyDefault);
		this.infoPolicyDefault = new InfoPolicy(other.infoPolicyDefault);
		this.tlsPolicy = (other.tlsPolicy != null)? new TlsPolicy(other.tlsPolicy) : null;
		this.keepAlive = (other.keepAlive != null)? new TCPKeepAlive(other.keepAlive) : null;
		this.ipMap = other.ipMap;
		this.seedCandidateProvider = other.seedCandidateProvider;
		this.addressTranslator = other.addressTranslator;
		this.translationOnMiss = other.translationOnMiss;
		this.discoveryExecutionMode = other.discoveryExecutionMode;
		this.discoveryRefreshInterval = other.discoveryRefreshInterval;
		this.discoveryRefreshTimeout = other.discoveryRefreshTimeout;
		this.discoveryTendRefreshDeadline = other.discoveryTendRefreshDeadline;
		this.discoveryMergePolicy = other.discoveryMergePolicy;
		this.threadPool = other.threadPool;
		this.sharedThreadPool = (other.threadPool != null);
		this.useServicesAlternate = other.useServicesAlternate;
		this.forceSingleNode = other.forceSingleNode;
		this.rackAware = other.rackAware;
		this.rackId = other.rackId;
		this.rackIds = (other.rackIds != null)? new ArrayList<Integer>(other.rackIds) : null;
		this.appId = other.appId;
		this.seedCandidateProviderFactories = (other.seedCandidateProviderFactories != null)?
			new LinkedHashMap<>(other.seedCandidateProviderFactories) : null;
		this.addressTranslatorFactories = (other.addressTranslatorFactories != null)?
			new LinkedHashMap<>(other.addressTranslatorFactories) : null;
		this.registeredSeedCandidateProvider = other.registeredSeedCandidateProvider;
		this.registeredAddressTranslator = other.registeredAddressTranslator;
	}

	/**
	 * Default constructor.
	 */
	public ClientPolicy() {
	}

	/**
	 * Register a seed candidate provider factory under a name. When
	 * {@code static.client.discovery.provider} in the YAML config file names it, the client calls
	 * the factory with the other keys of the {@code static.client.discovery} block as the options
	 * map and sets {@link #seedCandidateProvider} to the result. A name that is neither built-in nor
	 * registered is an invalid setting.
	 * <p>
	 * The factory is called once, on the application thread that constructs the client. A reloaded
	 * config file that changes the name or options does not call it again; the client keeps the
	 * provider it was constructed with. The factory must not return null; an exception or a null
	 * result makes the config file invalid.
	 * <p>
	 * The {@link #ClientPolicy(ClientPolicy)} copy constructor copies registrations.
	 *
	 * @param name		provider name; must not be a built-in name ({@code static}, {@code dns},
	 * 					{@code aws-tags}) or a name already registered on this policy
	 * @param factory	builds the provider from the options map
	 * @throws AerospikeException	if the name is null, empty, built-in or already registered, or
	 * 								the factory is null
	 */
	public void registerSeedCandidateProvider(String name, Function<Map<String,Object>,SeedCandidateProvider> factory) {
		seedCandidateProviderFactories = register("seed candidate provider", name, factory,
			StaticDiscoveryConfig.PROVIDERS, seedCandidateProviderFactories);
	}

	/**
	 * Register an address translator factory under a name. When
	 * {@code static.client.translation.provider} in the YAML config file names it, the client calls
	 * the factory with the other keys of the {@code static.client.translation} block as the options
	 * map and sets {@link #addressTranslator} to the result. A name that is neither built-in nor
	 * registered is an invalid setting.
	 * <p>
	 * The factory is called once, on the application thread that constructs the client. A reloaded
	 * config file that changes the name or options does not call it again; the client keeps the
	 * translator it was constructed with. The factory must not return null; an exception or a null
	 * result makes the config file invalid.
	 * <p>
	 * The {@link #ClientPolicy(ClientPolicy)} copy constructor copies registrations.
	 *
	 * @param name		translator name; must not be a built-in name ({@code static-map},
	 * 					{@code port-map}, {@code pass-through}) or a name already registered on this
	 * 					policy
	 * @param factory	builds the translator from the options map
	 * @throws AerospikeException	if the name is null, empty, built-in or already registered, or
	 * 								the factory is null
	 */
	public void registerAddressTranslator(String name, Function<Map<String,Object>,AddressTranslator> factory) {
		addressTranslatorFactories = register("address translator", name, factory,
			StaticTranslationConfig.PROVIDERS, addressTranslatorFactories);
	}

	private static <T> Map<String,Function<Map<String,Object>,T>> register(
		String type,
		String name,
		Function<Map<String,Object>,T> factory,
		List<String> builtIn,
		Map<String,Function<Map<String,Object>,T>> factories
	) {
		if (name == null || name.isEmpty()) {
			throw new AerospikeException("Invalid " + type + " name: " + name);
		}

		if (builtIn.contains(name)) {
			throw new AerospikeException("Invalid " + type + " name '" + name + "': built-in name");
		}

		if (factories != null && factories.containsKey(name)) {
			throw new AerospikeException("Invalid " + type + " name '" + name + "': already registered");
		}

		if (factory == null) {
			throw new AerospikeException("Invalid " + type + " factory for '" + name + "': null");
		}

		if (factories == null) {
			factories = new LinkedHashMap<>();
		}
		factories.put(name, factory);
		return factories;
	}

	private static final class Registered<T> {
		final T instance;

		Registered(T instance) {
			this.instance = instance;
		}
	}

	private static <T> Registered<T> build(
		String path,
		String name,
		Map<String,Object> options,
		Map<String,Function<Map<String,Object>,T>> factories,
		Registered<T> previous
	) {
		if (previous != null) {
			return previous;
		}

		T instance;

		try {
			instance = factories.get(name).apply(options);
		}
		catch (Throwable e) {
			throw new AerospikeException("Invalid " + path + " value '" + name + "': factory failed: " + e, e);
		}

		if (instance == null) {
			throw new AerospikeException("Invalid " + path + " value '" + name + "': factory returned null");
		}
		return new Registered<>(instance);
	}

	private static Registered<SeedCandidateProvider> buildDns(
		DnsSeedCandidateProvider.Builder builder,
		Registered<SeedCandidateProvider> previous
	) {
		if (previous != null) {
			return previous;
		}

		try {
			return new Registered<>(builder.build());
		}
		catch (AerospikeException ae) {
			throw new AerospikeException("Invalid " + DISCOVERY_DNS + ": " + ae.getBaseMessage(), ae);
		}
	}

	private static Registered<SeedCandidateProvider> buildAwsTags(
		AwsEc2TagSeedCandidateProvider.Builder builder,
		Registered<SeedCandidateProvider> previous
	) {
		if (previous != null) {
			return previous;
		}

		try {
			return new Registered<>(builder.build());
		}
		catch (AerospikeException ae) {
			throw new AerospikeException("Invalid " + DISCOVERY_AWS + ": " + ae.getBaseMessage(), ae);
		}
	}

	private static void checkRegistered(
		String path,
		String name,
		Map<String,Object> options,
		List<String> yamlNames,
		Map<String,?> factories
	) {
		if (options != null && (factories == null || ! factories.containsKey(name))) {
			List<String> names = new ArrayList<>(yamlNames);

			if (factories != null) {
				names.addAll(factories.keySet());
			}
			throw new AerospikeException("Invalid " + path + " value '" + name + "': valid values: " +
				String.join(", ", names));
		}
	}

	private void validateErrorRateConfig() {
		float ratio = (errorRateWindow == 0)? (float) 0.0 : ((float)maxErrorRate / (float)errorRateWindow);

		if ( !(1 <= ratio && ratio <= 100)) {
			int mer = maxErrorRate;
			int erw = errorRateWindow;

			this.maxErrorRate = 100;
			this.errorRateWindow = 1;

			Log.warn("Invalid circuit breaker configuration: max_error_rate: " + mer + ", error_rate_window: " + erw +
					 ", ratio: " + ratio +". The ratio (max_error_rate/error_rate_window) must be between 1 and 100." +
					 " Resetting to defaults - max_error_rate: " + maxErrorRate + " and error_rate_window: " +
					 errorRateWindow);
		}
	}

	private void updateFromConfig(ConfigurationProvider configProvider, boolean log) {
		boolean logUpdate = false;
		if (configProvider == null) {
			return;
		}
		Configuration config = configProvider.fetchConfiguration();
		if (config == null) {
			return;
		}
		StaticConfiguration sConfig = config.getStaticConfiguration();
		if (sConfig == null) {
			return;
		}
		StaticClientConfig staCC = sConfig.getStaticClientConfig();
		if (staCC == null) {
			return;
		}

		if (staCC.discovery != null && staCC.discovery.provider != null) {
			checkRegistered(DISCOVERY_PROVIDER, staCC.discovery.provider.value, staCC.discovery.options,
				StaticDiscoveryConfig.YAML_PROVIDERS, seedCandidateProviderFactories);
		}

		if (staCC.translation != null && staCC.translation.provider != null) {
			checkRegistered(TRANSLATION_PROVIDER, staCC.translation.provider.value, staCC.translation.options,
				StaticTranslationConfig.PROVIDERS, addressTranslatorFactories);
		}

		if (log && Log.infoEnabled()) {
			logUpdate = true;
		}
		if (staCC.maxConnectionsPerNode != null && this.maxConnsPerNode != staCC.maxConnectionsPerNode.value) {
			this.maxConnsPerNode = staCC.maxConnectionsPerNode.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.maxConnsPerNode = " + this.maxConnsPerNode);
			}
		}
		if (staCC.minConnectionsPerNode != null && this.minConnsPerNode != staCC.minConnectionsPerNode.value) {
			this.minConnsPerNode = staCC.minConnectionsPerNode.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.minConnsPerNode = " + this.minConnsPerNode);
			}
		}
		if (staCC.asyncMaxConnectionsPerNode != null && this.asyncMaxConnsPerNode != staCC.asyncMaxConnectionsPerNode.value) {
			this.asyncMaxConnsPerNode = staCC.asyncMaxConnectionsPerNode.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.asyncMaxConnsPerNode = " + this.asyncMaxConnsPerNode);
			}
		}
		if (staCC.asyncMinConnectionsPerNode != null && this.asyncMinConnsPerNode != staCC.asyncMinConnectionsPerNode.value) {
			this.asyncMinConnsPerNode = staCC.asyncMinConnectionsPerNode.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.asyncMinConnsPerNode = " + this.asyncMinConnsPerNode);
			}
		}
		if (staCC.ipMap != null && !staCC.ipMap.equals(this.ipMap)) {
			this.ipMap = staCC.ipMap;
			if (logUpdate) {
				Log.info("Set ClientPolicy.ipMap = " + this.ipMap);
			}
		}
		if (staCC.useServicesAlternate != null && this.useServicesAlternate != staCC.useServicesAlternate.value) {
			this.useServicesAlternate = staCC.useServicesAlternate.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.useServicesAlternate = " + this.useServicesAlternate);
			}
		}

		StaticDiscoveryConfig discovery = staCC.discovery;

		if (discovery != null) {
			if (discovery.options != null || discovery.dns != null || discovery.aws != null) {
				Registered<SeedCandidateProvider> registered;

				if (discovery.dns != null) {
					registered = buildDns(discovery.dns, registeredSeedCandidateProvider);
				}
				else if (discovery.aws != null) {
					registered = buildAwsTags(discovery.aws, registeredSeedCandidateProvider);
				}
				else {
					registered = build(DISCOVERY_PROVIDER, discovery.provider.value, discovery.options,
						seedCandidateProviderFactories, registeredSeedCandidateProvider);
				}

				if (registered != registeredSeedCandidateProvider) {
					this.registeredSeedCandidateProvider = registered;
					this.seedCandidateProvider = registered.instance;
					if (logUpdate) {
						Log.info("Set ClientPolicy.seedCandidateProvider = " + discovery.provider.value);
					}
				}
			}
			else if (discovery.provider != null && this.seedCandidateProvider != null) {
				this.seedCandidateProvider = null;
				if (logUpdate) {
					Log.info("Set ClientPolicy.seedCandidateProvider = " + discovery.provider.value);
				}
			}
			if (discovery.mergePolicy != null && this.discoveryMergePolicy != discovery.mergePolicy) {
				this.discoveryMergePolicy = discovery.mergePolicy;
				if (logUpdate) {
					Log.info("Set ClientPolicy.discoveryMergePolicy = " + this.discoveryMergePolicy);
				}
			}
			if (discovery.executionMode != null && this.discoveryExecutionMode != discovery.executionMode) {
				this.discoveryExecutionMode = discovery.executionMode;
				if (logUpdate) {
					Log.info("Set ClientPolicy.discoveryExecutionMode = " + this.discoveryExecutionMode);
				}
			}
			if (discovery.refreshIntervalMs != null && this.discoveryRefreshInterval != discovery.refreshIntervalMs.value) {
				this.discoveryRefreshInterval = discovery.refreshIntervalMs.value;
				if (logUpdate) {
					Log.info("Set ClientPolicy.discoveryRefreshInterval = " + this.discoveryRefreshInterval);
				}
			}
			if (discovery.refreshTimeoutMs != null && this.discoveryRefreshTimeout != discovery.refreshTimeoutMs.value) {
				this.discoveryRefreshTimeout = discovery.refreshTimeoutMs.value;
				if (logUpdate) {
					Log.info("Set ClientPolicy.discoveryRefreshTimeout = " + this.discoveryRefreshTimeout);
				}
			}
			if (discovery.tendRefreshDeadlineMs != null && this.discoveryTendRefreshDeadline != discovery.tendRefreshDeadlineMs.value) {
				this.discoveryTendRefreshDeadline = discovery.tendRefreshDeadlineMs.value;
				if (logUpdate) {
					Log.info("Set ClientPolicy.discoveryTendRefreshDeadline = " + this.discoveryTendRefreshDeadline);
				}
			}
		}

		StaticTranslationConfig translation = staCC.translation;

		if (translation != null) {
			if (translation.provider != null) {
				switch (translation.provider.value) {
				case StaticTranslationConfig.PORT_MAP:
					this.addressTranslator = new PortMapAddressTranslator(translation.portMap);
					break;

				case StaticTranslationConfig.PASS_THROUGH:
					this.addressTranslator = PassThroughAddressTranslator.INSTANCE;
					break;

				case StaticTranslationConfig.STATIC_MAP:
					this.addressTranslator = (translation.staticMap != null)?
						new StaticMapAddressTranslator(translation.staticMap) : null;
					break;

				default:
					this.registeredAddressTranslator = build(TRANSLATION_PROVIDER, translation.provider.value,
						translation.options, addressTranslatorFactories, registeredAddressTranslator);
					this.addressTranslator = registeredAddressTranslator.instance;
					break;
				}
				if (logUpdate) {
					Log.info("Set ClientPolicy.addressTranslator = " + translation.provider.value);
				}
			}
			if (translation.onMiss != null && this.translationOnMiss != translation.onMiss) {
				this.translationOnMiss = translation.onMiss;
				if (logUpdate) {
					Log.info("Set ClientPolicy.translationOnMiss = " + this.translationOnMiss);
				}
			}
		}

		DynamicConfiguration dConfig = config.getDynamicConfiguration();
		if (dConfig == null) {
			return;
		}
		DynamicClientConfig dynCC = dConfig.getDynamicClientConfig();
		if (dynCC == null) {
			return;
		}
		if (dynCC.appId != null && !Objects.equals(this.appId, dynCC.appId.value)) {
			this.appId = dynCC.appId.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.appId = " + this.appId);
			}
		}
		if (dynCC.timeout != null && this.timeout != dynCC.timeout.value) {
			this.timeout = dynCC.timeout.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.timeout = " + this.timeout);
			}
		}
		if (dynCC.errorRateWindow != null && this.errorRateWindow != dynCC.errorRateWindow.value) {
			this.errorRateWindow = dynCC.errorRateWindow.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.errorRateWindow = " + this.errorRateWindow);
			}
		}
		if (dynCC.maxErrorRate != null && this.maxErrorRate != dynCC.maxErrorRate.value) {
			this.maxErrorRate = dynCC.maxErrorRate.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.maxErrorRate = " + this.maxErrorRate);
			}
		}
		validateErrorRateConfig();
		if (dynCC.failIfNotConnected != null && this.failIfNotConnected != dynCC.failIfNotConnected.value) {
			this.failIfNotConnected = dynCC.failIfNotConnected.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.failIfNotConnected = " + this.failIfNotConnected);
			}
		}
		if (dynCC.loginTimeout != null && this.loginTimeout != dynCC.loginTimeout.value) {
			this.loginTimeout = dynCC.loginTimeout.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.loginTimeout = " + this.loginTimeout);
			}
		}
		if (dynCC.maxSocketIdle != null && this.maxSocketIdle != dynCC.maxSocketIdle.value) {
			if (dynCC.maxSocketIdle.value < 0) {
				Log.error("Invalid maxSocketIdle in config: " + dynCC.maxSocketIdle.value);
			} else {
				this.maxSocketIdle = dynCC.maxSocketIdle.value;
				if (logUpdate) {
					Log.info("Set ClientPolicy.maxSocketIdle = " + this.maxSocketIdle);
				}
			}
		}
		if (dynCC.rackAware != null && this.rackAware != dynCC.rackAware.value) {
			this.rackAware = dynCC.rackAware.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.rackAware = " + this.rackAware);
			}
		}
		if (dynCC.rackIds != null && !Util.rackIdsEqual(this.rackIds, dynCC.rackIds.stream().mapToInt(i->i).toArray())) {
			this.rackIds = dynCC.rackIds;
			if (logUpdate) {
				Log.info("Set ClientPolicy.rackIds = " + this.rackIds);
			}
		}
		if (dynCC.tendInterval != null && this.tendInterval != dynCC.tendInterval.value) {
			this.tendInterval = dynCC.tendInterval.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.tendInterval = " + this.tendInterval);
			}
		}
		if (dynCC.useServiceAlternative != null && this.useServicesAlternate != dynCC.useServiceAlternative.value) {
			this.useServicesAlternate = dynCC.useServiceAlternative.value;
			if (logUpdate) {
				Log.info("Set ClientPolicy.useServicesAlternate = " + this.useServicesAlternate);
			}
		}
	}

	// Include setters to facilitate Spring's ConfigurationProperties.

	public void setEventLoops(EventLoops eventLoops) {
		this.eventLoops = eventLoops;
	}

	public void setUser(String user) {
		this.user = user;
	}

	public void setPassword(String password) {
		this.password = password;
	}

	public void setClusterName(String clusterName) {
		this.clusterName = clusterName;
	}

	public void setAuthMode(AuthMode authMode) {
		this.authMode = authMode;
	}

	public void setTimeout(int timeout) {
		this.timeout = timeout;
	}

	public void setLoginTimeout(int loginTimeout) {
		this.loginTimeout = loginTimeout;
	}

	public void setCloseTimeout(int closeTimeout) {
		this.closeTimeout = closeTimeout;
	}

	public void setMinConnsPerNode(int minConnsPerNode) {
		this.minConnsPerNode = minConnsPerNode;
	}

	public void setMaxConnsPerNode(int maxConnsPerNode) {
		this.maxConnsPerNode = maxConnsPerNode;
	}

	public void setAsyncMinConnsPerNode(int asyncMinConnsPerNode) {
		this.asyncMinConnsPerNode = asyncMinConnsPerNode;
	}

	public void setAsyncMaxConnsPerNode(int asyncMaxConnsPerNode) {
		this.asyncMaxConnsPerNode = asyncMaxConnsPerNode;
	}

	public void setConnPoolsPerNode(int connPoolsPerNode) {
		this.connPoolsPerNode = connPoolsPerNode;
	}

	public void setMaxSocketIdle(int maxSocketIdle) {
		this.maxSocketIdle = maxSocketIdle;
	}

	public void setMaxErrorRate(int maxErrorRate) {
		this.maxErrorRate = maxErrorRate;
	}

	public void setErrorRateWindow(int errorRateWindow) {
		this.errorRateWindow = errorRateWindow;
	}

	public void setTendInterval(int tendInterval) {
		this.tendInterval = tendInterval;
	}

	public void setFailIfNotConnected(boolean failIfNotConnected) {
		this.failIfNotConnected = failIfNotConnected;
	}

	public void setValidateClusterName(boolean validateClusterName) {
		this.validateClusterName = validateClusterName;
	}

	public void setReadPolicyDefault(Policy readPolicyDefault) {
		this.readPolicyDefault = readPolicyDefault;
	}

	public void setWritePolicyDefault(WritePolicy writePolicyDefault) {
		this.writePolicyDefault = writePolicyDefault;
	}

	/**
	 * @deprecated
	 * Use {@link #setQueryPolicyDefault(QueryPolicy)} and the query API instead.
	 */
	@Deprecated
	public void setScanPolicyDefault(ScanPolicy scanPolicyDefault) {
		this.scanPolicyDefault = scanPolicyDefault;
	}

	public void setQueryPolicyDefault(QueryPolicy queryPolicyDefault) {
		this.queryPolicyDefault = queryPolicyDefault;
	}

	public void setBatchPolicyDefault(BatchPolicy batchPolicyDefault) {
		this.batchPolicyDefault = batchPolicyDefault;
	}

	public void setBatchParentPolicyWriteDefault(BatchPolicy batchParentPolicyWriteDefault) {
		this.batchParentPolicyWriteDefault = batchParentPolicyWriteDefault;
	}

	public void setBatchWritePolicyDefault(BatchWritePolicy batchWritePolicyDefault) {
		this.batchWritePolicyDefault = batchWritePolicyDefault;
	}

	public void setBatchDeletePolicyDefault(BatchDeletePolicy batchDeletePolicyDefault) {
		this.batchDeletePolicyDefault = batchDeletePolicyDefault;
	}

	public void setBatchUDFPolicyDefault(BatchUDFPolicy batchUDFPolicyDefault) {
		this.batchUDFPolicyDefault = batchUDFPolicyDefault;
	}

	public void setTxnVerifyPolicyDefault(TxnVerifyPolicy txnVerifyPolicyDefault) {
		this.txnVerifyPolicyDefault = txnVerifyPolicyDefault;
	}

	public void setTxnRollPolicyDefault(TxnRollPolicy txnRollPolicyDefault) {
		this.txnRollPolicyDefault = txnRollPolicyDefault;
	}

	public void setInfoPolicyDefault(InfoPolicy infoPolicyDefault) {
		this.infoPolicyDefault = infoPolicyDefault;
	}

	public void setTlsPolicy(TlsPolicy tlsPolicy) {
		this.tlsPolicy = tlsPolicy;
	}

	public void setKeepAlive(TCPKeepAlive keepAlive) {
		this.keepAlive = keepAlive;
	}

	public void setIpMap(Map<String, String> ipMap) {
		this.ipMap = ipMap;
	}

	public void setSeedCandidateProvider(SeedCandidateProvider seedCandidateProvider) {
		this.seedCandidateProvider = seedCandidateProvider;
	}

	public void setAddressTranslator(AddressTranslator addressTranslator) {
		this.addressTranslator = addressTranslator;
	}

	public void setTranslationOnMiss(TranslationMissMode translationOnMiss) {
		this.translationOnMiss = translationOnMiss;
	}

	public void setDiscoveryExecutionMode(DiscoveryExecutionMode discoveryExecutionMode) {
		this.discoveryExecutionMode = discoveryExecutionMode;
	}

	public void setDiscoveryRefreshInterval(int discoveryRefreshInterval) {
		this.discoveryRefreshInterval = discoveryRefreshInterval;
	}

	public void setDiscoveryRefreshTimeout(int discoveryRefreshTimeout) {
		this.discoveryRefreshTimeout = discoveryRefreshTimeout;
	}

	public void setDiscoveryTendRefreshDeadline(int discoveryTendRefreshDeadline) {
		this.discoveryTendRefreshDeadline = discoveryTendRefreshDeadline;
	}

	public void setDiscoveryMergePolicy(SeedMergePolicy discoveryMergePolicy) {
		this.discoveryMergePolicy = discoveryMergePolicy;
	}

	public void setThreadPool(ExecutorService threadPool) {
		this.threadPool = threadPool;
	}

	public void setSharedThreadPool(boolean sharedThreadPool) {
		this.sharedThreadPool = sharedThreadPool;
	}

	public void setUseServicesAlternate(boolean useServicesAlternate) {
		this.useServicesAlternate = useServicesAlternate;
	}

	public void setForceSingleNode(boolean forceSingleNode) {
		this.forceSingleNode = forceSingleNode;
	}

	public void setRackAware(boolean rackAware) {
		this.rackAware = rackAware;
	}

	public void setRackId(int rackId) {
		this.rackId = rackId;
	}

	public void setRackIds(List<Integer> rackIds) {
		this.rackIds = rackIds;
	}

	public void setAppId(String appId) {
		this.appId = appId;
	}
}
