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

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;

import com.aerospike.client.policy.ClientPolicy;

/**
 * Threads that run synchronous batch, scan and query node commands: a cached pool of daemon threads.
 */
public final class SyncThreads {
	public static ThreadFactory threadFactory() {
		return new ThreadDaemonFactory();
	}

	public static ExecutorService threadPool(ClientPolicy policy, ThreadFactory threadFactory) {
		if (policy.threadPool == null) {
			return Executors.newCachedThreadPool(threadFactory);
		}
		return policy.threadPool;
	}

	public static boolean sharedThreadPool(ClientPolicy policy) {
		return policy.sharedThreadPool;
	}

	public static int maxConcurrentThreads(int maxConcurrentThreads) {
		return maxConcurrentThreads;
	}

	public static void appendThreadsInUse(StringBuilder sb, int threadsInUse) {
		sb.append("threadsInUse: " + threadsInUse);
		sb.append(System.lineSeparator());
	}
}
