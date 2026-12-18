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
package com.aerospike.client.util;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * Client background threads in unit tests. {@code Cluster.close()} does not wait for the tend thread, and a
 * failed construction does not wait for the discovery thread, so either can still log after the client is
 * gone. The {@code Log} callback is global: a test that counts log messages must not install it while such a
 * thread is alive, and a test that creates clients must not leave one behind.
 */
public final class ClientThreads {
	private static final long TIMEOUT_SECONDS = 30;

	/**
	 * Wait for every client tend and discovery thread to exit. Call it only when no client is open.
	 */
	public static void awaitExit() {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);

		for (Thread thread : Thread.getAllStackTraces().keySet()) {
			String name = thread.getName();

			if (! name.equals("tend") && ! name.equals("discovery")) {
				continue;
			}

			try {
				long remaining = deadline - System.nanoTime();

				if (remaining > 0) {
					TimeUnit.NANOSECONDS.timedJoin(thread, remaining);
				}
			}
			catch (InterruptedException ie) {
				Thread.currentThread().interrupt();
				throw new AssertionError("Interrupted waiting for " + name + " thread to exit", ie);
			}

			if (thread.isAlive()) {
				throw new AssertionError(name + " thread did not exit within " + TIMEOUT_SECONDS + "s: " +
					Arrays.toString(thread.getStackTrace()));
			}
		}
	}

	private ClientThreads() {
	}
}
