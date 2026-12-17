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
package com.aerospike.client.command;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

import java.util.HashSet;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;

/**
 * The JDK 21 artifact runs batch split retries in parallel virtual threads. A failed retry is
 * recorded in the batch status and does not stop the others, whatever respondAllKeys is.
 */
public class BatchRetryTest {
	@Test
	public void retriesRunInParallelVirtualThreads() {
		try (SplitRetryCommands c = new SplitRetryCommands(3, true)) {
			long begin = System.nanoTime();
			BatchRetry.execute(c.cluster, c.policy, c.status, c.commands);
			long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);

			assertEquals(3, c.threads.size());
			assertEquals(3, new HashSet<Thread>(c.threads).size());

			for (Thread t : c.threads) {
				assertTrue(t.isVirtual());
				assertNotSame(Thread.currentThread(), t);
			}
			assertTrue("elapsed " + elapsed + "ms", elapsed < 2 * SplitRetryCommands.DELAY);
			assertFalse(c.status.getStatus());
		}
	}

	@Test
	public void failedRetryDoesNotStopOthersWithoutRespondAllKeys() {
		try (SplitRetryCommands c = new SplitRetryCommands(3, false)) {
			BatchRetry.execute(c.cluster, c.policy, c.status, c.commands);

			assertEquals(3, c.threads.size());

			try {
				c.status.checkException();
				throw new AssertionError("Expected the retry error in the batch status");
			}
			catch (AerospikeException ae) {
				assertEquals(ResultCode.SERVER_NOT_AVAILABLE, ae.getResultCode());
			}
		}
	}
}
