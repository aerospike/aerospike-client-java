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
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;

import org.junit.Test;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;

/**
 * The JDK 8 artifact runs batch split retries sequentially in the calling thread. Without
 * respondAllKeys, the first failed retry stops the rest and is thrown.
 */
public class BatchRetryTest {
	@Test
	public void retriesRunSequentiallyInCallingThread() {
		SplitRetryCommands c = new SplitRetryCommands(3, true);

		try {
			BatchRetry.execute(c.cluster, c.policy, c.status, c.commands);

			assertEquals(3, c.threads.size());

			for (Thread t : c.threads) {
				assertSame(Thread.currentThread(), t);
			}
			assertFalse(c.status.getStatus());
		}
		finally {
			c.close();
		}
	}

	@Test
	public void failedRetryStopsOthersWithoutRespondAllKeys() {
		SplitRetryCommands c = new SplitRetryCommands(3, false);

		try {
			BatchRetry.execute(c.cluster, c.policy, c.status, c.commands);
			fail("Expected the first retry error to be thrown");
		}
		catch (AerospikeException ae) {
			assertEquals(ResultCode.SERVER_NOT_AVAILABLE, ae.getResultCode());
			assertEquals(1, c.threads.size());
		}
		finally {
			c.close();
		}
	}
}
