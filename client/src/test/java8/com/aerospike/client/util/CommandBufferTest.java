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

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * The JDK 8 artifact hands out the thread local buffer.
 */
public class CommandBufferTest {
	@Test
	public void reusesThreadLocalBuffer() {
		byte[] first = CommandBuffer.get(64);

		assertSame(ThreadLocalData.getBuffer(), first);
		assertSame(first, CommandBuffer.get(128));
		assertSame(first, CommandBuffer.resize(first, first.length));

		byte[] larger = CommandBuffer.resize(first, first.length + 1);

		assertTrue(larger.length > first.length);
		assertSame(ThreadLocalData.getBuffer(), larger);
	}
}
