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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;

import org.junit.Test;

/**
 * The JDK 21 artifact allocates each command buffer on the heap.
 */
public class CommandBufferTest {
	@Test
	public void allocatesExactBuffers() {
		byte[] first = CommandBuffer.get(64);

		assertEquals(64, first.length);
		assertNotSame(first, CommandBuffer.get(64));
		assertNotSame(ThreadLocalData.getBuffer(), first);
		assertSame(first, CommandBuffer.resize(first, 64));

		byte[] larger = CommandBuffer.resize(first, 65);

		assertEquals(65, larger.length);
	}
}
