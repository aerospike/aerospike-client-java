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
package com.aerospike.client.vector;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

/**
 * Float16 gives IEEE 754 binary16 bits on both artifacts.
 */
public class Float16Test {
	@Test
	public void fromFloat() {
		assertBits(0x0000, 0.0f);
		assertBits(0x8000, -0.0f);
		assertBits(0x3c00, 1.0f);
		assertBits(0x3800, 0.5f);
		assertBits(0xc000, -2.0f);
		assertBits(0x7bff, 65504.0f);
		assertBits(0x7c00, 1.0e6f);
		assertBits(0x7c00, Float.POSITIVE_INFINITY);
		assertBits(0xfc00, Float.NEGATIVE_INFINITY);
		assertBits(0x0001, 5.9604645e-8f);
		assertBits(0x0000, 1.0e-9f);
		assertBits(0x3c01, 1.0009765625f);
		assertBits(0x3c00, 1.00048828125f);
		assertBits(0x3c02, 1.00146484375f);
	}

	@Test
	public void toFloat() {
		assertEquals(1.0f, Float16.toFloat((short)0x3c00), 0.0f);
		assertEquals(-2.0f, Float16.toFloat((short)0xc000), 0.0f);
		assertEquals(65504.0f, Float16.toFloat((short)0x7bff), 0.0f);
		assertEquals(5.9604645e-8f, Float16.toFloat((short)0x0001), 0.0f);
		assertEquals(Float.POSITIVE_INFINITY, Float16.toFloat((short)0x7c00), 0.0f);
		assertTrue(Float.isNaN(Float16.toFloat((short)0x7e00)));
		assertTrue(Float.isNaN(Float16.toFloat(Float16.fromFloat(Float.NaN))));
	}

	private static void assertBits(int expected, float f) {
		assertEquals("bits of " + f, expected, Float16.fromFloat(f) & 0xffff);
	}
}
