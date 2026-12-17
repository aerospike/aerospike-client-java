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

import org.junit.Test;

/**
 * HexString formats the requested byte range as lower case hex on both artifacts.
 */
public class HexStringTest {
	@Test
	public void formatRange() {
		byte[] buf = new byte[] {0x00, 0x1f, (byte)0xab, 0x7f, (byte)0xff};

		assertEquals("001fab7fff", HexString.format(buf, 0, buf.length));
		assertEquals("ab7f", HexString.format(buf, 2, 2));
		assertEquals("", HexString.format(buf, 3, 0));
	}
}
