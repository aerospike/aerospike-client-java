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

/**
 * Command buffer source. For internal use only.
 */
public final class CommandBuffer {
	/**
	 * Return the thread local buffer, resized when it holds fewer than size bytes.
	 */
	public static byte[] get(int size) {
		byte[] buffer = ThreadLocalData.getBuffer();

		if (size > buffer.length) {
			buffer = ThreadLocalData.resizeBuffer(size);
		}
		return buffer;
	}

	/**
	 * Return buffer when it holds size bytes, otherwise the resized thread local buffer.
	 */
	public static byte[] resize(byte[] buffer, int size) {
		if (size > buffer.length) {
			return ThreadLocalData.resizeBuffer(size);
		}
		return buffer;
	}
}
