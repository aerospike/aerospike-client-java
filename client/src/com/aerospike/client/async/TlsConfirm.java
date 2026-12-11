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
package com.aerospike.client.async;

import java.nio.charset.StandardCharsets;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.command.Buffer;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;

/**
 * One info request ("node") that confirms a new TLS 1.3 connection before a command uses it.
 */
final class TlsConfirm {
	private static final int INFO_TYPE = 1;
	private static final byte[] REQUEST = request();

	private final byte[] header = new byte[8];
	private int headerOffset;
	private long remaining;

	private static byte[] request() {
		byte[] name = "node\n".getBytes(StandardCharsets.UTF_8);
		byte[] buf = new byte[8 + name.length];
		Buffer.longToBytes(name.length | (2L << 56) | ((long)INFO_TYPE << 48), buf, 0);
		System.arraycopy(name, 0, buf, 8, name.length);
		return buf;
	}

	static ByteBuf newRequest() {
		ByteBuf byteBuffer = PooledByteBufAllocator.DEFAULT.directBuffer(REQUEST.length);
		byteBuffer.writeBytes(REQUEST);
		return byteBuffer;
	}

	/**
	 * Consume response bytes. Return true when the whole response has been read.
	 */
	boolean read(ByteBuf byteBuffer) {
		if (headerOffset < 8) {
			int count = Math.min(8 - headerOffset, byteBuffer.readableBytes());
			byteBuffer.readBytes(header, headerOffset, count);
			headerOffset += count;

			if (headerOffset < 8) {
				return false;
			}

			if (header[1] != INFO_TYPE) {
				throw new AerospikeException.Parse("Invalid info response type: " + header[1]);
			}
			remaining = Buffer.bytesToLong(header, 0) & 0xFFFFFFFFFFFFL;
		}

		int count = (int)Math.min(remaining, byteBuffer.readableBytes());
		byteBuffer.skipBytes(count);
		remaining -= count;
		return remaining == 0;
	}
}
