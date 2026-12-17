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

/**
 * IEEE 754 binary16 (half-precision) conversion.
 */
final class Float16 {
	/**
	 * Convert float to float16 bits, rounding to nearest, ties to even.
	 */
	static short fromFloat(float f) {
		return Float.floatToFloat16(f);
	}

	/**
	 * Convert float16 bits to float. The conversion is exact.
	 */
	static float toFloat(short h) {
		return Float.float16ToFloat(h);
	}
}
