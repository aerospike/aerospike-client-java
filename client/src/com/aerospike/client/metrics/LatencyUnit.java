/*
 * Copyright (c) 2012-2026 Aerospike, Inc.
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
package com.aerospike.client.metrics;

/**
 * Unit used to bucket latency histogram samples.
 */
public enum LatencyUnit {
	/**
	 * Elapsed nanoseconds / 1,000,000. Default.
	 */
	MILLISECONDS(1000000L, "milliseconds"),

	/**
	 * Elapsed nanoseconds / 1,000. Use when sub-millisecond resolution matters.
	 */
	MICROSECONDS(1000L, "microseconds");

	private final long nanosPerUnit;
	private final String text;

	LatencyUnit(long nanosPerUnit, String text) {
		this.nanosPerUnit = nanosPerUnit;
		this.text = text;
	}

	/**
	 * Convert elapsed nanoseconds to this unit using integer division.
	 */
	public long fromNanos(long nanos) {
		return nanos / nanosPerUnit;
	}

	/**
	 * Return lower case unit name used in configuration and exports.
	 */
	@Override
	public String toString() {
		return text;
	}

	/**
	 * Parse unit name (case insensitive).
	 */
	public static LatencyUnit fromString(String s) {
		for (LatencyUnit u : values()) {
			if (u.text.equalsIgnoreCase(s) || u.name().equalsIgnoreCase(s)) {
				return u;
			}
		}
		throw new IllegalArgumentException("Invalid latency unit: " + s);
	}
}
