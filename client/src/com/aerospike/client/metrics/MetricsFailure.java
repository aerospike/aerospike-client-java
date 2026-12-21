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

import com.aerospike.client.ResultCode;

/**
 * Classification of a failed command attempt for namespace operational metrics.
 * For internal use only.
 */
public enum MetricsFailure {
	ERROR,
	CLIENT_TIMEOUT,
	SERVER_TIMEOUT,
	KEY_BUSY,
	RECORD_TOO_BIG,
	DEVICE_OVERLOAD;

	/**
	 * Classify a failed attempt. Return null if the result code is not recorded as a failure.
	 */
	public static MetricsFailure classify(int resultCode, boolean clientTimeout) {
		switch (resultCode) {
		case ResultCode.OK:
		case ResultCode.KEY_NOT_FOUND_ERROR:
		case ResultCode.INVALID_NODE_ERROR:
		case ResultCode.MAX_ERROR_RATE:
		case ResultCode.NO_MORE_CONNECTIONS:
			return null;

		case ResultCode.TIMEOUT:
			return clientTimeout ? CLIENT_TIMEOUT : SERVER_TIMEOUT;

		case ResultCode.KEY_BUSY:
			return KEY_BUSY;

		case ResultCode.RECORD_TOO_BIG:
			return RECORD_TOO_BIG;

		case ResultCode.DEVICE_OVERLOAD:
			return DEVICE_OVERLOAD;

		default:
			return ERROR;
		}
	}
}
