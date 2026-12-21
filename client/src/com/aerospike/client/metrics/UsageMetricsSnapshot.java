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
 * Client-wide feature usage counters. Recorded when {@link MetricsPolicy#usageEnabled} is true.
 * One increment per matching public API call, including calls that fail.
 */
public final class UsageMetricsSnapshot {
	/**
	 * feature.api.blocking: public API that blocks until the call completes.
	 */
	public final long apiBlocking;

	/**
	 * feature.api.deferred: public API that returns before completion (async listener).
	 */
	public final long apiDeferred;

	/**
	 * feature.api.background: public API that registers server-side background work.
	 */
	public final long apiBackground;

	/**
	 * feature.shape.point: single key read, write, operate or delete.
	 */
	public final long shapePoint;

	/**
	 * feature.shape.batch: multi-key batch API.
	 */
	public final long shapeBatch;

	/**
	 * feature.shape.query: partition scan or secondary index query.
	 */
	public final long shapeQuery;

	/**
	 * feature.filter.exp: record filter expression.
	 */
	public final long filterExp;

	public UsageMetricsSnapshot(
		long apiBlocking,
		long apiDeferred,
		long apiBackground,
		long shapePoint,
		long shapeBatch,
		long shapeQuery,
		long filterExp
	) {
		this.apiBlocking = apiBlocking;
		this.apiDeferred = apiDeferred;
		this.apiBackground = apiBackground;
		this.shapePoint = shapePoint;
		this.shapeBatch = shapeBatch;
		this.shapeQuery = shapeQuery;
		this.filterExp = filterExp;
	}
}
