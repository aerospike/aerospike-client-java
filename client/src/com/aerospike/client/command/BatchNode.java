/*
 * Copyright 2012-2021 Aerospike, Inc.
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

import com.aerospike.client.cluster.Node;

public final class BatchNode {

	public final Node node;
	public int[] offsets;
	public int offsetsSize;

	/**
	 * Namespace of all keys in this node batch. Empty string if keys span multiple namespaces.
	 * Null if unknown. Used for metrics.
	 */
	public String namespace;

	public BatchNode(Node node, int capacity, int offset) {
		this.node = node;
		this.offsets = new int[capacity];
		this.offsets[0] = offset;
		this.offsetsSize = 1;
	}

	public BatchNode(Node node, int capacity, int offset, String namespace) {
		this(node, capacity, offset);
		this.namespace = namespace;
	}

	public void addKey(int offset) {
		if (offsetsSize >= offsets.length) {
			int[] copy = new int[offsetsSize * 2];
			System.arraycopy(offsets, 0, copy, 0, offsetsSize);
			offsets = copy;
		}
		offsets[offsetsSize++] = offset;
	}

	public void addKey(int offset, String namespace) {
		addKey(offset);

		if (this.namespace != null && ! this.namespace.equals(namespace)) {
			// Keys span multiple namespaces.
			this.namespace = "";
		}
	}
}
