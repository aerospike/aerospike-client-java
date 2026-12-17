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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.Host;
import com.aerospike.client.ResultCode;
import com.aerospike.client.cluster.Cluster;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.command.Batch.BatchCommand;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.ClientPolicy;

/**
 * Batch split retry commands that need no server: each one records the thread it ran in, waits,
 * then fails with a node error when it asks for its node.
 */
final class SplitRetryCommands implements AutoCloseable {
	static final long DELAY = 300;

	final AerospikeClient client;
	final Cluster cluster;
	final BatchPolicy policy = new BatchPolicy();
	final BatchStatus status = new BatchStatus(false);
	final List<Thread> threads = new CopyOnWriteArrayList<Thread>();
	final List<BatchCommand> commands = new ArrayList<BatchCommand>();

	SplitRetryCommands(int count, boolean respondAllKeys) {
		ClientPolicy cp = new ClientPolicy();
		cp.failIfNotConnected = false;
		cp.timeout = 100;
		client = new AerospikeClient(cp, new Host("127.0.0.1", 1));
		cluster = client.getCluster();
		policy.respondAllKeys = respondAllKeys;

		for (int i = 0; i < count; i++) {
			commands.add(new FailingCommand(this));
		}
	}

	@Override
	public void close() {
		client.close();
	}

	private static final class FailingCommand extends BatchCommand {
		private final SplitRetryCommands parent;

		FailingCommand(SplitRetryCommands parent) {
			super(parent.cluster, new BatchNode(null, 1, 0), parent.policy, parent.status, false);
			this.parent = parent;
		}

		@Override
		protected Node getNode() {
			parent.threads.add(Thread.currentThread());

			try {
				Thread.sleep(DELAY);
			}
			catch (InterruptedException ie) {
				Thread.currentThread().interrupt();
			}
			throw new AerospikeException(ResultCode.SERVER_NOT_AVAILABLE, "node unavailable");
		}

		@Override
		protected void writeBuffer() {
		}

		@Override
		protected boolean parseRow() {
			return true;
		}

		@Override
		BatchCommand createCommand(BatchNode batchNode) {
			throw new UnsupportedOperationException();
		}

		@Override
		List<BatchNode> generateBatchNodes() {
			throw new UnsupportedOperationException();
		}
	}
}
