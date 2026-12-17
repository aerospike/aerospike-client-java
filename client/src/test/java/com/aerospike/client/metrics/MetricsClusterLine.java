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
package com.aerospike.client.metrics;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.Host;
import com.aerospike.client.policy.ClientPolicy;

/**
 * Writes one metrics file through MetricsWriter for a client with no reachable seed and returns
 * its header and the scalar fields of a cluster line (the fields before the eventloop list).
 */
final class MetricsClusterLine {
	static final String HEADER_CLUSTER = " cluster[name,clientType,clientVersion,appId,label[],cpu,mem," +
		"recoverQueueSize,invalidNodeCount,commandCount,retryCount,delayQueueTimeoutCount,eventloop[],node[]]";

	final String header;
	final String[] clusterFields;

	MetricsClusterLine(File dir) throws IOException {
		ClientPolicy policy = new ClientPolicy();
		policy.failIfNotConnected = false;
		policy.timeout = 100;

		AerospikeClient client = new AerospikeClient(policy, new Host("127.0.0.1", 1));

		try {
			MetricsPolicy mp = new MetricsPolicy();
			mp.reportDir = dir.getAbsolutePath();
			client.enableMetrics(mp);
			client.disableMetrics();
		}
		finally {
			client.close();
		}

		File[] files = dir.listFiles();

		if (files == null || files.length != 1) {
			throw new IllegalStateException("Expected one metrics file in " + dir);
		}

		List<String> lines = Files.readAllLines(files[0].toPath(), StandardCharsets.UTF_8);
		String head = null;
		String cluster = null;

		for (String line : lines) {
			if (line.contains(" header(")) {
				head = line;
			}
			else if (cluster == null && line.contains(" cluster[")) {
				cluster = line;
			}
		}

		if (head == null || cluster == null) {
			throw new IllegalStateException("Missing header or cluster line: " + lines);
		}

		String body = cluster.substring(cluster.indexOf(" cluster[") + 9);
		header = head;
		clusterFields = body.substring(0, body.indexOf(",[")).split(",", -1);
	}
}
