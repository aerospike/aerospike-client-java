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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The JDK 8 artifact writes threadsInUse after mem in the cluster line; the header does not list it.
 */
public class MetricsWriterClusterLineTest {
	@Rule
	public TemporaryFolder folder = new TemporaryFolder();

	@Test
	public void clusterLineFormat() throws Exception {
		MetricsClusterLine line = new MetricsClusterLine(folder.newFolder());

		assertTrue(line.header, line.header.contains(MetricsClusterLine.HEADER_CLUSTER));
		assertEquals(13, line.clusterFields.length);
		assertEquals("java", line.clusterFields[1]);
		// threadsInUse follows mem; no sync command runs, so it is 0.
		assertEquals("0", line.clusterFields[7]);
	}
}
