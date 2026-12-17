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
package com.aerospike.client;

import static org.junit.Assert.assertEquals;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.junit.Test;

/**
 * Classes copied to src/main/java8 and src/main/java21 only because the JDK 21 artifact carries
 * {@code @Deprecated(since, forRemoval)}, which Java 8 does not have. The two copies must not
 * differ in anything else.
 */
public class JdkSourcePairTest {
	private static final String[] ANNOTATION_ONLY = new String[] {
		"com/aerospike/client/Operation.java",
		"com/aerospike/client/Info.java",
		"com/aerospike/client/exp/Exp.java"
	};

	@Test
	public void copiesDifferOnlyInDeprecatedElements() throws IOException {
		for (String path : ANNOTATION_ONLY) {
			String java8 = normalize(read("src/main/java8/" + path));
			String java21 = normalize(read("src/main/java21/" + path));
			assertEquals(path, java8, java21);
		}
	}

	private static String read(String path) throws IOException {
		return new String(Files.readAllBytes(new File(path).toPath()), StandardCharsets.UTF_8);
	}

	private static String normalize(String source) {
		return source.replaceAll("@Deprecated\\([^)]*\\)", "@Deprecated");
	}
}
