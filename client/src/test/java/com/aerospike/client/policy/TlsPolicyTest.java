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
package com.aerospike.client.policy;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;

import javax.net.ssl.SSLContext;

import org.junit.Test;

/**
 * Default TLS protocols: TLSv1.2 and TLSv1.3 when the JVM supports TLSv1.3, otherwise TLSv1.2.
 */
public class TlsPolicyTest {
	private static final String[] TLS12 = new String[] {"TLSv1.2"};
	private static final String[] TLS12_TLS13 = new String[] {"TLSv1.2", "TLSv1.3"};

	@Test
	public void defaultIsTls12AndTls13() {
		assertArrayEquals(TLS12_TLS13, new TlsPolicy().protocols);
	}

	@Test
	public void defaultIncludesTls13WhenSupported() {
		assertArrayEquals(TLS12_TLS13,
			TlsPolicy.defaultProtocols(new String[] {"TLSv1.3", "TLSv1.2", "TLSv1.1", "TLSv1", "SSLv3", "SSLv2Hello"}));
		assertArrayEquals(TLS12_TLS13, TlsPolicy.defaultProtocols(new String[] {"TLSv1.3"}));
	}

	@Test
	public void defaultIsTls12WhenTls13NotSupported() {
		assertArrayEquals(TLS12,
			TlsPolicy.defaultProtocols(new String[] {"TLSv1.2", "TLSv1.1", "TLSv1", "SSLv3", "SSLv2Hello"}));
		assertArrayEquals(TLS12, TlsPolicy.defaultProtocols(new String[0]));
		assertArrayEquals(TLS12, TlsPolicy.defaultProtocols(null));
	}

	@Test
	public void newPolicyUsesJvmDefault() throws Exception {
		String[] supported = SSLContext.getDefault().getSupportedSSLParameters().getProtocols();
		assertTrue("Test JVM does not support TLSv1.3", Arrays.asList(supported).contains("TLSv1.3"));
		assertArrayEquals(TLS12_TLS13, new TlsPolicy().protocols);
		assertArrayEquals(TlsPolicy.defaultProtocols(supported), new TlsPolicy().protocols);
	}

	@Test
	public void eachPolicyOwnsItsDefault() {
		TlsPolicy a = new TlsPolicy();
		TlsPolicy b = new TlsPolicy();
		assertNotSame(a.protocols, b.protocols);

		a.protocols[0] = "TLSv1.3";
		assertArrayEquals(TLS12_TLS13, b.protocols);
		assertArrayEquals(TLS12_TLS13, new TlsPolicy().protocols);
	}

	@Test
	public void copyKeepsProtocols() {
		TlsPolicy src = new TlsPolicy();
		src.protocols = new String[] {"TLSv1.3"};
		assertArrayEquals(new String[] {"TLSv1.3"}, new TlsPolicy(src).protocols);
	}
}
