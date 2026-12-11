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
package com.aerospike.client.cluster;

import static org.junit.Assert.assertEquals;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.security.cert.Certificate;

import javax.net.ssl.SSLSession;

import org.junit.Test;

/**
 * A new connection is confirmed only when its session negotiated TLS 1.3 and the client presented
 * a certificate. Node skips the confirmation when a login follows on the connection.
 */
public class ConnectionConfirmationTest {

	@Test
	public void confirmationNeedsTls13AndClientCertificate() {
		String[] protocols = {"TLSv1.3", "TLSv1.2"};
		Certificate[][] localCertificates = {new Certificate[1], null};

		for (String protocol : protocols) {
			for (Certificate[] certificates : localCertificates) {
				SSLSession session = session(protocol, certificates);
				boolean tls13 = "TLSv1.3".equals(protocol);
				String label = "protocol=" + protocol + " presents=" + (certificates != null);

				assertEquals(label, tls13, Connection.isTls13(session));
				assertEquals(label, tls13 && certificates != null, Connection.needsConfirmation(session));
			}
		}
	}

	private static SSLSession session(final String protocol, final Certificate[] localCertificates) {
		InvocationHandler handler = (proxy, method, args) -> {
			if (method.getName().equals("getProtocol")) {
				return protocol;
			}

			if (method.getName().equals("getLocalCertificates")) {
				return localCertificates;
			}
			throw new UnsupportedOperationException(method.getName());
		};
		return (SSLSession)Proxy.newProxyInstance(SSLSession.class.getClassLoader(), new Class<?>[] {SSLSession.class}, handler);
	}
}
