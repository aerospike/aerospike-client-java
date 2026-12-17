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
package com.aerospike.client.discovery;

import java.util.ArrayList;
import java.util.Hashtable;
import java.util.List;

import javax.naming.Context;
import javax.naming.NamingEnumeration;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.DirContext;
import javax.naming.directory.InitialDirContext;

/**
 * DNS queries through the JDK DNS provider ({@code com.sun.jndi.dns.DnsContextFactory}, module
 * {@code jdk.naming.dns}), which exposes only the answer section.
 */
final class DnsResolver {
	static final int A = 1;
	static final int AAAA = 28;
	static final int SRV = 33;

	private static final String FACTORY = "com.sun.jndi.dns.DnsContextFactory";
	private static final String TIMEOUT_PROPERTY = "com.sun.jndi.dns.timeout.initial";
	private static final String RETRIES_PROPERTY = "com.sun.jndi.dns.timeout.retries";

	private final String providerUrl;
	private final int serverCount;

	/**
	 * @param providerUrl	space separated {@code dns://host[:port][/domain]} URLs
	 */
	DnsResolver(String providerUrl) throws NamingException {
		context(providerUrl, 1).close();
		this.providerUrl = providerUrl;
		this.serverCount = providerUrl.split(" ").length;
	}

	int serverCount() {
		return serverCount;
	}

	/**
	 * Query an absolute name and return the values of the answer records of the given type.
	 *
	 * @param timeout	milliseconds for the initial attempt to each server
	 * @param deadline	{@link System#nanoTime()} past which no attempt runs
	 */
	List<String> query(String name, int type, long timeout, long deadline) throws NamingException {
		String typeName = typeName(type);
		DirContext dir = context(providerUrl, timeout);

		try {
			Attribute attr = dir.getAttributes(name, new String[] {typeName}).get(typeName);
			List<String> values = new ArrayList<>();

			if (attr != null) {
				NamingEnumeration<?> e = attr.getAll();

				while (e.hasMore()) {
					values.add(e.next().toString());
				}
			}
			return values;
		}
		finally {
			dir.close();
		}
	}

	private static String typeName(int type) {
		switch (type) {
		case A:
			return "A";
		case AAAA:
			return "AAAA";
		case SRV:
			return "SRV";
		default:
			throw new IllegalArgumentException("Unsupported DNS record type: " + type);
		}
	}

	private static DirContext context(String url, long timeout) throws NamingException {
		Hashtable<String,String> env = new Hashtable<>();
		env.put(Context.INITIAL_CONTEXT_FACTORY, FACTORY);
		env.put(Context.PROVIDER_URL, url);
		env.put(TIMEOUT_PROPERTY, Long.toString(timeout));
		env.put(RETRIES_PROPERTY, "1");
		return new InitialDirContext(env);
	}
}
