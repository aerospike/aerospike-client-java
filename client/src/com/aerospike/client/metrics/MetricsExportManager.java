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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Log;
import com.aerospike.client.ResultCode;
import com.aerospike.client.cluster.Cluster;
import com.aerospike.client.util.Util;

/**
 * Periodic metrics export. A dedicated metrics thread builds one snapshot every export interval and
 * calls each exporter in registration order. The tend thread and command paths never call
 * exporters. For internal use only.
 * <p>
 * Failure isolation: an exporter that throws does not affect other exporters. After
 * {@link #FAILURE_THRESHOLD} consecutive failures an exporter is suspended and is retried every
 * {@link #SUSPENDED_RETRY_CYCLES}th export interval until one export succeeds.
 */
public final class MetricsExportManager implements Runnable {
	/**
	 * Consecutive failures before an exporter is suspended.
	 */
	public static final int FAILURE_THRESHOLD = 3;

	/**
	 * While suspended, an exporter is retried every N export intervals.
	 */
	public static final int SUSPENDED_RETRY_CYCLES = 10;

	private static final long STOP_WAIT_MILLIS = 30000;

	private final Cluster cluster;
	private final DepartedNodes departed;
	private final List<ExporterState> exporters;
	private final MetricsWriter writer;
	private final ReentrantLock lock = new ReentrantLock();
	private final Condition wake = lock.newCondition();
	private volatile long intervalNanos;
	private Thread thread;
	private boolean running;
	private boolean finalExport;
	private long cycle;

	/**
	 * Create export manager.
	 *
	 * @param cluster			cluster
	 * @param departed			departed node store
	 * @param exporters			exporters called in order
	 * @param writer			client owned file writer (closed on stop) or null
	 * @param intervalMillis	export interval
	 */
	public MetricsExportManager(
		Cluster cluster,
		DepartedNodes departed,
		List<MetricsExporter> exporters,
		MetricsWriter writer,
		long intervalMillis
	) {
		this.cluster = cluster;
		this.departed = departed;
		this.exporters = new ArrayList<>(exporters.size());

		for (MetricsExporter e : exporters) {
			this.exporters.add(new ExporterState(e));
		}
		this.writer = writer;
		this.intervalNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(intervalMillis, 1));
	}

	/**
	 * Return true if there are exporters to call.
	 */
	public boolean hasExporters() {
		return ! exporters.isEmpty();
	}

	/**
	 * Return client owned file writer or null.
	 */
	public MetricsWriter getWriter() {
		return writer;
	}

	/**
	 * Return true if the exporters called besides the client owned file writer are identical to
	 * the given list, in order.
	 */
	public boolean sameExporters(List<MetricsExporter> list) {
		int i = 0;

		for (ExporterState state : exporters) {
			if (state.exporter == writer) {
				continue;
			}

			if (i >= list.size() || list.get(i) != state.exporter) {
				return false;
			}
			i++;
		}
		return i == list.size();
	}

	/**
	 * Start metrics thread.
	 */
	public void start() {
		lock.lock();
		try {
			if (running || exporters.isEmpty()) {
				return;
			}
			running = true;
			thread = new Thread(this);
			thread.setName("aerospike-metrics");
			thread.setDaemon(true);
			thread.start();
		}
		finally {
			lock.unlock();
		}
	}

	/**
	 * Change export interval in place. The next export is scheduled from now.
	 */
	public void setInterval(long intervalMillis) {
		long nanos = TimeUnit.MILLISECONDS.toNanos(Math.max(intervalMillis, 1));

		if (nanos == intervalNanos) {
			return;
		}

		lock.lock();
		try {
			intervalNanos = nanos;
			wake.signalAll();
		}
		finally {
			lock.unlock();
		}
	}

	/**
	 * Return true if the caller is running on the metrics thread (inside an export call).
	 */
	public boolean isMetricsThread() {
		return Thread.currentThread() == thread;
	}

	/**
	 * Stop metrics thread. If finalExport is true, one final snapshot is exported to every exporter
	 * on the metrics thread before it exits. The client owned file writer is then closed.
	 */
	public void stop(boolean finalExport) {
		if (isMetricsThread()) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR,
				"Metrics can not be enabled, disabled or closed from a metrics exporter");
		}

		Thread t;

		lock.lock();
		try {
			t = thread;

			if (! running) {
				closeWriter();
				return;
			}
			running = false;
			this.finalExport = finalExport;
			wake.signalAll();
		}
		finally {
			lock.unlock();
		}

		try {
			t.join(STOP_WAIT_MILLIS);
		}
		catch (InterruptedException ie) {
			Thread.currentThread().interrupt();
		}

		if (t.isAlive()) {
			Log.warn("Metrics thread did not stop within " + STOP_WAIT_MILLIS + "ms");
		}
	}

	@Override
	public void run() {
		long next = System.nanoTime() + intervalNanos;

		while (true) {
			lock.lock();
			try {
				long interval = intervalNanos;

				while (running) {
					long remaining = next - System.nanoTime();

					if (remaining <= 0) {
						break;
					}

					try {
						wake.awaitNanos(remaining);
					}
					catch (InterruptedException ie) {
						// Ignore and check running flag.
					}

					if (intervalNanos != interval) {
						// Interval changed. Reschedule from now.
						interval = intervalNanos;
						next = System.nanoTime() + interval;
					}
				}

				if (! running) {
					break;
				}
			}
			finally {
				lock.unlock();
			}

			try {
				exportCycle();
			}
			catch (Throwable t) {
				Log.warn("Metrics export failed: " + Util.getErrorMessage(t));
			}

			// Fixed delay scheduling.
			next = System.nanoTime() + intervalNanos;
		}

		if (finalExport) {
			try {
				exportFinal();
			}
			catch (Throwable t) {
				Log.warn("Metrics final export failed: " + Util.getErrorMessage(t));
			}
		}
		closeWriter();
	}

	/**
	 * Build one snapshot and export it to each exporter. Package visible for tests.
	 */
	void exportCycle() {
		cycle++;

		long maxSeq = departed.lastSeq();
		boolean truncated = departed.isTruncated();
		MetricsSnapshot base = MetricsSnapshotBuilder.build(cluster, departed.list(), truncated);
		long minDelivered = Long.MAX_VALUE;

		for (ExporterState es : exporters) {
			if (es.suspended && ((cycle - es.suspendedCycle) % SUSPENDED_RETRY_CYCLES) != 0) {
				minDelivered = Math.min(minDelivered, es.deliveredSeq);
				continue;
			}

			MetricsSnapshot snapshot = (es.deliveredSeq == 0)? base :
				base.withNodesDeparted(departed.list(es.deliveredSeq, maxSeq), truncated);

			if (export(es, snapshot)) {
				es.deliveredSeq = maxSeq;
			}
			minDelivered = Math.min(minDelivered, es.deliveredSeq);
		}

		if (minDelivered != Long.MAX_VALUE && minDelivered > 0) {
			departed.drain(minDelivered);
		}
	}

	private boolean export(ExporterState es, MetricsSnapshot snapshot) {
		try {
			es.exporter.export(snapshot);

			if (es.suspended) {
				Log.info("Metrics exporter " + es.exporter.getClass().getName() + " resumed");
			}
			es.failures = 0;
			es.suspended = false;
			return true;
		}
		catch (Throwable t) {
			es.failures++;

			if (es.suspended) {
				// Failed retry. Remain suspended from the original suspension cycle.
				return false;
			}

			Log.warn("Metrics exporter " + es.exporter.getClass().getName() + " failed: " +
				Util.getErrorMessage(t));

			if (es.failures >= FAILURE_THRESHOLD) {
				es.suspended = true;
				es.suspendedCycle = cycle;
				Log.warn("Metrics exporter " + es.exporter.getClass().getName() + " suspended after " +
					es.failures + " consecutive failures. Retry every " + SUSPENDED_RETRY_CYCLES +
					" export intervals.");
			}
			return false;
		}
	}

	private void exportFinal() {
		long maxSeq = departed.lastSeq();
		boolean truncated = departed.isTruncated();
		MetricsSnapshot base = MetricsSnapshotBuilder.build(cluster, departed.list(), truncated);
		long minDelivered = Long.MAX_VALUE;

		for (ExporterState es : exporters) {
			MetricsSnapshot snapshot = (es.deliveredSeq == 0)? base :
				base.withNodesDeparted(departed.list(es.deliveredSeq, maxSeq), truncated);

			try {
				es.exporter.export(snapshot);
				es.deliveredSeq = maxSeq;
			}
			catch (Throwable t) {
				Log.warn("Metrics exporter " + es.exporter.getClass().getName() + " final export failed: " +
					Util.getErrorMessage(t));
			}
			minDelivered = Math.min(minDelivered, es.deliveredSeq);
		}

		if (minDelivered != Long.MAX_VALUE && minDelivered > 0) {
			departed.drain(minDelivered);
		}
	}

	private void closeWriter() {
		if (writer != null) {
			writer.close();
		}
	}

	/**
	 * Return true if the exporter at index is suspended. For tests.
	 */
	boolean isSuspended(int index) {
		return exporters.get(index).suspended;
	}

	private static final class ExporterState {
		final MetricsExporter exporter;
		int failures;
		boolean suspended;
		long suspendedCycle;
		long deliveredSeq;

		ExporterState(MetricsExporter exporter) {
			this.exporter = exporter;
		}
	}
}
