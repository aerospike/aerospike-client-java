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

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Log;
import com.aerospike.client.ResultCode;
import com.aerospike.client.configuration.serializers.Configuration;
import com.aerospike.client.configuration.serializers.dynamicconfig.DynamicMetricsConfig;
import com.aerospike.client.configuration.serializers.dynamicconfig.DynamicMetricsOperationalConfig;
import com.aerospike.client.configuration.serializers.dynamicconfig.DynamicMetricsSamplerConfig;
import com.aerospike.client.configuration.serializers.dynamicconfig.DynamicMetricsUsageConfig;
import com.aerospike.client.policy.ClientPolicy;

/**
 * Client periodic metrics configuration.
 * <p>
 * {@link com.aerospike.client.AerospikeClient#enableMetrics(MetricsPolicy)} turns on the metrics
 * master switch. Operational metrics (command latency histograms, namespace errors and bytes,
 * command count and retries, connection failures) are controlled by {@link #operationalEnabled}
 * and default to on for this API. Usage metrics are controlled by {@link #usageEnabled} and
 * default to off.
 * <p>
 * Metrics are periodically delivered every {@link #exportInterval} to the target selected by
 * {@link #exporter}. Metrics can also be read on demand with
 * {@link com.aerospike.client.IAerospikeClient#getMetricsSnapshot()}.
 */
public final class MetricsPolicy {
	/**
	 * Minimum non-zero {@link #reportSizeLimit}.
	 */
	public static final long MIN_REPORT_SIZE_LIMIT = 1000000;

	/**
	 * Legacy listener that handles metrics notification events.
	 * <p>
	 * If set, the listener is notified every {@link #interval} cluster tend iterations as in
	 * previous client releases and no periodic export is performed unless {@link #exporter} is
	 * explicitly set.
	 *
	 * @deprecated Use {@link #addExporter(MetricsExporter)} with {@link MetricsExporterType#CUSTOM}.
	 * MetricsListener will be removed in the next major release.
	 */
	@Deprecated
	public MetricsListener listener;

	/**
	 * Directory path to write metrics log files when {@link #exporter} is
	 * {@link MetricsExporterType#FILE} or null. An empty reportDir installs no file writer.
	 * <p>
	 * The current directory default applies when metrics are enabled with
	 * {@link com.aerospike.client.IAerospikeClient#enableMetrics(MetricsPolicy)} or the legacy
	 * config file key {@code enable}. When the config file enables metrics with {@code enabled} and
	 * does not set {@code report_dir}, no file is written.
	 * <p>
	 * Default: <current directory>
	 */
	public String reportDir = DEFAULT_REPORT_DIR;

	private static final String DEFAULT_REPORT_DIR = ".";

	/**
	 * Metrics file size soft limit in bytes for the metrics file writer.
	 * <p>
	 * When reportSizeLimit is reached or exceeded, the current metrics file is closed and a new
	 * metrics file is created with a new timestamp. If reportSizeLimit is zero, the metrics file
	 * size is unbounded and the file will only be closed when
	 * {@link com.aerospike.client.AerospikeClient#disableMetrics()} or
	 * {@link com.aerospike.client.AerospikeClient#close()} is called.
	 * <p>
	 * Default: 0
	 */
	public long reportSizeLimit = 0;

	/**
	 * Number of cluster tend iterations between metrics notification events. One tend iteration
	 * is defined as {@link ClientPolicy#tendInterval} (default 1 second) plus the time to tend all
	 * nodes.
	 * <p>
	 * This interval drives the legacy {@link #listener}. It also determines the periodic export
	 * interval (interval * tendInterval) when {@link #exportInterval} is null.
	 * <p>
	 * Default: 30
	 */
	public int interval = 30;

	/**
	 * Periodic export interval. If null, the export interval is
	 * {@link #interval} * {@link ClientPolicy#tendInterval}.
	 * <p>
	 * Default: null
	 */
	public Duration exportInterval;

	/**
	 * Periodic export target.
	 * <ul>
	 * <li>{@link MetricsExporterType#NONE}: collect metrics without periodic export.</li>
	 * <li>{@link MetricsExporterType#FILE}: write metrics file to {@link #reportDir}.</li>
	 * <li>{@link MetricsExporterType#CUSTOM}: call exporters registered with {@link #addExporter(MetricsExporter)}.</li>
	 * </ul>
	 * If null and a legacy {@link #listener} is set, metrics are not periodically exported. If null
	 * otherwise, the built-in file writer runs when {@link #reportDir} is not empty, and exporters
	 * registered with {@link #addExporter(MetricsExporter)} are also called.
	 * <p>
	 * Default: null
	 */
	public MetricsExporterType exporter;

	/**
	 * Enable operational metrics: command latency histograms, namespace errors, timeouts and bytes,
	 * command count and retries, connection failures and connection latency.
	 * <p>
	 * Default: true
	 */
	public boolean operationalEnabled = true;

	/**
	 * Enable usage metrics (feature.* counters).
	 * <p>
	 * Default: false
	 */
	public boolean usageEnabled;

	/**
	 * Latency histogram unit.
	 * <p>
	 * Default: {@link LatencyUnit#MILLISECONDS}
	 */
	public LatencyUnit latencyUnit = LatencyUnit.MILLISECONDS;

	/**
	 * Operational metrics sampler. The sampler is drawn once per user API call.
	 * <p>
	 * Default: range=1, threshold=1 (every call)
	 */
	public MetricsSampler sampler = new MetricsSampler();

	/**
	 * Number of elapsed time range buckets in latency histograms.
	 * <p>
	 * Default: 7
	 */
	public int latencyColumns = 7;

	/**
	 * Power of 2 multiple between each range bucket in latency histograms starting at column 3. The bucket units
	 * are {@link #latencyUnit}. The first 2 buckets are "&lt;=1" and "&gt;1". Examples:
	 * <pre>{@code
	 * // latencyColumns=7 latencyShift=1
	 * <=1ms >1ms >2ms >4ms >8ms >16ms >32ms
	 *
	 * // latencyColumns=5 latencyShift=3
	 * <=1ms >1ms >8ms >64ms >512ms
	 * }</pre>
	 * Default: 1
	 */
	public int latencyShift = 1;

	/**
	 * Labels that can be sent to the metrics output
	 */
	public Map<String,String> labels;

	private final List<MetricsExporter> exporters;
	private boolean metricsRestartRequired = false;

	/**
	 * Copy metrics policy from another metrics policy AND override certain policy attributes if they exist in the
	 * configProvider.
	 */
	public MetricsPolicy(MetricsPolicy other, Configuration config, boolean metricsEnabled) {
		this(other);

		if (config == null) {
			return;
		}

		DynamicMetricsConfig dynMC = config.dynamicConfiguration.dynamicMetricsConfig;

		if (dynMC == null) {
			return;
		}

		if (dynMC.enable != null && dynMC.enabled != null) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR,
				"YAML metrics block can not contain both 'enable' and 'enabled'");
		}

		boolean logUpdate = Log.infoEnabled();
		DynamicMetricsOperationalConfig op = dynMC.operational();
		DynamicMetricsUsageConfig usage = dynMC.usage();
		Boolean opEnabled = (op != null && op.enabled != null)? op.enabled.value : null;
		Boolean usageEnabled = (usage != null && usage.enabled != null)? usage.enabled.value : null;

		// Map master switch to tier flags. Metrics v3 'enabled' does not turn on extended tiers.
		// Legacy 'enable' maps to master plus operational.
		boolean op2;
		boolean usage2;

		if (dynMC.enabled != null) {
			op2 = dynMC.enabled.value && opEnabled != null && opEnabled;
			usage2 = dynMC.enabled.value && usageEnabled != null && usageEnabled;
		}
		else if (dynMC.enable != null) {
			op2 = dynMC.enable.value && (opEnabled == null || opEnabled);
			usage2 = dynMC.enable.value && usageEnabled != null && usageEnabled;
		}
		else {
			op2 = (opEnabled != null)? opEnabled : this.operationalEnabled;
			usage2 = (usageEnabled != null)? usageEnabled : this.usageEnabled;
		}

		if (op2 != this.operationalEnabled) {
			this.operationalEnabled = op2;
			if (logUpdate) {
				Log.info("Set MetricsPolicy.operationalEnabled = " + op2);
			}
		}

		if (usage2 != this.usageEnabled) {
			this.usageEnabled = usage2;
			if (logUpdate) {
				Log.info("Set MetricsPolicy.usageEnabled = " + usage2);
			}
		}

		if (dynMC.labels != null && !dynMC.labels.equals(this.labels)) {
			this.labels = dynMC.labels;
			if (logUpdate) {
				Log.info("Set MetricsPolicy.labels = " + this.labels);
			}
		}

		if (dynMC.exportInterval != null && dynMC.exportInterval.value != null) {
			Duration d = parseDuration(dynMC.exportInterval.value);

			if (! d.equals(this.exportInterval)) {
				this.exportInterval = d;
				if (logUpdate) {
					Log.info("Set MetricsPolicy.exportInterval = " + d);
				}
			}
		}

		if (dynMC.exporter != null && dynMC.exporter.value != null) {
			MetricsExporterType t = MetricsExporterType.fromString(dynMC.exporter.value.trim());

			if (t != this.exporter) {
				this.exporter = t;
				if (logUpdate) {
					Log.info("Set MetricsPolicy.exporter = " + t);
				}
			}
		}

		if (dynMC.reportDir != null || (dynMC.enabled != null && DEFAULT_REPORT_DIR.equals(this.reportDir))) {
			// The current directory default applies only to enableMetrics() and the legacy 'enable'
			// key. A config that enables metrics with 'enabled' writes no file unless report_dir is set.
			String dir = (dynMC.reportDir != null && dynMC.reportDir.value != null)? dynMC.reportDir.value : "";

			if (! dir.equals(this.reportDir)) {
				this.reportDir = dir;
				if (logUpdate) {
					Log.info("Set MetricsPolicy.reportDir = " + dir);
				}
			}
		}

		if (dynMC.reportSizeLimit != null && dynMC.reportSizeLimit.value != null) {
			long limit = parseSize(dynMC.reportSizeLimit.value);

			if (limit != this.reportSizeLimit) {
				this.reportSizeLimit = limit;
				if (logUpdate) {
					Log.info("Set MetricsPolicy.reportSizeLimit = " + limit);
				}
			}
		}

		// Legacy top level histogram shape keys.
		if (dynMC.latencyShift != null) {
			setShift(dynMC.latencyShift.value, metricsEnabled, logUpdate);
		}

		if (dynMC.latencyColumns != null) {
			setColumns(dynMC.latencyColumns.value, metricsEnabled, logUpdate);
		}

		// Operational keys override top level keys.
		if (op != null) {
			if (op.latencyShift != null) {
				setShift(op.latencyShift.value, metricsEnabled, logUpdate);
			}

			if (op.latencyColumns != null) {
				setColumns(op.latencyColumns.value, metricsEnabled, logUpdate);
			}

			if (op.latencyUnit != null && op.latencyUnit.value != null) {
				LatencyUnit unit = LatencyUnit.fromString(op.latencyUnit.value.trim());

				if (unit != this.latencyUnit) {
					this.latencyUnit = unit;
					if (metricsEnabled) {
						metricsRestartRequired = true;
					}
					if (logUpdate) {
						Log.info("Set MetricsPolicy.latencyUnit = " + unit);
					}
				}
			}

			DynamicMetricsSamplerConfig s = op.sampler;

			if (s != null) {
				MetricsSampler sampler = new MetricsSampler(this.sampler);

				if (s.range != null) {
					sampler.range = s.range.value;
				}

				if (s.threshold != null) {
					sampler.threshold = s.threshold.value;
				}

				if (! sampler.equals(this.sampler)) {
					this.sampler = sampler;
					if (logUpdate) {
						Log.info("Set MetricsPolicy.sampler = " + sampler);
					}
				}
			}
		}

		if (latencyColumns < 1) {
			Log.error("An invalid # of latency columns was provided. Setting latency columns to default (7).");
			latencyColumns = 7;
		}
	}

	private void setShift(int shift, boolean metricsEnabled, boolean logUpdate) {
		if (shift != this.latencyShift) {
			this.latencyShift = shift;
			if (metricsEnabled) {
				metricsRestartRequired = true;
			}
			if (logUpdate) {
				Log.info("Set MetricsPolicy.latencyShift = " + this.latencyShift);
			}
		}
	}

	private void setColumns(int columns, boolean metricsEnabled, boolean logUpdate) {
		if (columns != this.latencyColumns) {
			this.latencyColumns = columns;
			if (metricsEnabled) {
				metricsRestartRequired = true;
			}
			if (logUpdate) {
				Log.info("Set MetricsPolicy.latencyColumns = " + this.latencyColumns);
			}
		}
	}

	/**
	 * Copy constructor.
	 */
	public MetricsPolicy(MetricsPolicy other) {
		this.listener = other.listener;
		this.reportDir = other.reportDir;
		this.reportSizeLimit = other.reportSizeLimit;
		this.interval = other.interval;
		this.exportInterval = other.exportInterval;
		this.exporter = other.exporter;
		this.operationalEnabled = other.operationalEnabled;
		this.usageEnabled = other.usageEnabled;
		this.latencyUnit = other.latencyUnit;
		this.sampler = (other.sampler != null)? new MetricsSampler(other.sampler) : null;
		this.latencyColumns = other.latencyColumns;
		this.latencyShift = other.latencyShift;
		this.labels = other.labels;
		this.exporters = new ArrayList<MetricsExporter>(other.exporters);
		this.metricsRestartRequired = other.metricsRestartRequired;
	}

	/**
	 * Default constructor.
	 */
	public MetricsPolicy() {
		this.exporters = new ArrayList<MetricsExporter>();
	}

	/**
	 * Register an exporter. Exporters are called in registration order when {@link #exporter}
	 * resolves to {@link MetricsExporterType#CUSTOM}. Registering the same instance twice has no
	 * effect. The application owns the exporter and its teardown.
	 */
	public void addExporter(MetricsExporter exporter) {
		if (exporter == null) {
			throw new IllegalArgumentException("exporter can not be null");
		}

		for (MetricsExporter e : exporters) {
			if (e == exporter) {
				return;
			}
		}
		exporters.add(exporter);
	}

	/**
	 * Return registered exporters.
	 */
	public List<MetricsExporter> getExporters() {
		return Collections.unmodifiableList(exporters);
	}

	/**
	 * Remove all registered exporters.
	 */
	public void clearExporters() {
		exporters.clear();
	}

	/**
	 * Return the periodic export target after applying defaults. A null {@link #exporter} resolves
	 * to NONE when a legacy {@link #listener} is set and FILE otherwise. When the exporter is null
	 * and no listener is set, registered exporters are also called.
	 */
	@SuppressWarnings("deprecation")
	public MetricsExporterType resolveExporter() {
		if (exporter != null) {
			return exporter;
		}
		return (listener != null)? MetricsExporterType.NONE : MetricsExporterType.FILE;
	}

	/**
	 * Return true if periodic export runs the built-in file writer.
	 */
	public boolean runsFileWriter() {
		return resolveExporter() == MetricsExporterType.FILE && reportDir != null && ! reportDir.isEmpty();
	}

	/**
	 * Return the registered exporters that periodic export calls. Empty when the exporter is NONE
	 * or FILE, or when the exporter is null and a legacy listener is set.
	 */
	@SuppressWarnings("deprecation")
	public List<MetricsExporter> registeredExportTargets() {
		if (exporter == MetricsExporterType.CUSTOM || (exporter == null && listener == null)) {
			return getExporters();
		}
		return Collections.emptyList();
	}

	/**
	 * Return periodic export interval in milliseconds.
	 */
	public long resolveExportIntervalMillis(int tendInterval) {
		if (exportInterval != null) {
			return exportInterval.toMillis();
		}
		return (long)interval * tendInterval;
	}

	/**
	 * Validate policy. Throw AerospikeException on invalid values.
	 */
	public void validate() {
		if (latencyColumns < 1) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "MetricsPolicy.latencyColumns must be >= 1: " + latencyColumns);
		}

		if (latencyShift < 1 || latencyShift > 62) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "MetricsPolicy.latencyShift must be between 1 and 62: " + latencyShift);
		}

		if (latencyUnit == null) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "MetricsPolicy.latencyUnit can not be null");
		}

		if (sampler == null) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "MetricsPolicy.sampler can not be null");
		}

		try {
			sampler.validate();
		}
		catch (IllegalArgumentException e) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, e.getMessage());
		}

		if (interval < 1) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "MetricsPolicy.interval must be >= 1: " + interval);
		}

		if (exportInterval != null && (exportInterval.isNegative() || exportInterval.isZero())) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "MetricsPolicy.exportInterval must be > 0: " + exportInterval);
		}

		if (reportSizeLimit != 0 && reportSizeLimit < MIN_REPORT_SIZE_LIMIT) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "MetricsPolicy.reportSizeLimit " + reportSizeLimit +
				" must be at least " + MIN_REPORT_SIZE_LIMIT);
		}
	}

	/**
	 * Parse duration with unit suffix: ms, s, m, h. A number without a unit is seconds.
	 */
	public static Duration parseDuration(String s) {
		String v = s.trim().toLowerCase(Locale.ROOT);
		long n;

		try {
			if (v.endsWith("ms")) {
				n = Long.parseLong(v.substring(0, v.length() - 2).trim());
				return checkPositive(Duration.ofMillis(n), s);
			}
			if (v.endsWith("s")) {
				n = Long.parseLong(v.substring(0, v.length() - 1).trim());
				return checkPositive(Duration.ofSeconds(n), s);
			}
			if (v.endsWith("m")) {
				n = Long.parseLong(v.substring(0, v.length() - 1).trim());
				return checkPositive(Duration.ofMinutes(n), s);
			}
			if (v.endsWith("h")) {
				n = Long.parseLong(v.substring(0, v.length() - 1).trim());
				return checkPositive(Duration.ofHours(n), s);
			}
			n = Long.parseLong(v);
			return checkPositive(Duration.ofSeconds(n), s);
		}
		catch (NumberFormatException e) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "Invalid duration: " + s);
		}
	}

	private static Duration checkPositive(Duration d, String s) {
		if (d.isNegative() || d.isZero()) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "Duration must be > 0: " + s);
		}
		return d;
	}

	/**
	 * Parse size with unit suffix: b, kb, mb, gb (1024 based). A number without a unit is bytes.
	 */
	public static long parseSize(String s) {
		String v = s.trim().toLowerCase(Locale.ROOT);
		long mult = 1;

		if (v.endsWith("kb")) {
			mult = 1024L;
			v = v.substring(0, v.length() - 2);
		}
		else if (v.endsWith("mb")) {
			mult = 1024L * 1024L;
			v = v.substring(0, v.length() - 2);
		}
		else if (v.endsWith("gb")) {
			mult = 1024L * 1024L * 1024L;
			v = v.substring(0, v.length() - 2);
		}
		else if (v.endsWith("b")) {
			v = v.substring(0, v.length() - 1);
		}

		try {
			long n = Long.parseLong(v.trim());

			if (n < 0) {
				throw new AerospikeException(ResultCode.PARAMETER_ERROR, "Size must be >= 0: " + s);
			}
			return n * mult;
		}
		catch (NumberFormatException e) {
			throw new AerospikeException(ResultCode.PARAMETER_ERROR, "Invalid size: " + s);
		}
	}

	// Include setters to facilitate Spring's ConfigurationProperties.

	@Deprecated
	public void setListener(MetricsListener listener) {
		this.listener = listener;
	}

	public void setReportDir(String reportDir) {
		this.reportDir = reportDir;
	}

	public void setReportSizeLimit(long reportSizeLimit) {
		this.reportSizeLimit = reportSizeLimit;
	}

	public void setInterval(int interval) {
		this.interval = interval;
	}

	public void setExportInterval(Duration exportInterval) {
		this.exportInterval = exportInterval;
	}

	public void setExporter(MetricsExporterType exporter) {
		this.exporter = exporter;
	}

	public void setOperationalEnabled(boolean operationalEnabled) {
		this.operationalEnabled = operationalEnabled;
	}

	public void setUsageEnabled(boolean usageEnabled) {
		this.usageEnabled = usageEnabled;
	}

	public void setLatencyUnit(LatencyUnit latencyUnit) {
		this.latencyUnit = latencyUnit;
	}

	public void setSampler(MetricsSampler sampler) {
		this.sampler = sampler;
	}

	public void setLatencyColumns(int latencyColumns) {
		this.latencyColumns = latencyColumns;
	}

	public void setLatencyShift(int latencyShift) { this.latencyShift = latencyShift; }

	public void setLabels(Map<String, String> labels) { this.labels = labels; }

	public boolean isMetricsRestartRequired() {
		return metricsRestartRequired;
	}

	public void setMetricsRestartRequired(boolean metricsRestartRequired) {
		this.metricsRestartRequired = metricsRestartRequired;
	}
}
