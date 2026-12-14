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
package com.aerospike.client.configuration.serializers.dynamicconfig;

import java.util.Map;

import com.aerospike.client.configuration.primitiveprops.BooleanProperty;
import com.aerospike.client.configuration.primitiveprops.IntProperty;
import com.aerospike.client.configuration.primitiveprops.StringProperty;

/**
 * YAML metrics block.
 * <p>
 * {@code enabled} is the metrics v3 master switch (schema 1.2.0). {@code enable} is the legacy
 * switch, which maps to master plus operational. Only one of the two may be set.
 */
public class DynamicMetricsConfig {
    public BooleanProperty enable;
    public BooleanProperty enabled;
    public StringProperty exportInterval;
    public StringProperty exporter;
    public StringProperty reportDir;
    public StringProperty reportSizeLimit;
    public IntProperty latencyShift;
    public IntProperty latencyColumns;
    public Map<String, String> labels;
    public DynamicMetricsExtendedConfig extended;

    public DynamicMetricsConfig() {}

    public void setEnable(BooleanProperty enable) { this.enable = enable; }
    public void setEnabled(BooleanProperty enabled) { this.enabled = enabled; }
    public void setExportInterval(StringProperty exportInterval) { this.exportInterval = exportInterval; }
    public void setExporter(StringProperty exporter) { this.exporter = exporter; }
    public void setReportDir(StringProperty reportDir) { this.reportDir = reportDir; }
    public void setReportSizeLimit(StringProperty reportSizeLimit) { this.reportSizeLimit = reportSizeLimit; }
    public void setLatencyShift(IntProperty latencyShift) { this.latencyShift = latencyShift; }
    public void setLatencyColumns(IntProperty latencyColumns) { this.latencyColumns = latencyColumns; }
    public void setLabels(Map<String, String> labels) { this.labels = labels; }
    public void setExtended(DynamicMetricsExtendedConfig extended) { this.extended = extended; }
    public BooleanProperty getEnable() { return enable; }
    public BooleanProperty getEnabled() { return enabled; }
    public StringProperty getExportInterval() { return exportInterval; }
    public StringProperty getExporter() { return exporter; }
    public StringProperty getReportDir() { return reportDir; }
    public StringProperty getReportSizeLimit() { return reportSizeLimit; }
    public IntProperty getLatencyShift() { return latencyShift; }
    public IntProperty getLatencyColumns() { return latencyColumns; }
    public Map<String, String> getLabels() { return labels; }
    public DynamicMetricsExtendedConfig getExtended() { return extended; }

    /**
     * Return metrics master switch from either {@code enabled} or legacy {@code enable}.
     * Return null if neither is set.
     */
    public Boolean isMetricsEnabled() {
        if (enabled != null) {
            return enabled.value;
        }
        if (enable != null) {
            return enable.value;
        }
        return null;
    }

    /**
     * Return operational block or null.
     */
    public DynamicMetricsOperationalConfig operational() {
        return (extended != null) ? extended.operational : null;
    }

    /**
     * Return usage block or null.
     */
    public DynamicMetricsUsageConfig usage() {
        return (extended != null) ? extended.usage : null;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("{");
        sb.append(" enable=").append(enable != null ? enable.value : null);
        sb.append(", enabled=").append(enabled != null ? enabled.value : null);
        sb.append(", export_interval=").append(exportInterval != null ? exportInterval.value : null);
        sb.append(", exporter=").append(exporter != null ? exporter.value : null);
        sb.append(", report_dir=").append(reportDir != null ? reportDir.value : null);
        sb.append(", report_size_limit=").append(reportSizeLimit != null ? reportSizeLimit.value : null);
        sb.append(", latency_shift=").append(latencyShift != null ? latencyShift.value : null);
        sb.append(", latency_columns=").append(latencyColumns != null ? latencyColumns.value : null);
        sb.append(", labels=").append(labels);
        sb.append(", extended=").append(extended);
        return sb.append(" }").toString();
    }
}
