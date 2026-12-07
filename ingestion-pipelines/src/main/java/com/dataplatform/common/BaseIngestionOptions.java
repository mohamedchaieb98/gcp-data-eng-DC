package com.dataplatform.common;

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;

/** Shared pipeline options across batch and streaming ingestion jobs. */
public interface BaseIngestionOptions extends PipelineOptions {

  @Description("Target GCP project ID for BigQuery tables")
  String getTargetProject();

  void setTargetProject(String value);

  @Description("Target BigQuery table in dataset.table format")
  String getRawTable();

  void setRawTable(String value);

  @Description("Operational rejects BigQuery table (default ops.rejected_records)")
  @Default.String("ops.rejected_records")
  String getOpsRejectedTable();

  void setOpsRejectedTable(String value);
}
