package com.dataplatform.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/** Represents a rejected record routed to ops.rejected_records and/or a DLQ topic. */
@DefaultCoder(AvroCoder.class)
public class RejectedRecord implements Serializable {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Nullable private String recordId;
  private String source;
  private String interfaceName;
  private String errorReason;
  @Nullable private String rawPayload;
  @Nullable private String sourceFile;
  private String rejectedAt;

  public RejectedRecord() {}

  public RejectedRecord(
      String recordId,
      String source,
      String interfaceName,
      String errorReason,
      String rawPayload,
      String sourceFile,
      String rejectedAt) {
    this.recordId = recordId;
    this.source = source;
    this.interfaceName = interfaceName;
    this.errorReason = errorReason;
    this.rawPayload = rawPayload;
    this.sourceFile = sourceFile;
    this.rejectedAt = rejectedAt != null ? rejectedAt : Instant.now().toString();
  }

  public static RejectedRecord of(
      String recordId,
      String source,
      String interfaceName,
      String errorReason,
      String rawPayload,
      String sourceFile) {
    return new RejectedRecord(
        recordId,
        source,
        interfaceName,
        errorReason,
        rawPayload,
        sourceFile,
        Instant.now().toString());
  }

  public TableRow toTableRow() {
    TableRow row = new TableRow();
    row.set("record_id", recordId);
    row.set("source", source);
    row.set("interface_name", interfaceName);
    row.set("error_reason", errorReason);
    row.set("raw_payload", rawPayload);
    row.set("source_file", sourceFile);
    row.set("rejected_at", rejectedAt);
    return row;
  }

  public String toJson() {
    try {
      return MAPPER.writeValueAsString(this);
    } catch (JsonProcessingException e) {
      return "{\"errorReason\":\"" + errorReason + "\"}";
    }
  }

  public String getRecordId() {
    return recordId;
  }

  public void setRecordId(String recordId) {
    this.recordId = recordId;
  }

  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  public String getInterfaceName() {
    return interfaceName;
  }

  public void setInterfaceName(String interfaceName) {
    this.interfaceName = interfaceName;
  }

  public String getErrorReason() {
    return errorReason;
  }

  public void setErrorReason(String errorReason) {
    this.errorReason = errorReason;
  }

  public String getRawPayload() {
    return rawPayload;
  }

  public void setRawPayload(String rawPayload) {
    this.rawPayload = rawPayload;
  }

  public String getSourceFile() {
    return sourceFile;
  }

  public void setSourceFile(String sourceFile) {
    this.sourceFile = sourceFile;
  }

  public String getRejectedAt() {
    return rejectedAt;
  }

  public void setRejectedAt(String rejectedAt) {
    this.rejectedAt = rejectedAt;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof RejectedRecord that)) return false;
    return Objects.equals(recordId, that.recordId)
        && Objects.equals(source, that.source)
        && Objects.equals(interfaceName, that.interfaceName)
        && Objects.equals(errorReason, that.errorReason)
        && Objects.equals(rawPayload, that.rawPayload)
        && Objects.equals(sourceFile, that.sourceFile);
  }

  @Override
  public int hashCode() {
    return Objects.hash(recordId, source, interfaceName, errorReason, rawPayload, sourceFile);
  }
}
