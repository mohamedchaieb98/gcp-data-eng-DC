package com.dataplatform.common;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Serializable;
import java.util.List;

/** Represents the end-of-delivery .done manifest JSON placed in GCS after data files. */
public class DoneManifest implements Serializable {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private String object;

  @JsonProperty("load_type")
  private String loadType;

  private List<String> files;

  @JsonProperty("row_count")
  private long rowCount;

  public DoneManifest() {}

  public static DoneManifest parse(String json) throws IOException {
    DoneManifest manifest = MAPPER.readValue(json, DoneManifest.class);
    if (manifest.object == null || manifest.object.isBlank()) {
      throw new IllegalArgumentException("Manifest missing 'object'");
    }
    if (!"full".equals(manifest.loadType) && !"delta".equals(manifest.loadType)) {
      throw new IllegalArgumentException("Manifest 'load_type' must be 'full' or 'delta'");
    }
    if (manifest.files == null || manifest.files.isEmpty()) {
      throw new IllegalArgumentException("Manifest 'files' must not be empty");
    }
    if (manifest.rowCount < 0) {
      throw new IllegalArgumentException("Manifest 'row_count' must be >= 0");
    }
    return manifest;
  }

  public void verifyRowCount(long actualRows) {
    if (actualRows != rowCount) {
      throw new IllegalStateException(
          String.format(
              "Row count mismatch against .done manifest: expected %d, got %d",
              rowCount, actualRows));
    }
  }

  public void verifyFullLoadDropGuard(long previousActiveCount, double maxDropRatio) {
    if (!"full".equals(loadType) || previousActiveCount <= 0) {
      return;
    }
    double minAllowed = previousActiveCount * (1.0 - maxDropRatio);
    if (rowCount < minAllowed) {
      throw new IllegalStateException(
          String.format(
              "Full load safety check failed: incoming %d rows is > %.0f%% below previous %d rows",
              rowCount, maxDropRatio * 100.0, previousActiveCount));
    }
  }

  public String getObject() {
    return object;
  }

  public void setObject(String object) {
    this.object = object;
  }

  public String getLoadType() {
    return loadType;
  }

  public void setLoadType(String loadType) {
    this.loadType = loadType;
  }

  public List<String> getFiles() {
    return files;
  }

  public void setFiles(List<String> files) {
    this.files = files;
  }

  public long getRowCount() {
    return rowCount;
  }

  public void setRowCount(long rowCount) {
    this.rowCount = rowCount;
  }
}
