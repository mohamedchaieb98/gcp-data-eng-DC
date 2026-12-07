package com.dataplatform.common;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.MatchResult;
import org.apache.beam.sdk.io.fs.MoveOptions;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;

/** Shared GCS .done manifest resolution, file archiving, and Beam counter verification helpers. */
public final class GcsDeliveryHelper {

  private GcsDeliveryHelper() {}

  public static String ensureTrailingSlash(String path) {
    return path.endsWith("/") ? path : path + "/";
  }

  public static ResourceId resolveDoneFile(String inputDir, String explicitPath)
      throws IOException {
    if (explicitPath != null && !explicitPath.isBlank()) {
      return FileSystems.matchSingleFileSpec(explicitPath).resourceId();
    }
    MatchResult match = FileSystems.match(inputDir + "*.done");
    if (match.metadata().size() != 1) {
      throw new IllegalStateException(
          "Expected exactly 1 .done manifest in "
              + inputDir
              + ", found "
              + match.metadata().size());
    }
    return match.metadata().get(0).resourceId();
  }

  public static String readFileAsString(ResourceId resourceId) throws IOException {
    try (ReadableByteChannel channel = FileSystems.open(resourceId)) {
      ByteBuffer buffer = ByteBuffer.allocate(8192);
      StringBuilder sb = new StringBuilder();
      while (channel.read(buffer) > 0) {
        buffer.flip();
        sb.append(StandardCharsets.UTF_8.decode(buffer));
        buffer.clear();
      }
      return sb.toString();
    }
  }

  public static long queryCounter(
      PipelineResult result, String namespace, String counterName) {
    MetricQueryResults metrics =
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(namespace, counterName))
                    .build());
    long total = 0L;
    for (MetricResult<Long> counter : metrics.getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  public static void moveFilesIfConfigured(
      List<String> dataFiles, ResourceId doneResource, String targetDirectory) throws IOException {
    if (targetDirectory == null || targetDirectory.isBlank()) {
      return;
    }
    String targetDir = ensureTrailingSlash(targetDirectory);
    List<ResourceId> sources = new ArrayList<>();
    List<ResourceId> destinations = new ArrayList<>();

    for (String file : dataFiles) {
      ResourceId src = FileSystems.matchSingleFileSpec(file).resourceId();
      sources.add(src);
      destinations.add(FileSystems.matchNewResource(targetDir + src.getFilename(), false));
    }
    sources.add(doneResource);
    destinations.add(FileSystems.matchNewResource(targetDir + doneResource.getFilename(), false));

    FileSystems.rename(sources, destinations, MoveOptions.StandardMoveOptions.IGNORE_MISSING_FILES);
  }
}
