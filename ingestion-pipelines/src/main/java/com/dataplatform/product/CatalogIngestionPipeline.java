package com.dataplatform.product;

import com.dataplatform.common.BaseIngestionOptions;
import com.dataplatform.common.DoneManifest;
import com.dataplatform.common.GcsDeliveryHelper;
import com.dataplatform.common.RejectedRecord;
import java.io.IOException;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.Compression;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Batch Beam pipeline ingesting Catalog CSV.gz files referenced by a .done manifest into BigQuery raw. */
public class CatalogIngestionPipeline {

  private static final Logger LOG = LoggerFactory.getLogger(CatalogIngestionPipeline.class);
  private static final double MAX_FULL_LOAD_DROP_RATIO = 0.20;

  public interface Options extends BaseIngestionOptions {

    @Description("Directory containing delivered CSV.gz files and .done manifest")
    String getInputDirectory();

    void setInputDirectory(String value);

    @Description("Optional explicit path to the .done manifest file")
    String getDoneFilePath();

    void setDoneFilePath(String value);

    @Description("Load type: delta or full")
    @Default.String("delta")
    String getLoadType();

    void setLoadType(String value);

    @Description("Archive directory to move successfully processed files into")
    String getArchiveDirectory();

    void setArchiveDirectory(String value);

    @Description("Error directory to move failed deliveries into")
    String getErrorDirectory();

    void setErrorDirectory(String value);

    @Description("Previous active catalog count used for full-load >20% drop guard")
    @Default.Long(0L)
    Long getPreviousActiveCount();

    void setPreviousActiveCount(Long value);
  }

  public static void main(String[] args) throws IOException {
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    FileSystems.setDefaultPipelineOptions(options);

    String inputDir = GcsDeliveryHelper.ensureTrailingSlash(options.getInputDirectory());
    ResourceId doneResource =
        GcsDeliveryHelper.resolveDoneFile(inputDir, options.getDoneFilePath());
    DoneManifest manifest = DoneManifest.parse(GcsDeliveryHelper.readFileAsString(doneResource));
    manifest.verifyFullLoadDropGuard(options.getPreviousActiveCount(), MAX_FULL_LOAD_DROP_RATIO);

    List<String> dataFiles =
        manifest.getFiles().stream().map(f -> inputDir + f).collect(Collectors.toList());

    Pipeline pipeline = Pipeline.create(options);

    PCollectionTuple result =
        pipeline
            .apply("Create manifest file list", Create.of(dataFiles))
            .apply("Match data files", FileIO.matchAll())
            .apply("Read compressed CSV files", FileIO.readMatches().withCompression(Compression.AUTO))
            .apply("Validate and map catalog rows", new CatalogFileTransform(manifest.getLoadType()));

    result
        .get(CatalogFileTransform.VALID)
        .apply(
            "Format raw.catalog_product rows",
            MapElements.into(TypeDescriptor.of(com.google.api.services.bigquery.model.TableRow.class))
                .via(CatalogProductRecord::toTableRow))
        .apply(
            "Write to raw.catalog_product",
            BigQueryIO.writeTableRows()
                .to(options.getTargetProject() + ":" + options.getRawTable())
                .withMethod(BigQueryIO.Write.Method.FILE_LOADS)
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));

    result
        .get(CatalogFileTransform.INVALID)
        .apply(
            "Format ops.rejected_records rows",
            MapElements.into(TypeDescriptor.of(com.google.api.services.bigquery.model.TableRow.class))
                .via(RejectedRecord::toTableRow))
        .apply(
            "Write rejects to ops.rejected_records",
            BigQueryIO.writeTableRows()
                .to(options.getTargetProject() + ":" + options.getOpsRejectedTable())
                .withMethod(BigQueryIO.Write.Method.FILE_LOADS)
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));

    PipelineResult pipelineResult = pipeline.run();
    PipelineResult.State state = pipelineResult.waitUntilFinish();
    if (state != PipelineResult.State.DONE) {
      GcsDeliveryHelper.moveFilesIfConfigured(dataFiles, doneResource, options.getErrorDirectory());
      throw new IllegalStateException("Catalog ingestion pipeline finished with state: " + state);
    }

    long actualRowsRead =
        GcsDeliveryHelper.queryCounter(
            pipelineResult,
            CatalogFileTransform.COUNTER_NAMESPACE,
            CatalogFileTransform.ROWS_READ_COUNTER);
    try {
      manifest.verifyRowCount(actualRowsRead);
    } catch (RuntimeException mismatch) {
      GcsDeliveryHelper.moveFilesIfConfigured(dataFiles, doneResource, options.getErrorDirectory());
      throw mismatch;
    }

    GcsDeliveryHelper.moveFilesIfConfigured(dataFiles, doneResource, options.getArchiveDirectory());
    LOG.info("Catalog ingestion completed: {} rows processed.", actualRowsRead);
  }
}
