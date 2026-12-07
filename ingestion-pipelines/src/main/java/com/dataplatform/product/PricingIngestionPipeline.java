package com.dataplatform.product;

import com.dataplatform.common.BaseIngestionOptions;
import com.dataplatform.common.RejectedRecord;
import com.dataplatform.common.SecretManagerHelper;
import com.dataplatform.product.PricingApiClient.PricingApiItem;
import com.google.api.services.bigquery.model.TableRow;
import java.io.IOException;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TypeDescriptor;

/** Batch Beam pipeline that pulls incremental prices from the Pricing REST API into BigQuery. */
public class PricingIngestionPipeline {

  public interface Options extends BaseIngestionOptions {

    @Description("Pricing API URL (e.g. http://127.0.0.1:8089/prices)")
    String getApiBaseUrl();

    void setApiBaseUrl(String value);

    @Description("Secret Manager secret ID storing the Pricing API key")
    @Default.String("pricing-api-key-dev")
    String getApiKeySecretId();

    void setApiKeySecretId(String value);

    @Description("Optional local API key override for DirectRunner tests")
    String getApiKeyOverride();

    void setApiKeyOverride(String value);

    @Description("Incremental watermark timestamp (ISO-8601)")
    String getUpdatedSince();

    void setUpdatedSince(String value);

    @Description("API pagination page size")
    @Default.Integer(1000)
    Integer getPageSize();

    void setPageSize(Integer value);
  }

  public static void main(String[] args) throws IOException, InterruptedException {
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);

    String apiKey =
        SecretManagerHelper.resolveSecret(
            options.getApiKeyOverride(), options.getTargetProject(), options.getApiKeySecretId());

    PricingApiClient client = new PricingApiClient();
    List<PricingApiItem> items =
        client.fetchAllPages(
            options.getApiBaseUrl(), apiKey, options.getUpdatedSince(), options.getPageSize());

    Pipeline pipeline = Pipeline.create(options);

    PCollectionTuple validated =
        pipeline
            .apply("Create pricing API items", Create.of(items))
            .apply("Validate pricing records", new PricingValidationTransform(options.getApiBaseUrl()));

    validated
        .get(PricingValidationTransform.VALID)
        .apply(
            "Format raw.pricing_price rows",
            MapElements.into(TypeDescriptor.of(TableRow.class))
                .via(PricingPriceRecord::toTableRow))
        .apply(
            "Write to raw.pricing_price",
            BigQueryIO.writeTableRows()
                .to(options.getTargetProject() + ":" + options.getRawTable())
                .withMethod(BigQueryIO.Write.Method.FILE_LOADS)
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));

    validated
        .get(PricingValidationTransform.INVALID)
        .apply(
            "Format ops.rejected_records rows",
            MapElements.into(TypeDescriptor.of(TableRow.class)).via(RejectedRecord::toTableRow))
        .apply(
            "Write rejects to ops.rejected_records",
            BigQueryIO.writeTableRows()
                .to(options.getTargetProject() + ":" + options.getOpsRejectedTable())
                .withMethod(BigQueryIO.Write.Method.FILE_LOADS)
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));

    pipeline.run().waitUntilFinish();
  }
}
