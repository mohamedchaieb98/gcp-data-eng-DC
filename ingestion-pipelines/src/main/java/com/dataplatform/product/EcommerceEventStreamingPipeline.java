package com.dataplatform.product;

import com.dataplatform.common.BaseIngestionOptions;
import com.dataplatform.common.RejectedRecord;
import com.google.api.services.bigquery.model.TableRow;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.joda.time.Duration;

/**
 * Streaming Beam pipeline reading e-commerce Pub/Sub events, deduplicating on event_id, writing
 * valid rows to BigQuery via Storage Write API, and routing invalid payloads to DLQ + ops table.
 */
public class EcommerceEventStreamingPipeline {

  public interface Options extends BaseIngestionOptions, StreamingOptions {

    @Description("Full Pub/Sub subscription path: projects/<proj>/subscriptions/<sub>")
    String getInputSubscription();

    void setInputSubscription(String value);

    @Description("Full Pub/Sub dead-letter topic path: projects/<proj>/topics/<dlq>")
    String getDeadLetterTopic();

    void setDeadLetterTopic(String value);
  }

  public static void main(String[] args) {
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    options.setStreaming(true);

    Pipeline pipeline = Pipeline.create(options);

    PCollectionTuple result =
        pipeline
            .apply(
                "Read Pub/Sub subscription",
                PubsubIO.readMessagesWithAttributes()
                    .fromSubscription(options.getInputSubscription())
                    .withIdAttribute("event_id"))
            .apply("Validate and map events", new ValidateAndMapEcommerceTransform());

    result
        .get(ValidateAndMapEcommerceTransform.VALID)
        .apply(
            "Format raw.ecommerce_product rows",
            MapElements.into(TypeDescriptor.of(TableRow.class))
                .via(EcommerceEventRecord::toTableRow))
        .apply(
            "Stream to raw.ecommerce_product",
            BigQueryIO.writeTableRows()
                .to(options.getTargetProject() + ":" + options.getRawTable())
                .withMethod(BigQueryIO.Write.Method.STORAGE_WRITE_API)
                .withTriggeringFrequency(Duration.standardSeconds(5))
                .withNumStorageWriteApiStreams(2)
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));

    PCollection<RejectedRecord> rejects = result.get(ValidateAndMapEcommerceTransform.INVALID);

    rejects
        .apply(
            "Serialize DLQ payload",
            MapElements.into(TypeDescriptors.strings()).via(RejectedRecord::toJson))
        .apply("Publish invalid events to DLQ", PubsubIO.writeStrings().to(options.getDeadLetterTopic()));

    rejects
        .apply(
            "Format ops.rejected_records rows",
            MapElements.into(TypeDescriptor.of(TableRow.class)).via(RejectedRecord::toTableRow))
        .apply(
            "Stream rejects to ops.rejected_records",
            BigQueryIO.writeTableRows()
                .to(options.getTargetProject() + ":" + options.getOpsRejectedTable())
                .withMethod(BigQueryIO.Write.Method.STORAGE_WRITE_API)
                .withTriggeringFrequency(Duration.standardSeconds(10))
                .withNumStorageWriteApiStreams(1)
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));

    pipeline.run();
  }
}
