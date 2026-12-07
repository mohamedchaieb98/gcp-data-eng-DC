package com.dataplatform.propagation;

import com.dataplatform.common.SecretManagerHelper;
import java.io.IOException;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;

/**
 * Reads changed customers from BigQuery core.customer since updatedSince, upserts them into
 * MongoDB customers collection, and publishes CUSTOMER_UPDATED events to Pub/Sub.
 */
public class CustomerPropagationPipeline {

  public interface Options extends PipelineOptions {

    @Description("GCP project ID hosting BigQuery and Secret Manager")
    String getTargetProject();

    void setTargetProject(String value);

    @Description("Source BigQuery table in dataset.table format")
    @Default.String("core.customer")
    String getSourceTable();

    void setSourceTable(String value);

    @Description("Watermark timestamp (ISO-8601)")
    @Default.String("1970-01-01T00:00:00Z")
    String getUpdatedSince();

    void setUpdatedSince(String value);

    @Description("Full Pub/Sub output topic path: projects/<proj>/topics/<topic>")
    String getOutputTopic();

    void setOutputTopic(String value);

    @Description("Secret Manager secret ID storing the MongoDB connection URI")
    @Default.String("mongodb-uri-dev")
    String getMongoUriSecretId();

    void setMongoUriSecretId(String value);

    @Description("Optional MongoDB URI override for local tests")
    String getMongoUriOverride();

    void setMongoUriOverride(String value);

    @Description("MongoDB database name")
    @Default.String("dataplatform")
    String getMongoDatabase();

    void setMongoDatabase(String value);

    @Description("MongoDB collection name")
    @Default.String("customers")
    String getMongoCollection();

    void setMongoCollection(String value);
  }

  public static void main(String[] args) throws IOException {
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);

    String mongoUri =
        SecretManagerHelper.resolveSecret(
            options.getMongoUriOverride(),
            options.getTargetProject(),
            options.getMongoUriSecretId());

    String sql =
        String.format(
            "SELECT customer_id, first_name, last_name, email, phone, address, "
                + "web_account_id, "
                + "FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%SZ', account_created_at) AS account_created_at, "
                + "account_status, web_preferences, is_active, "
                + "FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%SZ', updated_at) AS updated_at "
                + "FROM `%s.%s` "
                + "WHERE updated_at >= TIMESTAMP('%s')",
            options.getTargetProject(), options.getSourceTable(), options.getUpdatedSince());

    Pipeline pipeline = Pipeline.create(options);

    PCollection<CustomerCatalogView> customers =
        pipeline
            .apply(
                "Read changed customers from BigQuery",
                BigQueryIO.readTableRows().fromQuery(sql).usingStandardSql())
            .apply(
                "Map TableRow to CustomerCatalogView",
                MapElements.into(TypeDescriptor.of(CustomerCatalogView.class))
                    .via(CustomerCatalogView::fromTableRow));

    customers.apply(
        "Upsert customers into MongoDB",
        ParDo.of(
            new MongoCustomerUpsertFn(
                mongoUri, options.getMongoDatabase(), options.getMongoCollection())));

    customers
        .apply(
            "Format CUSTOMER_UPDATED events",
            MapElements.into(TypeDescriptors.strings())
                .via(CustomerCatalogView::toCustomerUpdatedEventJson))
        .apply(
            "Publish to customer-updated-events",
            PubsubIO.writeStrings().to(options.getOutputTopic()));

    pipeline.run().waitUntilFinish();
  }
}
