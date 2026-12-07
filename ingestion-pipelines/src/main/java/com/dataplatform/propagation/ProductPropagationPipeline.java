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
 * Reads changed products from BigQuery datamart.product_catalog since updatedSince, upserts them
 * into MongoDB, and publishes PRODUCT_UPDATED events to Pub/Sub.
 */
public class ProductPropagationPipeline {

  public interface Options extends PipelineOptions {

    @Description("GCP project ID hosting BigQuery and Secret Manager")
    String getTargetProject();

    void setTargetProject(String value);

    @Description("Source BigQuery table in dataset.table format")
    @Default.String("datamart.product_catalog")
    String getSourceTable();

    void setSourceTable(String value);

    @Description("Watermark timestamp (ISO-8601); only rows with updated_at >= watermark are propagated")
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
    @Default.String("products")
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
            "SELECT product_id, ean, name, brand, category, specifications, "
                + "current_price, currency, availability, is_active, "
                + "FORMAT_TIMESTAMP('%%Y-%%m-%%dT%%H:%%M:%%SZ', updated_at) AS updated_at "
                + "FROM `%s.%s` "
                + "WHERE updated_at >= TIMESTAMP('%s')",
            options.getTargetProject(), options.getSourceTable(), options.getUpdatedSince());

    Pipeline pipeline = Pipeline.create(options);

    PCollection<ProductCatalogView> products =
        pipeline
            .apply(
                "Read changed products from BigQuery",
                BigQueryIO.readTableRows().fromQuery(sql).usingStandardSql())
            .apply(
                "Map TableRow to ProductCatalogView",
                MapElements.into(TypeDescriptor.of(ProductCatalogView.class))
                    .via(ProductCatalogView::fromTableRow));

    products.apply(
        "Upsert products into MongoDB",
        ParDo.of(
            new MongoProductUpsertFn(
                mongoUri, options.getMongoDatabase(), options.getMongoCollection())));

    products
        .apply(
            "Format PRODUCT_UPDATED events",
            MapElements.into(TypeDescriptors.strings())
                .via(ProductCatalogView::toProductUpdatedEventJson))
        .apply(
            "Publish to product-updated-events",
            PubsubIO.writeStrings().to(options.getOutputTopic()));

    pipeline.run().waitUntilFinish();
  }
}
