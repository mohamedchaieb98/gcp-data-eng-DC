package com.dataplatform.propagation;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.bson.Document;

/** Idempotently upserts ProductCatalogView documents into MongoDB by _id = product_id. */
public class MongoProductUpsertFn extends DoFn<ProductCatalogView, Void> {

  private final String mongoUri;
  private final String databaseName;
  private final String collectionName;

  private transient MongoClient client;
  private transient MongoCollection<Document> collection;

  public MongoProductUpsertFn(String mongoUri, String databaseName, String collectionName) {
    this.mongoUri = mongoUri;
    this.databaseName = databaseName;
    this.collectionName = collectionName;
  }

  @Setup
  public void setup() {
    this.client = MongoClients.create(mongoUri);
    this.collection = client.getDatabase(databaseName).getCollection(collectionName);
  }

  @ProcessElement
  public void processElement(@Element ProductCatalogView product) {
    Document doc = product.toMongoDocument();
    collection.replaceOne(
        Filters.eq("_id", product.getProductId()), doc, new ReplaceOptions().upsert(true));
  }

  @Teardown
  public void teardown() {
    if (client != null) {
      client.close();
    }
  }
}
