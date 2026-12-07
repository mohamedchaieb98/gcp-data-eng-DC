package com.dataplatform.propagation;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.bson.Document;

/** Idempotently upserts CustomerCatalogView documents into MongoDB by _id = customer_id. */
public class MongoCustomerUpsertFn extends DoFn<CustomerCatalogView, Void> {

  private final String mongoUri;
  private final String databaseName;
  private final String collectionName;

  private transient MongoClient client;
  private transient MongoCollection<Document> collection;

  public MongoCustomerUpsertFn(String mongoUri, String databaseName, String collectionName) {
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
  public void processElement(@Element CustomerCatalogView customer) {
    collection.replaceOne(
        Filters.eq("_id", customer.getCustomerId()),
        customer.toMongoDocument(),
        new ReplaceOptions().upsert(true));
  }

  @Teardown
  public void teardown() {
    if (client != null) {
      client.close();
    }
  }
}
