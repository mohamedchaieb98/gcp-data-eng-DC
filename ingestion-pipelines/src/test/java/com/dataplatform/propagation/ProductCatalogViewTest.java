package com.dataplatform.propagation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class ProductCatalogViewTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void mapsTableRowToMongoDocumentAndOutputEvent() throws Exception {
    TableRow row = new TableRow();
    row.set("product_id", "PRD-004821");
    row.set("ean", "8806095123456");
    row.set("name", "Samsung QLED TV 55\" Q70D 4K");
    row.set("brand", "Samsung");
    row.set("category", "TV");
    row.set("specifications", "{\"screen_size_in\":55,\"panel\":\"QLED\"}");
    row.set("current_price", "699.0");
    row.set("currency", "EUR");
    row.set("availability", "IN_STOCK");
    row.set("is_active", true);
    row.set("updated_at", "2024-11-05T02:25:00Z");

    ProductCatalogView view = ProductCatalogView.fromTableRow(row);

    Document doc = view.toMongoDocument();
    assertEquals("PRD-004821", doc.getString("_id"));
    assertEquals("8806095123456", doc.getString("ean"));
    Document priceDoc = doc.get("current_price", Document.class);
    assertEquals(699.0, priceDoc.getDouble("amount"));
    assertEquals("EUR", priceDoc.getString("currency"));
    Document specsDoc = doc.get("specifications", Document.class);
    assertEquals(55, specsDoc.getInteger("screen_size_in"));

    JsonNode event = MAPPER.readTree(view.toProductUpdatedEventJson());
    assertEquals("PRODUCT_UPDATED", event.get("event_type").asText());
    assertEquals("1.0", event.get("event_version").asText());
    assertTrue(event.get("payload").get("is_active").asBoolean());
    assertEquals("PRD-004821", event.get("payload").get("product_id").asText());
  }
}
