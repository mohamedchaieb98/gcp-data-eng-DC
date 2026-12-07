package com.dataplatform.propagation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class CustomerCatalogViewTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void mapsTableRowToMongoDocumentAndCustomerUpdatedEvent() throws Exception {
    TableRow row = new TableRow();
    row.set("customer_id", "CUS-000001");
    row.set("first_name", "Camille");
    row.set("last_name", "Martin");
    row.set("email", "camille.martin@example.com");
    row.set("phone", "+33600000001");
    row.set("address", "10 Rue de Rivoli, Paris");
    row.set("web_account_id", "WEB-ACC-000001");
    row.set("account_created_at", "2024-11-01T10:00:00Z");
    row.set("account_status", "ACTIVE");
    row.set("web_preferences", "{\"newsletter\":true,\"locale\":\"fr-FR\"}");
    row.set("is_active", true);
    row.set("updated_at", "2024-11-05T15:05:00Z");

    CustomerCatalogView view = CustomerCatalogView.fromTableRow(row);

    Document doc = view.toMongoDocument();
    assertEquals("CUS-000001", doc.getString("_id"));
    assertEquals("camille.martin@example.com", doc.getString("email"));
    assertEquals("ACTIVE", doc.getString("account_status"));
    Document prefs = doc.get("web_preferences", Document.class);
    assertTrue(prefs.getBoolean("newsletter"));

    JsonNode event = MAPPER.readTree(view.toCustomerUpdatedEventJson());
    assertEquals("CUSTOMER_UPDATED", event.get("event_type").asText());
    assertEquals("CUS-000001", event.get("payload").get("customer_id").asText());
    assertTrue(event.get("payload").get("is_active").asBoolean());
  }
}
