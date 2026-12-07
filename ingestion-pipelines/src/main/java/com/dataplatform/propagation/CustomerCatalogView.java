package com.dataplatform.propagation;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.bson.Document;

/** Canonical customer view from core.customer ready for MongoDB upsert & Pub/Sub propagation. */
@DefaultCoder(AvroCoder.class)
public class CustomerCatalogView implements Serializable {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private String customerId;
  private String firstName;
  private String lastName;
  private String email;
  @Nullable private String phone;
  @Nullable private String address;
  @Nullable private String webAccountId;
  @Nullable private String accountCreatedAt;
  @Nullable private String accountStatus;
  @Nullable private String webPreferencesJson;
  private boolean isActive;
  @Nullable private String updatedAt;

  public CustomerCatalogView() {}

  public CustomerCatalogView(
      String customerId,
      String firstName,
      String lastName,
      String email,
      String phone,
      String address,
      String webAccountId,
      String accountCreatedAt,
      String accountStatus,
      String webPreferencesJson,
      boolean isActive,
      String updatedAt) {
    this.customerId = customerId;
    this.firstName = firstName;
    this.lastName = lastName;
    this.email = email;
    this.phone = phone;
    this.address = address;
    this.webAccountId = webAccountId;
    this.accountCreatedAt = accountCreatedAt;
    this.accountStatus = accountStatus;
    this.webPreferencesJson = webPreferencesJson;
    this.isActive = isActive;
    this.updatedAt = updatedAt;
  }

  public static CustomerCatalogView fromTableRow(TableRow row) {
    Object activeObj = row.get("is_active");
    boolean active = activeObj != null && Boolean.parseBoolean(activeObj.toString());

    return new CustomerCatalogView(
        str(row.get("customer_id")),
        str(row.get("first_name")),
        str(row.get("last_name")),
        str(row.get("email")),
        str(row.get("phone")),
        str(row.get("address")),
        str(row.get("web_account_id")),
        str(row.get("account_created_at")),
        str(row.get("account_status")),
        str(row.get("web_preferences")),
        active,
        str(row.get("updated_at")));
  }

  public Document toMongoDocument() {
    Document doc =
        new Document("_id", customerId)
            .append("first_name", firstName)
            .append("last_name", lastName)
            .append("email", email)
            .append("phone", phone)
            .append("address", address)
            .append("web_account_id", webAccountId)
            .append("account_created_at", accountCreatedAt)
            .append("account_status", accountStatus)
            .append("is_active", isActive)
            .append("updated_at", updatedAt);

    Map<String, Object> prefs = parsePrefs();
    if (prefs != null) {
      doc.append("web_preferences", new Document(prefs));
    }
    return doc;
  }

  public String toCustomerUpdatedEventJson() {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("customer_id", customerId);
    payload.put("first_name", firstName);
    payload.put("last_name", lastName);
    payload.put("email", email);
    payload.put("phone", phone);
    payload.put("address", address);
    payload.put("web_account_id", webAccountId);
    payload.put("account_status", accountStatus);
    payload.put("web_preferences", parsePrefs());
    payload.put("is_active", isActive);

    Map<String, Object> event = new LinkedHashMap<>();
    event.put("event_id", UUID.randomUUID().toString());
    event.put("event_type", "CUSTOMER_UPDATED");
    event.put("event_version", "1.0");
    event.put("event_timestamp", Instant.now().toString());
    event.put("payload", payload);

    try {
      return MAPPER.writeValueAsString(event);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to serialize CUSTOMER_UPDATED event", e);
    }
  }

  private Map<String, Object> parsePrefs() {
    if (webPreferencesJson == null || webPreferencesJson.isBlank()) {
      return null;
    }
    try {
      return MAPPER.readValue(webPreferencesJson, new TypeReference<>() {});
    } catch (Exception e) {
      return null;
    }
  }

  private static String str(Object o) {
    return o == null ? null : o.toString();
  }

  public String getCustomerId() {
    return customerId;
  }

  public String getEmail() {
    return email;
  }
}
