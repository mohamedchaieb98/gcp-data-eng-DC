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

/** Canonical view of a product from datamart.product_catalog ready for MongoDB & Pub/Sub. */
@DefaultCoder(AvroCoder.class)
public class ProductCatalogView implements Serializable {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private String productId;
  private String ean;
  private String name;
  private String brand;
  @Nullable private String category;
  @Nullable private String specificationsJson;
  @Nullable private Double currentPrice;
  @Nullable private String currency;
  @Nullable private String availability;
  private boolean isActive;
  @Nullable private String updatedAt;

  public ProductCatalogView() {}

  public ProductCatalogView(
      String productId,
      String ean,
      String name,
      String brand,
      String category,
      String specificationsJson,
      Double currentPrice,
      String currency,
      String availability,
      boolean isActive,
      String updatedAt) {
    this.productId = productId;
    this.ean = ean;
    this.name = name;
    this.brand = brand;
    this.category = category;
    this.specificationsJson = specificationsJson;
    this.currentPrice = currentPrice;
    this.currency = currency;
    this.availability = availability;
    this.isActive = isActive;
    this.updatedAt = updatedAt;
  }

  public static ProductCatalogView fromTableRow(TableRow row) {
    Object priceObj = row.get("current_price");
    Double price = priceObj == null ? null : Double.valueOf(priceObj.toString());
    Object activeObj = row.get("is_active");
    boolean active = activeObj != null && Boolean.parseBoolean(activeObj.toString());

    return new ProductCatalogView(
        str(row.get("product_id")),
        str(row.get("ean")),
        str(row.get("name")),
        str(row.get("brand")),
        str(row.get("category")),
        str(row.get("specifications")),
        price,
        str(row.get("currency")),
        str(row.get("availability")),
        active,
        str(row.get("updated_at")));
  }

  public Document toMongoDocument() {
    Document doc =
        new Document("_id", productId)
            .append("ean", ean)
            .append("name", name)
            .append("brand", brand)
            .append("category", category)
            .append("availability", availability)
            .append("is_active", isActive)
            .append("updated_at", updatedAt);

    Map<String, Object> specs = parseSpecs();
    if (specs != null) {
      doc.append("specifications", new Document(specs));
    }
    if (currentPrice != null) {
      doc.append(
          "current_price",
          new Document("amount", currentPrice).append("currency", currency));
    }
    return doc;
  }

  public String toProductUpdatedEventJson() {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("product_id", productId);
    payload.put("ean", ean);
    payload.put("name", name);
    payload.put("brand", brand);
    payload.put("category", category);
    payload.put("specifications", parseSpecs());
    payload.put("current_price", currentPrice);
    payload.put("currency", currency);
    payload.put("availability", availability);
    payload.put("is_active", isActive);

    Map<String, Object> event = new LinkedHashMap<>();
    event.put("event_id", UUID.randomUUID().toString());
    event.put("event_type", "PRODUCT_UPDATED");
    event.put("event_version", "1.0");
    event.put("event_timestamp", Instant.now().toString());
    event.put("payload", payload);

    try {
      return MAPPER.writeValueAsString(event);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to serialize PRODUCT_UPDATED event", e);
    }
  }

  private Map<String, Object> parseSpecs() {
    if (specificationsJson == null || specificationsJson.isBlank()) {
      return null;
    }
    try {
      return MAPPER.readValue(specificationsJson, new TypeReference<>() {});
    } catch (Exception e) {
      return null;
    }
  }

  private static String str(Object o) {
    return o == null ? null : o.toString();
  }

  public String getProductId() {
    return productId;
  }

  public String getEan() {
    return ean;
  }

  public String getName() {
    return name;
  }

  public String getBrand() {
    return brand;
  }

  public String getCategory() {
    return category;
  }

  public String getSpecificationsJson() {
    return specificationsJson;
  }

  public Double getCurrentPrice() {
    return currentPrice;
  }

  public String getCurrency() {
    return currency;
  }

  public String getAvailability() {
    return availability;
  }

  public boolean isActive() {
    return isActive;
  }

  public String getUpdatedAt() {
    return updatedAt;
  }
}
