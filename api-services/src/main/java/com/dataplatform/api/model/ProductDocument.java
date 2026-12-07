package com.dataplatform.api.model;

import java.math.BigDecimal;
import java.util.Map;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

/** MongoDB product document synced from BigQuery datamart.product_catalog. */
@Document(collection = "products")
@CompoundIndex(name = "brand_category_idx", def = "{'brand': 1, 'category': 1}")
public class ProductDocument {

  @Id private String productId;

  @Indexed(unique = true)
  private String ean;

  private String name;
  private String brand;
  private String category;
  private Map<String, Object> specifications;

  @Field("current_price")
  private CurrentPrice currentPrice;

  private String availability;

  @Field("is_active")
  private boolean active;

  @Field("updated_at")
  private String updatedAt;

  public ProductDocument() {}

  public ProductDocument(
      String productId,
      String ean,
      String name,
      String brand,
      String category,
      Map<String, Object> specifications,
      CurrentPrice currentPrice,
      String availability,
      boolean active,
      String updatedAt) {
    this.productId = productId;
    this.ean = ean;
    this.name = name;
    this.brand = brand;
    this.category = category;
    this.specifications = specifications;
    this.currentPrice = currentPrice;
    this.availability = availability;
    this.active = active;
    this.updatedAt = updatedAt;
  }

  public static class CurrentPrice {
    private BigDecimal amount;
    private String currency;

    public CurrentPrice() {}

    public CurrentPrice(BigDecimal amount, String currency) {
      this.amount = amount;
      this.currency = currency;
    }

    public BigDecimal getAmount() {
      return amount;
    }

    public void setAmount(BigDecimal amount) {
      this.amount = amount;
    }

    public String getCurrency() {
      return currency;
    }

    public void setCurrency(String currency) {
      this.currency = currency;
    }
  }

  public String getProductId() {
    return productId;
  }

  public void setProductId(String productId) {
    this.productId = productId;
  }

  public String getEan() {
    return ean;
  }

  public void setEan(String ean) {
    this.ean = ean;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getBrand() {
    return brand;
  }

  public void setBrand(String brand) {
    this.brand = brand;
  }

  public String getCategory() {
    return category;
  }

  public void setCategory(String category) {
    this.category = category;
  }

  public Map<String, Object> getSpecifications() {
    return specifications;
  }

  public void setSpecifications(Map<String, Object> specifications) {
    this.specifications = specifications;
  }

  public CurrentPrice getCurrentPrice() {
    return currentPrice;
  }

  public void setCurrentPrice(CurrentPrice currentPrice) {
    this.currentPrice = currentPrice;
  }

  public String getAvailability() {
    return availability;
  }

  public void setAvailability(String availability) {
    this.availability = availability;
  }

  public boolean isActive() {
    return active;
  }

  public void setActive(boolean active) {
    this.active = active;
  }

  public String getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(String updatedAt) {
    this.updatedAt = updatedAt;
  }
}
