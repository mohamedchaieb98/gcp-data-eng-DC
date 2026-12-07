package com.dataplatform.product;

import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.util.Objects;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/** Validated catalog product record mapped for BigQuery raw.catalog_product. */
@DefaultCoder(AvroCoder.class)
public class CatalogProductRecord implements Serializable {

  private String productId;
  private String ean;
  private String name;
  private String brand;
  private String category;
  @Nullable private String specifications;
  private boolean isActive;
  private String sourceUpdatedAt;
  private String loadType;
  @Nullable private String sourceFile;
  private String ingestionTs;

  public CatalogProductRecord() {}

  public CatalogProductRecord(
      String productId,
      String ean,
      String name,
      String brand,
      String category,
      String specifications,
      boolean isActive,
      String sourceUpdatedAt,
      String loadType,
      String sourceFile,
      String ingestionTs) {
    this.productId = productId;
    this.ean = ean;
    this.name = name;
    this.brand = brand;
    this.category = category;
    this.specifications = specifications;
    this.isActive = isActive;
    this.sourceUpdatedAt = sourceUpdatedAt;
    this.loadType = loadType;
    this.sourceFile = sourceFile;
    this.ingestionTs = ingestionTs;
  }

  public TableRow toTableRow() {
    TableRow row = new TableRow();
    row.set("product_id", productId);
    row.set("ean", ean);
    row.set("name", name);
    row.set("brand", brand);
    row.set("category", category);
    row.set("specifications", specifications);
    row.set("is_active", isActive);
    row.set("source_updated_at", sourceUpdatedAt);
    row.set("load_type", loadType);
    row.set("source_file", sourceFile);
    row.set("ingestion_ts", ingestionTs);
    return row;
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

  public String getSpecifications() {
    return specifications;
  }

  public void setSpecifications(String specifications) {
    this.specifications = specifications;
  }

  public boolean isActive() {
    return isActive;
  }

  public void setActive(boolean active) {
    isActive = active;
  }

  public String getSourceUpdatedAt() {
    return sourceUpdatedAt;
  }

  public void setSourceUpdatedAt(String sourceUpdatedAt) {
    this.sourceUpdatedAt = sourceUpdatedAt;
  }

  public String getLoadType() {
    return loadType;
  }

  public void setLoadType(String loadType) {
    this.loadType = loadType;
  }

  public String getSourceFile() {
    return sourceFile;
  }

  public void setSourceFile(String sourceFile) {
    this.sourceFile = sourceFile;
  }

  public String getIngestionTs() {
    return ingestionTs;
  }

  public void setIngestionTs(String ingestionTs) {
    this.ingestionTs = ingestionTs;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof CatalogProductRecord that)) return false;
    return isActive == that.isActive
        && Objects.equals(productId, that.productId)
        && Objects.equals(ean, that.ean)
        && Objects.equals(name, that.name)
        && Objects.equals(brand, that.brand)
        && Objects.equals(category, that.category)
        && Objects.equals(specifications, that.specifications)
        && Objects.equals(sourceUpdatedAt, that.sourceUpdatedAt)
        && Objects.equals(loadType, that.loadType)
        && Objects.equals(sourceFile, that.sourceFile);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        productId, ean, name, brand, category, specifications, isActive, sourceUpdatedAt, loadType);
  }
}
