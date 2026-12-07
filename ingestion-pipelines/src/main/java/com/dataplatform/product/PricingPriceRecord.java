package com.dataplatform.product;

import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.util.Objects;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/** Validated pricing record mapped for BigQuery raw.pricing_price. */
@DefaultCoder(AvroCoder.class)
public class PricingPriceRecord implements Serializable {

  private String productId;
  private String price;
  private String currency;
  private String validFrom;
  @Nullable private String validTo;
  @Nullable private String sourceFile;
  private String ingestionTs;

  public PricingPriceRecord() {}

  public PricingPriceRecord(
      String productId,
      String price,
      String currency,
      String validFrom,
      String validTo,
      String sourceFile,
      String ingestionTs) {
    this.productId = productId;
    this.price = price;
    this.currency = currency;
    this.validFrom = validFrom;
    this.validTo = validTo;
    this.sourceFile = sourceFile;
    this.ingestionTs = ingestionTs;
  }

  public TableRow toTableRow() {
    TableRow row = new TableRow();
    row.set("product_id", productId);
    row.set("price", price);
    row.set("currency", currency);
    row.set("valid_from", validFrom);
    row.set("valid_to", validTo);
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

  public String getPrice() {
    return price;
  }

  public void setPrice(String price) {
    this.price = price;
  }

  public String getCurrency() {
    return currency;
  }

  public void setCurrency(String currency) {
    this.currency = currency;
  }

  public String getValidFrom() {
    return validFrom;
  }

  public void setValidFrom(String validFrom) {
    this.validFrom = validFrom;
  }

  public String getValidTo() {
    return validTo;
  }

  public void setValidTo(String validTo) {
    this.validTo = validTo;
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
    if (!(o instanceof PricingPriceRecord that)) return false;
    return Objects.equals(productId, that.productId)
        && Objects.equals(price, that.price)
        && Objects.equals(currency, that.currency)
        && Objects.equals(validFrom, that.validFrom)
        && Objects.equals(validTo, that.validTo);
  }

  @Override
  public int hashCode() {
    return Objects.hash(productId, price, currency, validFrom, validTo);
  }
}
