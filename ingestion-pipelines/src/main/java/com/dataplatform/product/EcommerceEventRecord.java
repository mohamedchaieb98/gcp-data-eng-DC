package com.dataplatform.product;

import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.util.Objects;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/** Validated e-commerce event mapped for BigQuery raw.ecommerce_product. */
@DefaultCoder(AvroCoder.class)
public class EcommerceEventRecord implements Serializable {

  private String eventId;
  private String eventType;
  private String eventVersion;
  private String eventTimestamp;
  @Nullable private String source;
  private String webProductId;
  private String ean;
  private String availability;
  private boolean promotionFlag;
  @Nullable private String webDescription;
  private String ingestionTs;

  public EcommerceEventRecord() {}

  public EcommerceEventRecord(
      String eventId,
      String eventType,
      String eventVersion,
      String eventTimestamp,
      String source,
      String webProductId,
      String ean,
      String availability,
      boolean promotionFlag,
      String webDescription,
      String ingestionTs) {
    this.eventId = eventId;
    this.eventType = eventType;
    this.eventVersion = eventVersion;
    this.eventTimestamp = eventTimestamp;
    this.source = source;
    this.webProductId = webProductId;
    this.ean = ean;
    this.availability = availability;
    this.promotionFlag = promotionFlag;
    this.webDescription = webDescription;
    this.ingestionTs = ingestionTs;
  }

  public TableRow toTableRow() {
    TableRow row = new TableRow();
    row.set("event_id", eventId);
    row.set("event_type", eventType);
    row.set("event_version", eventVersion);
    row.set("event_timestamp", eventTimestamp);
    row.set("source", source);
    row.set("web_product_id", webProductId);
    row.set("ean", ean);
    row.set("availability", availability);
    row.set("promotion_flag", promotionFlag);
    row.set("web_description", webDescription);
    row.set("ingestion_ts", ingestionTs);
    return row;
  }

  public String getEventId() {
    return eventId;
  }

  public void setEventId(String eventId) {
    this.eventId = eventId;
  }

  public String getEventType() {
    return eventType;
  }

  public void setEventType(String eventType) {
    this.eventType = eventType;
  }

  public String getEventVersion() {
    return eventVersion;
  }

  public void setEventVersion(String eventVersion) {
    this.eventVersion = eventVersion;
  }

  public String getEventTimestamp() {
    return eventTimestamp;
  }

  public void setEventTimestamp(String eventTimestamp) {
    this.eventTimestamp = eventTimestamp;
  }

  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  public String getWebProductId() {
    return webProductId;
  }

  public void setWebProductId(String webProductId) {
    this.webProductId = webProductId;
  }

  public String getEan() {
    return ean;
  }

  public void setEan(String ean) {
    this.ean = ean;
  }

  public String getAvailability() {
    return availability;
  }

  public void setAvailability(String availability) {
    this.availability = availability;
  }

  public boolean isPromotionFlag() {
    return promotionFlag;
  }

  public void setPromotionFlag(boolean promotionFlag) {
    this.promotionFlag = promotionFlag;
  }

  public String getWebDescription() {
    return webDescription;
  }

  public void setWebDescription(String webDescription) {
    this.webDescription = webDescription;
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
    if (!(o instanceof EcommerceEventRecord that)) return false;
    return promotionFlag == that.promotionFlag
        && Objects.equals(eventId, that.eventId)
        && Objects.equals(eventType, that.eventType)
        && Objects.equals(eventVersion, that.eventVersion)
        && Objects.equals(eventTimestamp, that.eventTimestamp)
        && Objects.equals(webProductId, that.webProductId)
        && Objects.equals(ean, that.ean)
        && Objects.equals(availability, that.availability);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        eventId, eventType, eventVersion, eventTimestamp, webProductId, ean, availability);
  }
}
