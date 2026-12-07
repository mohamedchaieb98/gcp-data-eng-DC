package com.dataplatform.customer;

import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.util.Objects;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/** Validated e-commerce customer event mapped for BigQuery raw.ecommerce_customer. */
@DefaultCoder(AvroCoder.class)
public class EcommerceCustomerEventRecord implements Serializable {

  private String eventId;
  private String eventType;
  private String eventVersion;
  private String eventTimestamp;
  @Nullable private String source;
  private String webAccountId;
  private String email;
  @Nullable private String accountCreatedAt;
  private String accountStatus;
  @Nullable private String webPreferences;
  private String ingestionTs;

  public EcommerceCustomerEventRecord() {}

  public EcommerceCustomerEventRecord(
      String eventId,
      String eventType,
      String eventVersion,
      String eventTimestamp,
      String source,
      String webAccountId,
      String email,
      String accountCreatedAt,
      String accountStatus,
      String webPreferences,
      String ingestionTs) {
    this.eventId = eventId;
    this.eventType = eventType;
    this.eventVersion = eventVersion;
    this.eventTimestamp = eventTimestamp;
    this.source = source;
    this.webAccountId = webAccountId;
    this.email = email;
    this.accountCreatedAt = accountCreatedAt;
    this.accountStatus = accountStatus;
    this.webPreferences = webPreferences;
    this.ingestionTs = ingestionTs;
  }

  public TableRow toTableRow() {
    TableRow row = new TableRow();
    row.set("event_id", eventId);
    row.set("event_type", eventType);
    row.set("event_version", eventVersion);
    row.set("event_timestamp", eventTimestamp);
    row.set("source", source);
    row.set("web_account_id", webAccountId);
    row.set("email", email);
    row.set("account_created_at", accountCreatedAt);
    row.set("account_status", accountStatus);
    row.set("web_preferences", webPreferences);
    row.set("ingestion_ts", ingestionTs);
    return row;
  }

  public String getEventId() {
    return eventId;
  }

  public String getEventType() {
    return eventType;
  }

  public String getEventVersion() {
    return eventVersion;
  }

  public String getEventTimestamp() {
    return eventTimestamp;
  }

  public String getSource() {
    return source;
  }

  public String getWebAccountId() {
    return webAccountId;
  }

  public String getEmail() {
    return email;
  }

  public String getAccountCreatedAt() {
    return accountCreatedAt;
  }

  public String getAccountStatus() {
    return accountStatus;
  }

  public String getWebPreferences() {
    return webPreferences;
  }

  public String getIngestionTs() {
    return ingestionTs;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof EcommerceCustomerEventRecord that)) return false;
    return Objects.equals(eventId, that.eventId)
        && Objects.equals(eventType, that.eventType)
        && Objects.equals(webAccountId, that.webAccountId)
        && Objects.equals(email, that.email)
        && Objects.equals(accountStatus, that.accountStatus);
  }

  @Override
  public int hashCode() {
    return Objects.hash(eventId, eventType, webAccountId, email, accountStatus);
  }
}
