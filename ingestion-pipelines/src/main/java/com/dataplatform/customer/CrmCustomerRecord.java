package com.dataplatform.customer;

import com.google.api.services.bigquery.model.TableRow;
import java.io.Serializable;
import java.util.Objects;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/** Validated CRM customer record mapped for BigQuery raw.crm_customer. */
@DefaultCoder(AvroCoder.class)
public class CrmCustomerRecord implements Serializable {

  private String customerId;
  private String firstName;
  private String lastName;
  private String email;
  @Nullable private String phone;
  @Nullable private String address;
  private boolean isActive;
  private String sourceUpdatedAt;
  private String loadType;
  @Nullable private String sourceFile;
  private String ingestionTs;

  public CrmCustomerRecord() {}

  public CrmCustomerRecord(
      String customerId,
      String firstName,
      String lastName,
      String email,
      String phone,
      String address,
      boolean isActive,
      String sourceUpdatedAt,
      String loadType,
      String sourceFile,
      String ingestionTs) {
    this.customerId = customerId;
    this.firstName = firstName;
    this.lastName = lastName;
    this.email = email;
    this.phone = phone;
    this.address = address;
    this.isActive = isActive;
    this.sourceUpdatedAt = sourceUpdatedAt;
    this.loadType = loadType;
    this.sourceFile = sourceFile;
    this.ingestionTs = ingestionTs;
  }

  public TableRow toTableRow() {
    TableRow row = new TableRow();
    row.set("customer_id", customerId);
    row.set("first_name", firstName);
    row.set("last_name", lastName);
    row.set("email", email);
    row.set("phone", phone);
    row.set("address", address);
    row.set("is_active", isActive);
    row.set("source_updated_at", sourceUpdatedAt);
    row.set("load_type", loadType);
    row.set("source_file", sourceFile);
    row.set("ingestion_ts", ingestionTs);
    return row;
  }

  public String getCustomerId() {
    return customerId;
  }

  public String getFirstName() {
    return firstName;
  }

  public String getLastName() {
    return lastName;
  }

  public String getEmail() {
    return email;
  }

  public String getPhone() {
    return phone;
  }

  public String getAddress() {
    return address;
  }

  public boolean isActive() {
    return isActive;
  }

  public String getSourceUpdatedAt() {
    return sourceUpdatedAt;
  }

  public String getLoadType() {
    return loadType;
  }

  public String getSourceFile() {
    return sourceFile;
  }

  public String getIngestionTs() {
    return ingestionTs;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof CrmCustomerRecord that)) return false;
    return isActive == that.isActive
        && Objects.equals(customerId, that.customerId)
        && Objects.equals(firstName, that.firstName)
        && Objects.equals(lastName, that.lastName)
        && Objects.equals(email, that.email)
        && Objects.equals(phone, that.phone)
        && Objects.equals(address, that.address)
        && Objects.equals(loadType, that.loadType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(customerId, firstName, lastName, email, isActive, loadType);
  }
}
