package com.dataplatform.api.model;

import java.util.Map;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

/** MongoDB customer document synced from core.customer and transactional API writes. */
@Document(collection = "customers")
public class CustomerDocument {

  @Id private String customerId;

  @Field("first_name")
  private String firstName;

  @Field("last_name")
  private String lastName;

  @Indexed(unique = true)
  private String email;

  private String phone;
  private String address;

  @Field("web_account_id")
  private String webAccountId;

  @Field("account_created_at")
  private String accountCreatedAt;

  @Field("account_status")
  private String accountStatus;

  @Field("web_preferences")
  private Map<String, Object> webPreferences;

  @Field("is_active")
  private boolean active;

  @Field("updated_at")
  private String updatedAt;

  public CustomerDocument() {}

  public CustomerDocument(
      String customerId,
      String firstName,
      String lastName,
      String email,
      String phone,
      String address,
      String webAccountId,
      String accountCreatedAt,
      String accountStatus,
      Map<String, Object> webPreferences,
      boolean active,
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
    this.webPreferences = webPreferences;
    this.active = active;
    this.updatedAt = updatedAt;
  }

  public String getCustomerId() {
    return customerId;
  }

  public void setCustomerId(String customerId) {
    this.customerId = customerId;
  }

  public String getFirstName() {
    return firstName;
  }

  public void setFirstName(String firstName) {
    this.firstName = firstName;
  }

  public String getLastName() {
    return lastName;
  }

  public void setLastName(String lastName) {
    this.lastName = lastName;
  }

  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  public String getPhone() {
    return phone;
  }

  public void setPhone(String phone) {
    this.phone = phone;
  }

  public String getAddress() {
    return address;
  }

  public void setAddress(String address) {
    this.address = address;
  }

  public String getWebAccountId() {
    return webAccountId;
  }

  public void setWebAccountId(String webAccountId) {
    this.webAccountId = webAccountId;
  }

  public String getAccountCreatedAt() {
    return accountCreatedAt;
  }

  public void setAccountCreatedAt(String accountCreatedAt) {
    this.accountCreatedAt = accountCreatedAt;
  }

  public String getAccountStatus() {
    return accountStatus;
  }

  public void setAccountStatus(String accountStatus) {
    this.accountStatus = accountStatus;
  }

  public Map<String, Object> getWebPreferences() {
    return webPreferences;
  }

  public void setWebPreferences(Map<String, Object> webPreferences) {
    this.webPreferences = webPreferences;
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
