package com.dataplatform.api.dto;

import com.dataplatform.api.model.CustomerDocument;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

/** External REST representation matching docs/contracts/customer-api-dto.schema.json. */
public record CustomerDto(
    @JsonProperty("customer_id") String customerId,
    @JsonProperty("first_name") String firstName,
    @JsonProperty("last_name") String lastName,
    String email,
    String phone,
    String address,
    @JsonProperty("web_account_id") String webAccountId,
    @JsonProperty("account_created_at") String accountCreatedAt,
    @JsonProperty("account_status") String accountStatus,
    @JsonProperty("web_preferences") Map<String, Object> webPreferences,
    @JsonProperty("is_active") boolean isActive,
    @JsonProperty("updated_at") String updatedAt) {

  public static CustomerDto fromDocument(CustomerDocument doc) {
    return new CustomerDto(
        doc.getCustomerId(),
        doc.getFirstName(),
        doc.getLastName(),
        doc.getEmail(),
        doc.getPhone(),
        doc.getAddress(),
        doc.getWebAccountId(),
        doc.getAccountCreatedAt(),
        doc.getAccountStatus(),
        doc.getWebPreferences(),
        doc.isActive(),
        doc.getUpdatedAt());
  }
}
