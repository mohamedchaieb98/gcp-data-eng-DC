package com.dataplatform.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import java.util.Map;

/** Request payload for transactional customer account creation (POST /v1/customers). */
public record CreateCustomerRequest(
    @JsonProperty("first_name") @NotBlank String firstName,
    @JsonProperty("last_name") @NotBlank String lastName,
    @NotBlank @Email String email,
    String phone,
    String address,
    @JsonProperty("web_preferences") Map<String, Object> webPreferences) {}
