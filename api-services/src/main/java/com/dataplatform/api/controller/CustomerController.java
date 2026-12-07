package com.dataplatform.api.controller;

import com.dataplatform.api.dto.CreateCustomerRequest;
import com.dataplatform.api.dto.CustomerDto;
import com.dataplatform.api.service.CustomerService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.regex.Pattern;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/customers")
public class CustomerController {

  private static final Pattern EMAIL_PATTERN =
      Pattern.compile("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$");

  private final CustomerService service;

  public CustomerController(CustomerService service) {
    this.service = service;
  }

  @GetMapping("/{customerId}")
  public ResponseEntity<CustomerDto> getById(@PathVariable String customerId) {
    if (customerId == null || customerId.isBlank()) {
      throw new IllegalArgumentException("customerId must not be blank");
    }
    return service
        .findById(customerId)
        .map(ResponseEntity::ok)
        .orElse(ResponseEntity.notFound().build());
  }

  @GetMapping(params = "email")
  public ResponseEntity<CustomerDto> getByEmail(@RequestParam String email) {
    String normalized = email == null ? "" : email.trim().toLowerCase();
    if (!EMAIL_PATTERN.matcher(normalized).matches()) {
      throw new IllegalArgumentException("email must be a valid email address");
    }
    return service
        .findByEmail(normalized)
        .map(ResponseEntity::ok)
        .orElse(ResponseEntity.notFound().build());
  }

  @PostMapping
  public ResponseEntity<CustomerDto> create(@Valid @RequestBody CreateCustomerRequest request) {
    CustomerDto created = service.createCustomer(request);
    return ResponseEntity.created(URI.create("/v1/customers/" + created.customerId()))
        .body(created);
  }
}
