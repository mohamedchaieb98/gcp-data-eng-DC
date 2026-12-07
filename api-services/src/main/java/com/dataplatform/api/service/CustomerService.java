package com.dataplatform.api.service;

import com.dataplatform.api.dto.CreateCustomerRequest;
import com.dataplatform.api.dto.CustomerDto;
import com.dataplatform.api.model.CustomerDocument;
import com.dataplatform.api.repository.CustomerRepository;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Service;

@Service
public class CustomerService {

  private final CustomerRepository repository;
  private final CustomerEventPublisher eventPublisher;

  public CustomerService(
      CustomerRepository repository, CustomerEventPublisher eventPublisher) {
    this.repository = repository;
    this.eventPublisher = eventPublisher;
  }

  public Optional<CustomerDto> findById(String customerId) {
    return repository.findById(customerId).map(CustomerDto::fromDocument);
  }

  public Optional<CustomerDto> findByEmail(String email) {
    String normalized = email.trim().toLowerCase();
    return repository.findByEmail(normalized).map(CustomerDto::fromDocument);
  }

  public CustomerDto createCustomer(CreateCustomerRequest request) {
    String normalizedEmail = request.email().trim().toLowerCase();
    if (repository.findByEmail(normalizedEmail).isPresent()) {
      throw new IllegalStateException("Customer already exists for email: " + normalizedEmail);
    }

    String now = Instant.now().toString();
    String customerId =
        String.format("CUS-%06d", ThreadLocalRandom.current().nextInt(100000, 999999));
    String webAccountId = "WEB-ACC-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();

    CustomerDocument doc =
        new CustomerDocument(
            customerId,
            request.firstName().trim(),
            request.lastName().trim(),
            normalizedEmail,
            request.phone(),
            request.address(),
            webAccountId,
            now,
            "ACTIVE",
            request.webPreferences(),
            true,
            now);

    CustomerDocument saved = repository.save(doc);
    eventPublisher.publishAccountCreated(saved);
    return CustomerDto.fromDocument(saved);
  }
}
