package com.dataplatform.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.dataplatform.api.dto.CreateCustomerRequest;
import com.dataplatform.api.dto.CustomerDto;
import com.dataplatform.api.model.CustomerDocument;
import com.dataplatform.api.repository.CustomerRepository;
import com.dataplatform.api.service.CustomerEventPublisher;
import com.dataplatform.api.service.CustomerService;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class CustomerServiceTest {

  @Mock private CustomerRepository repository;
  @Mock private CustomerEventPublisher eventPublisher;
  @InjectMocks private CustomerService service;

  @Test
  void createsCustomerInMongoAndPublishesEvent() {
    when(repository.findByEmail("camille.martin@example.com")).thenReturn(Optional.empty());
    when(repository.save(any(CustomerDocument.class))).thenAnswer(inv -> inv.getArgument(0));

    CustomerDto dto =
        service.createCustomer(
            new CreateCustomerRequest(
                "Camille",
                "Martin",
                "  Camille.Martin@EXAMPLE.COM ",
                "+33600000001",
                "10 Rue de Rivoli, Paris",
                Map.of("newsletter", true)));

    assertEquals("camille.martin@example.com", dto.email());
    assertEquals("ACTIVE", dto.accountStatus());
    verify(repository).save(any(CustomerDocument.class));
    verify(eventPublisher).publishAccountCreated(any(CustomerDocument.class));
  }

  @Test
  void rejectsDuplicateEmailOnCreate() {
    CustomerDocument existing = new CustomerDocument();
    existing.setCustomerId("CUS-000001");
    existing.setEmail("camille.martin@example.com");
    when(repository.findByEmail("camille.martin@example.com")).thenReturn(Optional.of(existing));

    assertThrows(
        IllegalStateException.class,
        () ->
            service.createCustomer(
                new CreateCustomerRequest(
                    "Camille", "Martin", "camille.martin@example.com", null, null, null)));
  }
}
