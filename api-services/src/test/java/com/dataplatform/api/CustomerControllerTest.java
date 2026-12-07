package com.dataplatform.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.dataplatform.api.controller.CustomerController;
import com.dataplatform.api.dto.CustomerDto;
import com.dataplatform.api.service.CustomerService;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(CustomerController.class)
class CustomerControllerTest {

  @Autowired private MockMvc mockMvc;
  @MockBean private CustomerService customerService;

  private CustomerDto sampleCustomer() {
    return new CustomerDto(
        "CUS-000001",
        "Camille",
        "Martin",
        "camille.martin@example.com",
        "+33600000001",
        "10 Rue de Rivoli, Paris",
        "WEB-ACC-000001",
        "2024-11-01T10:00:00Z",
        "ACTIVE",
        Map.of("newsletter", true),
        true,
        "2024-11-05T15:05:00Z");
  }

  @Test
  void getByIdReturns200And404WhenMissing() throws Exception {
    when(customerService.findById("CUS-000001")).thenReturn(Optional.of(sampleCustomer()));
    when(customerService.findById("CUS-999999")).thenReturn(Optional.empty());

    mockMvc
        .perform(get("/v1/customers/CUS-000001"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.customer_id").value("CUS-000001"))
        .andExpect(jsonPath("$.email").value("camille.martin@example.com"));

    mockMvc.perform(get("/v1/customers/CUS-999999")).andExpect(status().isNotFound());
  }

  @Test
  void getByEmailNormalizesAndRejectsInvalidEmail() throws Exception {
    when(customerService.findByEmail("camille.martin@example.com"))
        .thenReturn(Optional.of(sampleCustomer()));

    mockMvc
        .perform(get("/v1/customers").param("email", "  Camille.Martin@EXAMPLE.COM "))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.customer_id").value("CUS-000001"));

    mockMvc
        .perform(get("/v1/customers").param("email", "bad-email"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.status").value(400));
  }

  @Test
  void postCustomerReturns201CreatedAndRejectsInvalidPayload() throws Exception {
    when(customerService.createCustomer(any())).thenReturn(sampleCustomer());

    mockMvc
        .perform(
            post("/v1/customers")
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    """
                    {
                      "first_name": "Camille",
                      "last_name": "Martin",
                      "email": "camille.martin@example.com",
                      "phone": "+33600000001",
                      "address": "10 Rue de Rivoli, Paris",
                      "web_preferences": {"newsletter": true}
                    }
                    """))
        .andExpect(status().isCreated())
        .andExpect(header().string("Location", "/v1/customers/CUS-000001"))
        .andExpect(jsonPath("$.customer_id").value("CUS-000001"));

    mockMvc
        .perform(
            post("/v1/customers")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"first_name\":\"\",\"last_name\":\"Martin\",\"email\":\"not-email\"}"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.status").value(400));
  }
}
