package com.dataplatform.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.dataplatform.api.controller.ProductController;
import com.dataplatform.api.dto.ProductDto;
import com.dataplatform.api.service.ProductService;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.PageImpl;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(ProductController.class)
class ProductControllerTest {

  @Autowired private MockMvc mockMvc;
  @MockBean private ProductService productService;

  private ProductDto sampleProduct() {
    return new ProductDto(
        "PRD-004821",
        "8806095123456",
        "Samsung QLED TV 55\" Q70D 4K",
        "Samsung",
        "TV",
        Map.of("screen_size_in", 55, "panel", "QLED"),
        new BigDecimal("699.00"),
        "EUR",
        "IN_STOCK",
        true,
        "2024-11-05T02:25:00Z");
  }

  @Test
  void getByIdReturns200WhenFound() throws Exception {
    when(productService.findById("PRD-004821")).thenReturn(Optional.of(sampleProduct()));

    mockMvc
        .perform(get("/v1/products/PRD-004821"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.product_id").value("PRD-004821"))
        .andExpect(jsonPath("$.ean").value("8806095123456"))
        .andExpect(jsonPath("$.current_price").value(699.00))
        .andExpect(jsonPath("$.is_active").value(true));
  }

  @Test
  void getByIdReturns404WhenMissing() throws Exception {
    when(productService.findById("PRD-999999")).thenReturn(Optional.empty());

    mockMvc.perform(get("/v1/products/PRD-999999")).andExpect(status().isNotFound());
  }

  @Test
  void getByEanReturns200AndRejectsInvalidEanWith400() throws Exception {
    when(productService.findByEan("8806095123456")).thenReturn(Optional.of(sampleProduct()));

    mockMvc
        .perform(get("/v1/products").param("ean", "8806095123456"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.product_id").value("PRD-004821"));

    mockMvc
        .perform(get("/v1/products").param("ean", "invalid"))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.status").value(400));
  }

  @Test
  void listByBrandAndCategoryReturnsPagedResults() throws Exception {
    when(productService.search(eq("Samsung"), eq("TV"), any()))
        .thenReturn(new PageImpl<>(List.of(sampleProduct())));

    mockMvc
        .perform(get("/v1/products").param("brand", "Samsung").param("category", "TV"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.content[0].product_id").value("PRD-004821"));
  }
}
