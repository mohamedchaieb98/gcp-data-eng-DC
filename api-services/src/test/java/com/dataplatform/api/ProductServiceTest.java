package com.dataplatform.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import com.dataplatform.api.dto.ProductDto;
import com.dataplatform.api.model.ProductDocument;
import com.dataplatform.api.repository.ProductRepository;
import com.dataplatform.api.service.ProductService;
import java.math.BigDecimal;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ProductServiceTest {

  @Mock private ProductRepository repository;
  @InjectMocks private ProductService service;

  @Test
  void mapsMongoDocumentToDto() {
    ProductDocument doc =
        new ProductDocument(
            "PRD-004821",
            "8806095123456",
            "Samsung QLED TV 55\" Q70D 4K",
            "Samsung",
            "TV",
            Map.of("screen_size_in", 55),
            new ProductDocument.CurrentPrice(new BigDecimal("699.00"), "EUR"),
            "IN_STOCK",
            true,
            "2024-11-05T02:25:00Z");

    when(repository.findById("PRD-004821")).thenReturn(Optional.of(doc));

    Optional<ProductDto> dto = service.findById("PRD-004821");
    assertTrue(dto.isPresent());
    assertEquals("8806095123456", dto.get().ean());
    assertEquals(new BigDecimal("699.00"), dto.get().currentPrice());
  }
}
