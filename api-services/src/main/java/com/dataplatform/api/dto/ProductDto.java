package com.dataplatform.api.dto;

import com.dataplatform.api.model.ProductDocument;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;
import java.util.Map;

/** External REST representation matching docs/contracts/product-api-dto.schema.json. */
public record ProductDto(
    @JsonProperty("product_id") String productId,
    String ean,
    String name,
    String brand,
    String category,
    Map<String, Object> specifications,
    @JsonProperty("current_price") BigDecimal currentPrice,
    String currency,
    String availability,
    @JsonProperty("is_active") boolean isActive,
    @JsonProperty("updated_at") String updatedAt) {

  public static ProductDto fromDocument(ProductDocument doc) {
    BigDecimal price =
        doc.getCurrentPrice() != null ? doc.getCurrentPrice().getAmount() : null;
    String currency =
        doc.getCurrentPrice() != null ? doc.getCurrentPrice().getCurrency() : null;
    return new ProductDto(
        doc.getProductId(),
        doc.getEan(),
        doc.getName(),
        doc.getBrand(),
        doc.getCategory(),
        doc.getSpecifications(),
        price,
        currency,
        doc.getAvailability(),
        doc.isActive(),
        doc.getUpdatedAt());
  }
}
