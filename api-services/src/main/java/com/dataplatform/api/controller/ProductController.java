package com.dataplatform.api.controller;

import com.dataplatform.api.dto.ProductDto;
import com.dataplatform.api.service.ProductService;
import java.util.regex.Pattern;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/products")
public class ProductController {

  private static final Pattern EAN_13 = Pattern.compile("^[0-9]{13}$");

  private final ProductService service;

  public ProductController(ProductService service) {
    this.service = service;
  }

  @GetMapping("/{productId}")
  public ResponseEntity<ProductDto> getById(@PathVariable String productId) {
    if (productId == null || productId.isBlank()) {
      throw new IllegalArgumentException("productId must not be blank");
    }
    return service
        .findById(productId)
        .map(ResponseEntity::ok)
        .orElse(ResponseEntity.notFound().build());
  }

  @GetMapping(params = "ean")
  public ResponseEntity<ProductDto> getByEan(@RequestParam String ean) {
    if (!EAN_13.matcher(ean).matches()) {
      throw new IllegalArgumentException("ean must be a 13-digit numeric string");
    }
    return service
        .findByEan(ean)
        .map(ResponseEntity::ok)
        .orElse(ResponseEntity.notFound().build());
  }

  @GetMapping
  public ResponseEntity<Page<ProductDto>> list(
      @RequestParam(required = false) String brand,
      @RequestParam(required = false) String category,
      @RequestParam(defaultValue = "0") int page,
      @RequestParam(defaultValue = "20") int size) {
    if (page < 0 || size < 1 || size > 100) {
      throw new IllegalArgumentException("page must be >= 0 and size must be between 1 and 100");
    }
    return ResponseEntity.ok(service.search(brand, category, PageRequest.of(page, size)));
  }
}
