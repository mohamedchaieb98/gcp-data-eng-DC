package com.dataplatform.api.service;

import com.dataplatform.api.dto.ProductDto;
import com.dataplatform.api.repository.ProductRepository;
import java.util.Optional;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;

@Service
public class ProductService {

  private final ProductRepository repository;

  public ProductService(ProductRepository repository) {
    this.repository = repository;
  }

  public Optional<ProductDto> findById(String productId) {
    return repository.findById(productId).map(ProductDto::fromDocument);
  }

  public Optional<ProductDto> findByEan(String ean) {
    return repository.findByEan(ean).map(ProductDto::fromDocument);
  }

  public Page<ProductDto> search(String brand, String category, Pageable pageable) {
    if (brand != null && !brand.isBlank() && category != null && !category.isBlank()) {
      return repository.findByBrandAndCategory(brand, category, pageable).map(ProductDto::fromDocument);
    }
    if (brand != null && !brand.isBlank()) {
      return repository.findByBrand(brand, pageable).map(ProductDto::fromDocument);
    }
    return repository.findAll(pageable).map(ProductDto::fromDocument);
  }
}
