package com.dataplatform.api.repository;

import com.dataplatform.api.model.ProductDocument;
import java.util.Optional;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface ProductRepository extends MongoRepository<ProductDocument, String> {

  Optional<ProductDocument> findByEan(String ean);

  Page<ProductDocument> findByBrandAndCategory(String brand, String category, Pageable pageable);

  Page<ProductDocument> findByBrand(String brand, Pageable pageable);
}
