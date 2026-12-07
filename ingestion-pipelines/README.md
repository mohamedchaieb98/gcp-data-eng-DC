# Ingestion pipelines (Java / Apache Beam)

```text
common/        shared validation, error handling, dead-letter helpers
product/       catalog (files), pricing (API), e-commerce (Pub/Sub) pipelines
customer/      customer pipelines
propagation/   core changes to Pub/Sub and MongoDB
```

Maven project and Beam dependencies are added in step 4.
Tests use JUnit 5, Mockito and Beam TestPipeline.
