# Technical Specification: Product Propagation & REST API (Core -> MongoDB / Pub/Sub -> Cloud Run)

1. **Context and objective:** Propagate canonical product updates to downstream consumers via Pub/Sub events and expose low-latency REST endpoints backed by MongoDB.
2. **Source and target:**
   - Source: BigQuery `datamart.product_catalog` / `core.product` + `core.product_price` (rows with `updated_at > last_run_ts`)
   - Target: MongoDB `products` collection (`_id = product_id`) and Pub/Sub topic `product-updated-events-<env>`
   - API: Spring Boot on Cloud Run (`GET /v1/products/{productId}`, `GET /v1/products?ean=...`, `GET /v1/products?brand=...&category=...`)
3. **Interface contract:** See [product-updated-event.schema.json](../contracts/product-updated-event.schema.json) and [product-api-dto.schema.json](../contracts/product-api-dto.schema.json).
4. **Data mapping table:** Direct 1:1 mapping from `datamart.product_catalog` to MongoDB document and `PRODUCT_UPDATED` payload; `specifications` parsed to nested JSON object.
5. **Load type and merge key:** Incremental upsert on `_id = product_id` (idempotent).
6. **Business and quality rules:** Only valid `core` products (post-Dataform assertions) are propagated.
7. **Error handling and replay:** Propagation watermarks allow safe rerun; API returns `400`, `401/403`, `404` consistently via `@ControllerAdvice`.
8. **Security and personal data:** Cloud Run requires IAM (`roles/run.invoker`); MongoDB URI stored in Secret Manager (`mongodb-uri-<env>`).
9. **Non-functional requirements:** Millisecond API latency; MongoDB indexes on `_id`, `ean`, and `(brand, category)`.
10. **Test plan:** JUnit 5 + Mockito + `@WebMvcTest` (`MockMvc`) + propagation pipeline unit tests.
11. **Deployment and monitoring:** Docker image in Artifact Registry deployed to Cloud Run via GitHub Actions; Actuator `/actuator/health`.
12. **Open questions:** None.
