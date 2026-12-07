# Technical Specification: E-commerce Product Events (Pub/Sub -> Core)

1. **Context and objective:** Stream product availability, web descriptions, and promotion flags from the e-commerce site while ignoring e-commerce prices in `core`.
2. **Source and target:**
   - Source: Pub/Sub subscription `ecommerce-product-events-sub-<env>`
   - Target: BigQuery `raw.ecommerce_product` -> Dataform `core.product` (matched via `ean`)
3. **Interface contract:** See [ecommerce-product-event.schema.json](../contracts/ecommerce-product-event.schema.json). Continuous streaming (~500k events/day, peaks ~100/sec).
4. **Data mapping table:**
   | Source field | Core field | Rule |
   | --- | --- | --- |
   | `event_id` | `raw.ecommerce_product.event_id` | Deduplication ID (`withIdAttribute`) |
   | `event_timestamp` | `core.product.ecommerce_updated_at` | UTC ISO 8601; apply only if newer |
   | `payload.ean` | `core.product.ean` | Match key to official `product_id` |
   | `payload.availability` | `core.product.availability` | `IN_STOCK`, `OUT_OF_STOCK`, `PREORDER` |
   | `payload.promotion_flag` | `core.product.promotion_flag` | Boolean |
   | `payload.web_description` | `core.product.web_description` | Optional string |
5. **Load type and merge key:** Streaming append to `raw.ecommerce_product` (Storage Write API); 15-min Dataform incremental `MERGE` into `core.product` matched on `ean`.
6. **Business and quality rules:** Dedup on `event_id`; ignore late events older than stored `ecommerce_updated_at`; unmatched EANs flagged in assertions/ops.
7. **Error handling and replay:** Multi-output `DoFn` routes invalid payloads to `ecommerce-product-events-dlq-<env>` and `ops.rejected_records`; subscription DLQ after 5 delivery failures; 7-day retention for seek replay.
8. **Security and personal data:** No PII; `sa-df-ingest` has subscription subscriber + DLQ publisher.
9. **Non-functional requirements:** Seconds latency to `raw`, <=15 min to `core`.
10. **Test plan:** `TestStream` unit tests for valid, invalid, duplicate, and late events.
11. **Deployment and monitoring:** Dataflow Flex Template streaming job; alert on `oldest_unacked_message_age` and DLQ count.
12. **Open questions:** None.
