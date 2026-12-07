# Technical Specification: Customer Ingestion, Core Model, Masking & API

1. **Context and objective:** Establish a single source of truth (`core.customer`) combining CRM identity/contact data with e-commerce account activity, while masking PII in analytics datamarts and serving low-latency operational reads/writes via Spring Boot + MongoDB.
2. **Sources and targets:**
   - CRM batch: `gs://<env>-dp-landing/customer/crm/<full|delta>/<yyyy>/<mm>/<dd>/*.csv.gz` + `.done` -> `raw.crm_customer` -> `core.customer`
   - E-commerce streaming: Pub/Sub `ecommerce-customer-events-sub-<env>` -> `raw.ecommerce_customer` -> `core.customer`
   - Propagation & API: `core.customer` -> MongoDB `customers` (`_id = customer_id`) & Pub/Sub `customer-updated-events-<env>` + Spring Boot `/v1/customers`
3. **Interface contracts:** See [crm-customer-file.schema.json](../contracts/crm-customer-file.schema.json), [ecommerce-customer-event.schema.json](../contracts/ecommerce-customer-event.schema.json), [customer-updated-event.schema.json](../contracts/customer-updated-event.schema.json), and [customer-api-dto.schema.json](../contracts/customer-api-dto.schema.json).
4. **Data mapping table:**
   | Source field | Core field | Rule |
   | --- | --- | --- |
   | `customer_id` | `core.customer.customer_id` | CRM system of record (`^CUS-[0-9]{6,}$`) |
   | `email` | `core.customer.email` | Normalized `LOWER(TRIM(email))`; matching key for e-commerce |
   | `first_name`, `last_name`, `phone`, `address` | `core.customer.*` | Owned by CRM |
   | `web_account_id`, `account_created_at`, `account_status`, `web_preferences` | `core.customer.*` | Owned by e-commerce; applied only if `event_timestamp` is newer |
5. **Load type and merge key:** CRM daily delta (`MERGE` on `customer_id`), weekly full Sunday 02:00 UTC (soft-delete missing customers); e-commerce streaming append + 15-min Dataform incremental merge matched on normalized `email`.
6. **Business and quality rules:** CRM owns identity & contact details; e-commerce owns web account fields. Assertions verify unique `customer_id`, valid email format, and flag unmatched e-commerce emails in `ops`.
7. **Error handling and replay:** Invalid rows -> `ops.rejected_records` and `ecommerce-customer-events-dlq-<env>`; `.done` row-count mismatch or >20% full-load drop moves delivery to `error/`.
8. **Security and personal data:** `email`, `phone`, and `address` are masked in `datamart.customer_360` (`maskEmail`, `maskPhone`, redacted address); Cloud Run endpoints require IAM (`roles/run.invoker`).
9. **Non-functional requirements:** ~3M CRM customers (~250 MB gzipped full, <15 min), ~30k daily delta (~12 MB).
10. **Test plan:** JUnit 5 + Beam `TestPipeline` / `TestStream` + `@WebMvcTest` + Dataform assertions.
11. **Deployment and monitoring:** Flex Templates + Cloud Run deployed by GitHub Actions.
12. **Open questions:** None.
