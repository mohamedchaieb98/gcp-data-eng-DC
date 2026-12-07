# Technical Specification: Pricing API Ingestion (Pricing -> Core)

1. **Context and objective:** Ingest official selling prices from the Pricing REST API so `core.product_price` is the sole authority for prices across BI and operational consumers.
2. **Source and target:**
   - Source: `GET /prices?updated_since=<ISO8601>&page=<n>&page_size=1000` (API key from Secret Manager)
   - Target: BigQuery `raw.pricing_price` -> Dataform `core.product_price`
3. **Interface contract:** See [pricing-api-response.schema.json](../contracts/pricing-api-response.schema.json). Daily + intraday runs.
4. **Data mapping table:**
   | Source field | Core field | Rule |
   | --- | --- | --- |
   | `product_id` | `core.product_price.product_id` | Required, pattern `^PRD-[0-9]{6,}$` |
   | `price` | `core.product_price.price` | Required, `price > 0` |
   | `currency` | `core.product_price.currency` | Allowed: `EUR`, `USD`, `GBP` |
   | `valid_from` | `core.product_price.valid_from` | Valid ISO date `YYYY-MM-DD` |
   | `valid_to` | `core.product_price.valid_to` | Optional ISO date or null |
5. **Load type and merge key:** Incremental delta using `updated_since`; `MERGE` on `(product_id, valid_from)` preserving full price history.
6. **Business and quality rules:** Current price = row with latest `valid_from <= CURRENT_DATE()` where `valid_to IS NULL OR valid_to >= CURRENT_DATE()`. Price for unknown `product_id` flagged in assertions/ops.
7. **Error handling and replay:** Retry with exponential backoff on 5xx and timeouts; fail fast on 4xx; invalid rows written to `ops.rejected_records`.
8. **Security and personal data:** API key stored in Secret Manager (`pricing-api-key-<env>`), accessed only by `sa-df-ingest`.
9. **Non-functional requirements:** ~15k price updates/day (~20 API pages), <5 min run time.
10. **Test plan:** Mock HTTP pagination, 5xx retry, 4xx abort, and invalid price (`<= 0`) unit tests.
11. **Deployment and monitoring:** Flex Template + Composer schedule; alert on job failure.
12. **Open questions:** None.
