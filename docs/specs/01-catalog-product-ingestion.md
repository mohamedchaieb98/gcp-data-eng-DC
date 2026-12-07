# Technical Specification: Product Catalog Ingestion (PIM -> Core)

1. **Context and objective:** Ingest the official product catalog from the PIM Postgres export into the central GCP platform as the system of record for product identity, EAN, name, brand, category, and specifications.
2. **Source and target:**
   - Source: `gs://<env>-dp-landing/catalog/product/<full|delta>/<yyyy>/<mm>/<dd>/*.csv.gz` + `.done` manifest
   - Target: BigQuery `raw.catalog_product` (append-only) -> Dataform `core.product`
3. **Interface contract:** See [catalog-product-file.schema.json](../contracts/catalog-product-file.schema.json) and [catalog-done-manifest.schema.json](../contracts/catalog-done-manifest.schema.json). CSV UTF-8, comma-delimited, header row, gzipped. Daily delta at 02:00 UTC; weekly full Sunday 02:00 UTC; SLA 06:00 UTC.
4. **Data mapping table:**
   | Source field | Core field | Rule |
   | --- | --- | --- |
   | `product_id` | `core.product.product_id` | Required, pattern `^PRD-[0-9]{6,}$` |
   | `ean` | `core.product.ean` | Trim, required, exactly 13 digits |
   | `name` | `core.product.name` | Trim, non-empty |
   | `brand` | `core.product.brand` | Trim, non-empty |
   | `category` | `core.product.category` | Trim, non-empty |
   | `specifications` | `core.product.specifications` | Valid JSON string or null |
   | `is_active` | `core.product.is_active` | Boolean |
   | `updated_at` | `core.product.source_updated_at` | Parse ISO 8601 UTC |
5. **Load type and merge key:** Daily delta (`MERGE` on `product_id`); weekly full (`MERGE` on `product_id`, missing products soft-deleted via `is_active = false`).
6. **Business and quality rules:** Verify `.done` manifest `row_count` matches total parsed rows; abort full load if row count drops by >20% compared to active catalog; Dataform assertions check `uniqueKey: ["product_id"]`, non-null `product_id` & `ean`, `LENGTH(ean) = 13`.
7. **Error handling and replay:** Invalid rows written to `ops.rejected_records`; failed deliveries moved to `error/`; successful deliveries moved to `archive/`; replay by moving files back or rerunning Composer DAG for `ds`.
8. **Security and personal data:** No PII; IAM least privilege (`sa-df-ingest`).
9. **Non-functional requirements:** ~150k rows full (~60 MB gzipped, <10 min), ~2k–5k rows delta (~5 min).
10. **Test plan:** JUnit 5 + Beam `TestPipeline` / `PAssert` on valid, malformed CSV, invalid EAN, and `.done` mismatch; Dataform assertions.
11. **Deployment and monitoring:** Flex Template built via GitHub Actions; Cloud Monitoring alert on Dataflow failure & Composer SLA miss.
12. **Open questions:** None.
