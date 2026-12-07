const rawSchema = dataform.projectConfig.vars.rawDataset || "raw";

declare({
  schema: rawSchema,
  name: "catalog_product",
  description: "Append-only raw product catalog rows ingested from PIM CSV.gz files",
});

declare({
  schema: rawSchema,
  name: "pricing_price",
  description: "Append-only raw pricing rows pulled from the Pricing REST API",
});

declare({
  schema: rawSchema,
  name: "ecommerce_product",
  description: "Append-only raw e-commerce availability/promotion events from Pub/Sub",
});

declare({
  schema: rawSchema,
  name: "crm_customer",
  description: "Append-only raw CRM customer rows ingested from CSV.gz files",
});

declare({
  schema: rawSchema,
  name: "ecommerce_customer",
  description: "Append-only raw e-commerce customer account events from Pub/Sub",
});
