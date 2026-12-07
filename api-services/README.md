# API services (Spring Boot on Cloud Run)

Endpoints:
- `GET /v1/products/{productId}`
- `GET /v1/products?ean=...`
- `GET /v1/products?brand=...&category=...`
- `GET /v1/customers/{customerId}`
- `GET /v1/customers?email=...`
- `POST /v1/customers` (synchronous MongoDB write + async account-created event)
- `GET /actuator/health`
