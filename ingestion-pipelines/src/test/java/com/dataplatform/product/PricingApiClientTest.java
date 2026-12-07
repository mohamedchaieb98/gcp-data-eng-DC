package com.dataplatform.product;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.dataplatform.product.PricingApiClient.PricingApiItem;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class PricingApiClientTest {

  private HttpServer server;

  @AfterEach
  void tearDown() {
    if (server != null) {
      server.stop(0);
    }
  }

  @Test
  void paginatesAndRetriesTransient503() throws Exception {
    AtomicInteger attempts = new AtomicInteger(0);
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/prices",
        exchange -> {
          String auth = exchange.getRequestHeaders().getFirst("Authorization");
          if (!"Bearer test-key".equals(auth)) {
            respond(exchange, 401, "{\"error\":\"unauthorized\"}");
            return;
          }
          int call = attempts.incrementAndGet();
          if (call == 1) {
            respond(exchange, 503, "{\"error\":\"transient\"}");
            return;
          }
          String query = exchange.getRequestURI().getQuery();
          if (query.contains("page=1")) {
            respond(
                exchange,
                200,
                """
                {"page":1,"page_size":1,"total_pages":2,"items":[
                  {"product_id":"PRD-004821","price":699.00,"currency":"EUR","valid_from":"2024-11-01","valid_to":null}
                ]}
                """);
          } else {
            respond(
                exchange,
                200,
                """
                {"page":2,"page_size":1,"total_pages":2,"items":[
                  {"product_id":"PRD-000002","price":199.50,"currency":"EUR","valid_from":"2024-11-01","valid_to":null}
                ]}
                """);
          }
        });
    server.start();

    String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/prices";
    PricingApiClient client =
        new PricingApiClient(java.net.http.HttpClient.newHttpClient(), 2, 10L);
    List<PricingApiItem> items = client.fetchAllPages(url, "test-key", "2024-11-01T00:00:00Z", 1);

    assertEquals(2, items.size());
    assertEquals("PRD-004821", items.get(0).productId);
    assertEquals("PRD-000002", items.get(1).productId);
    assertEquals(3, attempts.get());
  }

  @Test
  void failsFastOn4xxClientError() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/prices", exchange -> respond(exchange, 401, "{\"error\":\"denied\"}"));
    server.start();

    String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/prices";
    PricingApiClient client =
        new PricingApiClient(java.net.http.HttpClient.newHttpClient(), 3, 10L);

    assertThrows(
        IllegalStateException.class, () -> client.fetchAllPages(url, "wrong-key", null, 100));
  }

  private static void respond(com.sun.net.httpserver.HttpExchange ex, int status, String body)
      throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    ex.sendResponseHeaders(status, bytes.length);
    try (OutputStream os = ex.getResponseBody()) {
      os.write(bytes);
    }
  }
}
