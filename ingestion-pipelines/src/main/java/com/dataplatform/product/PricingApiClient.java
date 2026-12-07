package com.dataplatform.product;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.reflect.Nullable;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/** HTTP client for paginated Pricing REST API pulls with exponential backoff on 5xx/timeouts. */
public class PricingApiClient {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final HttpClient httpClient;
  private final int maxRetries;
  private final long initialBackoffMs;

  public PricingApiClient() {
    this(HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build(), 3, 200L);
  }

  public PricingApiClient(HttpClient httpClient, int maxRetries, long initialBackoffMs) {
    this.httpClient = httpClient;
    this.maxRetries = maxRetries;
    this.initialBackoffMs = initialBackoffMs;
  }

  public List<PricingApiItem> fetchAllPages(
      String baseUrl, String apiKey, String updatedSince, int pageSize)
      throws IOException, InterruptedException {
    List<PricingApiItem> all = new ArrayList<>();
    int page = 1;
    int totalPages = 1;

    while (page <= totalPages) {
      String url = buildUrl(baseUrl, updatedSince, page, pageSize);
      PricingPageResponse response = getPageWithRetry(url, apiKey);
      totalPages = response.totalPages;
      if (response.items != null) {
        all.addAll(response.items);
      }
      page++;
    }
    return all;
  }

  private PricingPageResponse getPageWithRetry(String url, String apiKey)
      throws IOException, InterruptedException {
    IOException lastException = null;
    for (int attempt = 0; attempt <= maxRetries; attempt++) {
      HttpRequest.Builder reqBuilder =
          HttpRequest.newBuilder()
              .uri(URI.create(url))
              .timeout(Duration.ofSeconds(15))
              .header("Accept", "application/json")
              .GET();
      if (apiKey != null && !apiKey.isBlank()) {
        reqBuilder.header("Authorization", "Bearer " + apiKey);
      }

      try {
        HttpResponse<String> resp =
            httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
        int status = resp.statusCode();
        if (status >= 200 && status < 300) {
          return MAPPER.readValue(resp.body(), PricingPageResponse.class);
        }
        if (status >= 400 && status < 500) {
          throw new IllegalStateException(
              "Pricing API returned non-retryable client error " + status + ": " + resp.body());
        }
        lastException =
            new IOException("Pricing API returned server error " + status + ": " + resp.body());
      } catch (IOException e) {
        lastException = e;
      }

      if (attempt < maxRetries) {
        long sleepMs = initialBackoffMs * (1L << attempt);
        Thread.sleep(sleepMs);
      }
    }
    throw lastException != null
        ? lastException
        : new IOException("Pricing API failed after retries");
  }

  private static String buildUrl(String baseUrl, String updatedSince, int page, int pageSize) {
    String separator = baseUrl.contains("?") ? "&" : "?";
    StringBuilder sb = new StringBuilder(baseUrl).append(separator);
    if (updatedSince != null && !updatedSince.isBlank()) {
      sb.append("updated_since=")
          .append(URLEncoder.encode(updatedSince, StandardCharsets.UTF_8))
          .append("&");
    }
    sb.append("page=").append(page).append("&page_size=").append(pageSize);
    return sb.toString();
  }

  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class PricingPageResponse {
    public int page;

    @JsonProperty("page_size")
    public int pageSize;

    @JsonProperty("total_pages")
    public int totalPages;

    public List<PricingApiItem> items;
  }

  @DefaultCoder(AvroCoder.class)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class PricingApiItem implements Serializable {
    @Nullable
    @JsonProperty("product_id")
    public String productId;

    @Nullable public BigDecimal price;
    @Nullable public String currency;

    @Nullable
    @JsonProperty("valid_from")
    public String validFrom;

    @Nullable
    @JsonProperty("valid_to")
    public String validTo;

    public PricingApiItem() {}

    public PricingApiItem(
        String productId, BigDecimal price, String currency, String validFrom, String validTo) {
      this.productId = productId;
      this.price = price;
      this.currency = currency;
      this.validFrom = validFrom;
      this.validTo = validTo;
    }

    public String toDebugJson() {
      try {
        return MAPPER.writeValueAsString(this);
      } catch (Exception e) {
        return String.valueOf(productId);
      }
    }
  }
}
