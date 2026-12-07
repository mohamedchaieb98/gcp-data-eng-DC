package com.dataplatform.api.service;

import com.dataplatform.api.model.CustomerDocument;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Default event publisher that formats CUSTOMER_ACCOUNT_CREATED events for Pub/Sub. Logs locally
 * when no topic is configured; plug in Pub/Sub Publisher client when deploying on GCP.
 */
@Component
public class LoggingCustomerEventPublisher implements CustomerEventPublisher {

  private static final Logger LOG = LoggerFactory.getLogger(LoggingCustomerEventPublisher.class);
  private final ObjectMapper mapper = new ObjectMapper();
  private final String topicName;

  public LoggingCustomerEventPublisher(
      @Value("${app.pubsub.customer-events-topic:}") String topicName) {
    this.topicName = topicName;
  }

  @Override
  public void publishAccountCreated(CustomerDocument customer) {
    try {
      String json = buildEventJson(customer);
      if (topicName == null || topicName.isBlank()) {
        LOG.info("Local mode (no Pub/Sub topic configured) - customer event: {}", json);
      } else {
        LOG.info("Prepared event for topic {}: {}", topicName, json);
      }
    } catch (Exception e) {
      LOG.warn("Failed to serialize customer account created event for {}", customer.getCustomerId(), e);
    }
  }

  String buildEventJson(CustomerDocument customer) throws Exception {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("web_account_id", customer.getWebAccountId());
    payload.put("email", customer.getEmail());
    payload.put("account_created_at", customer.getAccountCreatedAt());
    payload.put("account_status", customer.getAccountStatus());
    payload.put("web_preferences", customer.getWebPreferences());

    Map<String, Object> event = new LinkedHashMap<>();
    event.put("event_id", UUID.randomUUID().toString());
    event.put("event_type", "CUSTOMER_ACCOUNT_CREATED");
    event.put("event_version", "1.0");
    event.put("event_timestamp", Instant.now().toString());
    event.put("source", "customer-api");
    event.put("payload", payload);
    return mapper.writeValueAsString(event);
  }
}
