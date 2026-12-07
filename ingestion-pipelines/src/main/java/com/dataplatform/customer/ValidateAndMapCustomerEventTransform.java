package com.dataplatform.customer;

import com.dataplatform.common.RejectedRecord;
import com.dataplatform.common.ValidationUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Set;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/** Parses and validates customer Pub/Sub events into VALID and INVALID outputs. */
public class ValidateAndMapCustomerEventTransform
    extends PTransform<PCollection<PubsubMessage>, PCollectionTuple> {

  public static final TupleTag<EcommerceCustomerEventRecord> VALID = new TupleTag<>() {};
  public static final TupleTag<RejectedRecord> INVALID = new TupleTag<>() {};

  private static final Set<String> ALLOWED_EVENT_TYPES =
      Set.of("CUSTOMER_ACCOUNT_CREATED", "CUSTOMER_ACCOUNT_UPDATED");

  @Override
  public PCollectionTuple expand(PCollection<PubsubMessage> input) {
    return input.apply(
        "Parse and validate customer event",
        ParDo.of(new ParseCustomerEventFn()).withOutputTags(VALID, TupleTagList.of(INVALID)));
  }

  static class ParseCustomerEventFn extends DoFn<PubsubMessage, EcommerceCustomerEventRecord> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @ProcessElement
    public void processElement(@Element PubsubMessage msg, MultiOutputReceiver out) {
      String rawPayload = new String(msg.getPayload(), StandardCharsets.UTF_8);
      String ingestionTs = Instant.now().toString();
      String eventId = null;

      try {
        JsonNode root = MAPPER.readTree(rawPayload);
        eventId = ValidationUtils.requireNonBlank(textOrNull(root, "event_id"), "event_id");
        String eventType =
            ValidationUtils.requireNonBlank(textOrNull(root, "event_type"), "event_type");
        if (!ALLOWED_EVENT_TYPES.contains(eventType)) {
          throw new IllegalArgumentException("Unsupported event_type: " + eventType);
        }
        String eventVersion =
            ValidationUtils.requireNonBlank(textOrNull(root, "event_version"), "event_version");
        Instant eventTimestamp =
            ValidationUtils.parseIsoInstant(
                textOrNull(root, "event_timestamp"), "event_timestamp");
        String source = textOrNull(root, "source");
        if (source == null || source.isBlank()) {
          source = "ecommerce";
        }

        JsonNode payload = root.get("payload");
        if (payload == null || !payload.isObject()) {
          throw new IllegalArgumentException("Missing object field: payload");
        }
        String webAccountId =
            ValidationUtils.requireNonBlank(textOrNull(payload, "web_account_id"), "web_account_id");
        String email = ValidationUtils.normalizeAndRequireEmail(textOrNull(payload, "email"));
        String createdAtRaw = textOrNull(payload, "account_created_at");
        String accountCreatedAt =
            createdAtRaw != null
                ? ValidationUtils.parseIsoInstant(createdAtRaw, "account_created_at").toString()
                : null;
        String accountStatus =
            ValidationUtils.requireAccountStatus(textOrNull(payload, "account_status"));
        JsonNode prefsNode = payload.get("web_preferences");
        String webPreferences =
            (prefsNode != null && !prefsNode.isNull()) ? MAPPER.writeValueAsString(prefsNode) : null;

        out.get(VALID)
            .output(
                new EcommerceCustomerEventRecord(
                    eventId,
                    eventType,
                    eventVersion,
                    eventTimestamp.toString(),
                    source,
                    webAccountId,
                    email,
                    accountCreatedAt,
                    accountStatus,
                    webPreferences,
                    ingestionTs));
      } catch (Exception e) {
        out.get(INVALID)
            .output(
                RejectedRecord.of(
                    eventId,
                    "ecommerce",
                    "ecommerce_customer",
                    e.getMessage(),
                    rawPayload,
                    "pubsub"));
      }
    }

    private static String textOrNull(JsonNode node, String field) {
      JsonNode child = node.get(field);
      return (child == null || child.isNull()) ? null : child.asText();
    }
  }
}
