package com.dataplatform.product;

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

/**
 * Composite PTransform that parses and validates PubsubMessages into VALID (EcommerceEventRecord)
 * and INVALID (RejectedRecord) outputs.
 */
public class ValidateAndMapEcommerceTransform
    extends PTransform<PCollection<PubsubMessage>, PCollectionTuple> {

  public static final TupleTag<EcommerceEventRecord> VALID = new TupleTag<>() {};
  public static final TupleTag<RejectedRecord> INVALID = new TupleTag<>() {};

  private static final Set<String> ALLOWED_EVENT_TYPES =
      Set.of("PRODUCT_AVAILABILITY_CHANGED", "PRODUCT_PROMOTION_CHANGED");

  @Override
  public PCollectionTuple expand(PCollection<PubsubMessage> input) {
    return input.apply(
        "Parse and validate ecommerce event",
        ParDo.of(new ParseEcommerceEventFn()).withOutputTags(VALID, TupleTagList.of(INVALID)));
  }

  static class ParseEcommerceEventFn extends DoFn<PubsubMessage, EcommerceEventRecord> {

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
        String webProductId =
            ValidationUtils.requireNonBlank(textOrNull(payload, "web_product_id"), "web_product_id");
        String ean = ValidationUtils.requireEan13(textOrNull(payload, "ean"));
        String availability =
            ValidationUtils.requireAvailability(textOrNull(payload, "availability"));
        boolean promotionFlag =
            payload.has("promotion_flag") && !payload.get("promotion_flag").isNull()
                && payload.get("promotion_flag").asBoolean();
        String webDescription = textOrNull(payload, "web_description");

        out.get(VALID)
            .output(
                new EcommerceEventRecord(
                    eventId,
                    eventType,
                    eventVersion,
                    eventTimestamp.toString(),
                    source,
                    webProductId,
                    ean,
                    availability,
                    promotionFlag,
                    webDescription,
                    ingestionTs));
      } catch (Exception e) {
        out.get(INVALID)
            .output(
                RejectedRecord.of(
                    eventId,
                    "ecommerce",
                    "ecommerce_product",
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
