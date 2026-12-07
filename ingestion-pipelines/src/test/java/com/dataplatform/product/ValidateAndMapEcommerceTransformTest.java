package com.dataplatform.product;

import static org.junit.Assert.assertEquals;

import com.dataplatform.common.RejectedRecord;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessageWithAttributesCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;

public class ValidateAndMapEcommerceTransformTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void routesValidAndInvalidStreamingEventsWithTestStream() {
    String validJson =
        """
        {
          "event_id": "7c1f0c2e-3b8e-4c55-9d7e-1f2a6b9c0a11",
          "event_type": "PRODUCT_AVAILABILITY_CHANGED",
          "event_version": "1.0",
          "event_timestamp": "2024-11-05T14:32:10Z",
          "source": "ecommerce",
          "payload": {
            "web_product_id": "WEB-Q70D-55",
            "ean": "8806095123456",
            "availability": "IN_STOCK",
            "promotion_flag": true,
            "web_description": "Smart TV 55 inch QLED 4K"
          }
        }
        """;

    String invalidJson =
        """
        {
          "event_id": "evt-bad-ean",
          "event_type": "PRODUCT_AVAILABILITY_CHANGED",
          "event_version": "1.0",
          "event_timestamp": "2024-11-05T14:35:00Z",
          "source": "ecommerce",
          "payload": {
            "web_product_id": "WEB-BAD",
            "ean": "123",
            "availability": "IN_STOCK"
          }
        }
        """;

    PubsubMessage validMsg =
        new PubsubMessage(validJson.getBytes(StandardCharsets.UTF_8), Map.of());
    PubsubMessage invalidMsg =
        new PubsubMessage(invalidJson.getBytes(StandardCharsets.UTF_8), Map.of());

    TestStream<PubsubMessage> stream =
        TestStream.create(PubsubMessageWithAttributesCoder.of())
            .advanceWatermarkTo(Instant.parse("2024-11-05T14:30:00Z"))
            .addElements(validMsg)
            .addElements(invalidMsg)
            .advanceWatermarkToInfinity();

    PCollectionTuple out =
        pipeline.apply(stream).apply(new ValidateAndMapEcommerceTransform());

    PAssert.that(out.get(ValidateAndMapEcommerceTransform.VALID))
        .satisfies(
            events -> {
              int count = 0;
              for (EcommerceEventRecord e : events) {
                assertEquals("8806095123456", e.getEan());
                assertEquals("IN_STOCK", e.getAvailability());
                count++;
              }
              assertEquals(1, count);
              return null;
            });

    PAssert.that(out.get(ValidateAndMapEcommerceTransform.INVALID))
        .satisfies(
            rejects -> {
              int count = 0;
              for (RejectedRecord r : rejects) {
                assertEquals("evt-bad-ean", r.getRecordId());
                assertEquals("ecommerce", r.getSource());
                count++;
              }
              assertEquals(1, count);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }
}
