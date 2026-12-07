package com.dataplatform.customer;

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

public class ValidateAndMapCustomerEventTransformTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void normalizesEmailAndRoutesInvalidEventsToDlq() {
    String validJson =
        """
        {
          "event_id": "cust-evt-1",
          "event_type": "CUSTOMER_ACCOUNT_CREATED",
          "event_version": "1.0",
          "event_timestamp": "2024-11-05T15:00:00Z",
          "source": "ecommerce",
          "payload": {
            "web_account_id": "WEB-ACC-000001",
            "email": "  Camille.Martin@EXAMPLE.COM ",
            "account_created_at": "2024-11-05T14:59:00Z",
            "account_status": "ACTIVE",
            "web_preferences": {"newsletter": true}
          }
        }
        """;

    String invalidJson =
        """
        {
          "event_id": "cust-evt-bad",
          "event_type": "CUSTOMER_ACCOUNT_CREATED",
          "event_version": "1.0",
          "event_timestamp": "2024-11-05T15:01:00Z",
          "source": "ecommerce",
          "payload": {
            "web_account_id": "WEB-ACC-BAD",
            "email": "invalid-email",
            "account_status": "ACTIVE"
          }
        }
        """;

    PubsubMessage validMsg =
        new PubsubMessage(validJson.getBytes(StandardCharsets.UTF_8), Map.of());
    PubsubMessage invalidMsg =
        new PubsubMessage(invalidJson.getBytes(StandardCharsets.UTF_8), Map.of());

    TestStream<PubsubMessage> stream =
        TestStream.create(PubsubMessageWithAttributesCoder.of())
            .advanceWatermarkTo(Instant.parse("2024-11-05T14:55:00Z"))
            .addElements(validMsg)
            .addElements(invalidMsg)
            .advanceWatermarkToInfinity();

    PCollectionTuple out =
        pipeline.apply(stream).apply(new ValidateAndMapCustomerEventTransform());

    PAssert.that(out.get(ValidateAndMapCustomerEventTransform.VALID))
        .satisfies(
            events -> {
              int count = 0;
              for (EcommerceCustomerEventRecord e : events) {
                assertEquals("camille.martin@example.com", e.getEmail());
                assertEquals("ACTIVE", e.getAccountStatus());
                count++;
              }
              assertEquals(1, count);
              return null;
            });

    PAssert.that(out.get(ValidateAndMapCustomerEventTransform.INVALID))
        .satisfies(
            rejects -> {
              int count = 0;
              for (RejectedRecord r : rejects) {
                assertEquals("cust-evt-bad", r.getRecordId());
                assertEquals("ecommerce_customer", r.getInterfaceName());
                count++;
              }
              assertEquals(1, count);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }
}
