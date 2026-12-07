package com.dataplatform.product;

import static org.junit.Assert.assertEquals;

import com.dataplatform.common.RejectedRecord;
import com.dataplatform.product.PricingApiClient.PricingApiItem;
import java.math.BigDecimal;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.junit.Rule;
import org.junit.Test;

public class PricingValidationTransformTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void rejectsNegativePriceAndUnsupportedCurrency() {
    PricingApiItem valid =
        new PricingApiItem("PRD-004821", new BigDecimal("699.00"), "EUR", "2024-11-01", null);
    PricingApiItem negative =
        new PricingApiItem("PRD-000001", new BigDecimal("-5.00"), "EUR", "2024-11-01", null);
    PricingApiItem badCurrency =
        new PricingApiItem("PRD-000002", new BigDecimal("10.00"), "JPY", "2024-11-01", null);

    PCollectionTuple out =
        pipeline
            .apply(Create.of(valid, negative, badCurrency))
            .apply(new PricingValidationTransform("http://mock/prices"));

    PAssert.that(out.get(PricingValidationTransform.VALID))
        .satisfies(
            items -> {
              int count = 0;
              for (PricingPriceRecord r : items) {
                assertEquals("PRD-004821", r.getProductId());
                assertEquals("699.00", r.getPrice());
                count++;
              }
              assertEquals(1, count);
              return null;
            });

    PAssert.that(out.get(PricingValidationTransform.INVALID))
        .satisfies(
            rejects -> {
              int count = 0;
              for (RejectedRecord r : rejects) {
                assertEquals("pricing", r.getSource());
                count++;
              }
              assertEquals(2, count);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }
}
