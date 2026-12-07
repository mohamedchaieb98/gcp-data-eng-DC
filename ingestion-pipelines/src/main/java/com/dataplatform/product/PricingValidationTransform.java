package com.dataplatform.product;

import com.dataplatform.common.RejectedRecord;
import com.dataplatform.common.ValidationUtils;
import com.dataplatform.product.PricingApiClient.PricingApiItem;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

/** Validates Pricing API items into VALID (PricingPriceRecord) and INVALID (RejectedRecord). */
public class PricingValidationTransform
    extends PTransform<PCollection<PricingApiItem>, PCollectionTuple> {

  public static final TupleTag<PricingPriceRecord> VALID = new TupleTag<>() {};
  public static final TupleTag<RejectedRecord> INVALID = new TupleTag<>() {};

  private final String sourceLabel;

  public PricingValidationTransform(String sourceLabel) {
    this.sourceLabel = sourceLabel;
  }

  @Override
  public PCollectionTuple expand(PCollection<PricingApiItem> input) {
    return input.apply(
        "Validate pricing items",
        ParDo.of(new ValidatePricingFn(sourceLabel))
            .withOutputTags(VALID, TupleTagList.of(INVALID)));
  }

  static class ValidatePricingFn extends DoFn<PricingApiItem, PricingPriceRecord> {
    private final String sourceLabel;

    ValidatePricingFn(String sourceLabel) {
      this.sourceLabel = sourceLabel;
    }

    @ProcessElement
    public void processElement(@Element PricingApiItem item, MultiOutputReceiver out) {
      String ingestionTs = Instant.now().toString();
      try {
        String productId = ValidationUtils.requireProductId(item.productId);
        BigDecimal price = ValidationUtils.requirePositivePrice(item.price);
        String currency = ValidationUtils.requireCurrency(item.currency);
        LocalDate validFrom = ValidationUtils.parseIsoDate(item.validFrom, "valid_from");
        String validTo =
            (item.validTo != null && !item.validTo.isBlank())
                ? ValidationUtils.parseIsoDate(item.validTo, "valid_to").toString()
                : null;

        out.get(VALID)
            .output(
                new PricingPriceRecord(
                    productId,
                    price.toPlainString(),
                    currency,
                    validFrom.toString(),
                    validTo,
                    sourceLabel,
                    ingestionTs));
      } catch (Exception e) {
        out.get(INVALID)
            .output(
                RejectedRecord.of(
                    item.productId,
                    "pricing",
                    "pricing_price",
                    e.getMessage(),
                    item.toDebugJson(),
                    sourceLabel));
      }
    }
  }
}
