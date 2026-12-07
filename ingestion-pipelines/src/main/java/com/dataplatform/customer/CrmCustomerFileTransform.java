package com.dataplatform.customer;

import com.dataplatform.common.RejectedRecord;
import com.dataplatform.common.ValidationUtils;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

/** Parses and validates CRM customer CSV files into VALID and INVALID outputs. */
public class CrmCustomerFileTransform
    extends PTransform<PCollection<FileIO.ReadableFile>, PCollectionTuple> {

  public static final TupleTag<CrmCustomerRecord> VALID = new TupleTag<>() {};
  public static final TupleTag<RejectedRecord> INVALID = new TupleTag<>() {};
  public static final String COUNTER_NAMESPACE = "crm_customer_ingestion";
  public static final String ROWS_READ_COUNTER = "rows_read";

  private static final List<String> REQUIRED_HEADERS =
      List.of("customer_id", "first_name", "last_name", "email", "is_active", "updated_at");

  private final String loadType;

  public CrmCustomerFileTransform(String loadType) {
    this.loadType = loadType;
  }

  @Override
  public PCollectionTuple expand(PCollection<FileIO.ReadableFile> input) {
    return input.apply(
        "Parse and validate CRM customer CSV",
        ParDo.of(new ParseCrmFileFn(loadType)).withOutputTags(VALID, TupleTagList.of(INVALID)));
  }

  static class ParseCrmFileFn extends DoFn<FileIO.ReadableFile, CrmCustomerRecord> {

    private final String loadType;
    private final Counter rowsRead = Metrics.counter(COUNTER_NAMESPACE, ROWS_READ_COUNTER);
    private final Counter rowsValid = Metrics.counter(COUNTER_NAMESPACE, "rows_valid");
    private final Counter rowsInvalid = Metrics.counter(COUNTER_NAMESPACE, "rows_invalid");

    ParseCrmFileFn(String loadType) {
      this.loadType = loadType;
    }

    @ProcessElement
    public void processElement(@Element FileIO.ReadableFile file, MultiOutputReceiver out) {
      String sourceFile = file.getMetadata().resourceId().toString();
      String ingestionTs = Instant.now().toString();

      try (BufferedReader reader =
              new BufferedReader(
                  new InputStreamReader(Channels.newInputStream(file.open()), StandardCharsets.UTF_8));
          CSVParser parser =
              CSVFormat.DEFAULT
                  .builder()
                  .setHeader()
                  .setSkipHeaderRecord(true)
                  .setTrim(true)
                  .build()
                  .parse(reader)) {

        for (String header : REQUIRED_HEADERS) {
          if (!parser.getHeaderMap().containsKey(header)) {
            throw new IllegalArgumentException("Missing required CSV header: " + header);
          }
        }

        for (CSVRecord csv : parser) {
          rowsRead.inc();
          try {
            CrmCustomerRecord record = validateAndMap(csv, loadType, sourceFile, ingestionTs);
            rowsValid.inc();
            out.get(VALID).output(record);
          } catch (Exception rowEx) {
            rowsInvalid.inc();
            String id = csv.isMapped("customer_id") ? csv.get("customer_id") : null;
            out.get(INVALID)
                .output(
                    RejectedRecord.of(
                        id,
                        "crm",
                        "crm_customer",
                        rowEx.getMessage(),
                        csv.toList().toString(),
                        sourceFile));
          }
        }
      } catch (Exception fileEx) {
        rowsInvalid.inc();
        out.get(INVALID)
            .output(
                RejectedRecord.of(
                    null,
                    "crm",
                    "crm_customer",
                    "File parse failure: " + fileEx.getMessage(),
                    null,
                    sourceFile));
      }
    }
  }

  static CrmCustomerRecord validateAndMap(
      CSVRecord csv, String loadType, String sourceFile, String ingestionTs) {
    String customerId = ValidationUtils.requireCustomerId(csv.get("customer_id"));
    String firstName = ValidationUtils.requireNonBlank(csv.get("first_name"), "first_name");
    String lastName = ValidationUtils.requireNonBlank(csv.get("last_name"), "last_name");
    String email = ValidationUtils.normalizeAndRequireEmail(csv.get("email"));
    String phone =
        csv.isMapped("phone") && !csv.get("phone").isBlank() ? csv.get("phone").trim() : null;
    String address =
        csv.isMapped("address") && !csv.get("address").isBlank()
            ? csv.get("address").trim()
            : null;
    boolean isActive = ValidationUtils.parseStrictBoolean(csv.get("is_active"), "is_active");
    Instant updatedAt = ValidationUtils.parseIsoInstant(csv.get("updated_at"), "updated_at");

    return new CrmCustomerRecord(
        customerId,
        firstName,
        lastName,
        email,
        phone,
        address,
        isActive,
        updatedAt.toString(),
        loadType,
        sourceFile,
        ingestionTs);
  }
}
