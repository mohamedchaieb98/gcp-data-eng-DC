package com.dataplatform.product;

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

/**
 * Parses and validates catalog CSV files into VALID (CatalogProductRecord) and INVALID
 * (RejectedRecord) outputs.
 */
public class CatalogFileTransform
    extends PTransform<PCollection<FileIO.ReadableFile>, PCollectionTuple> {

  public static final TupleTag<CatalogProductRecord> VALID = new TupleTag<>() {};
  public static final TupleTag<RejectedRecord> INVALID = new TupleTag<>() {};
  public static final String COUNTER_NAMESPACE = "catalog_ingestion";
  public static final String ROWS_READ_COUNTER = "rows_read";

  private static final List<String> REQUIRED_HEADERS =
      List.of("product_id", "ean", "name", "brand", "category", "is_active", "updated_at");

  private final String loadType;

  public CatalogFileTransform(String loadType) {
    this.loadType = loadType;
  }

  @Override
  public PCollectionTuple expand(PCollection<FileIO.ReadableFile> input) {
    return input.apply(
        "Parse and validate catalog CSV",
        ParDo.of(new ParseCatalogFileFn(loadType)).withOutputTags(VALID, TupleTagList.of(INVALID)));
  }

  static class ParseCatalogFileFn extends DoFn<FileIO.ReadableFile, CatalogProductRecord> {

    private final String loadType;
    private final Counter rowsRead = Metrics.counter(COUNTER_NAMESPACE, ROWS_READ_COUNTER);
    private final Counter rowsValid = Metrics.counter(COUNTER_NAMESPACE, "rows_valid");
    private final Counter rowsInvalid = Metrics.counter(COUNTER_NAMESPACE, "rows_invalid");

    ParseCatalogFileFn(String loadType) {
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
            CatalogProductRecord record = validateAndMap(csv, loadType, sourceFile, ingestionTs);
            rowsValid.inc();
            out.get(VALID).output(record);
          } catch (Exception rowEx) {
            rowsInvalid.inc();
            String id = csv.isMapped("product_id") ? csv.get("product_id") : null;
            out.get(INVALID)
                .output(
                    RejectedRecord.of(
                        id,
                        "catalog",
                        "catalog_product",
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
                    "catalog",
                    "catalog_product",
                    "File parse failure: " + fileEx.getMessage(),
                    null,
                    sourceFile));
      }
    }
  }

  static CatalogProductRecord validateAndMap(
      CSVRecord csv, String loadType, String sourceFile, String ingestionTs) {
    String productId = ValidationUtils.requireProductId(csv.get("product_id"));
    String ean = ValidationUtils.requireEan13(csv.get("ean"));
    String name = ValidationUtils.requireNonBlank(csv.get("name"), "name");
    String brand = ValidationUtils.requireNonBlank(csv.get("brand"), "brand");
    String category = ValidationUtils.requireNonBlank(csv.get("category"), "category");
    String specs =
        csv.isMapped("specifications")
            ? ValidationUtils.validateOptionalJson(csv.get("specifications"), "specifications")
            : null;
    boolean isActive = ValidationUtils.parseStrictBoolean(csv.get("is_active"), "is_active");
    Instant updatedAt = ValidationUtils.parseIsoInstant(csv.get("updated_at"), "updated_at");

    return new CatalogProductRecord(
        productId,
        ean,
        name,
        brand,
        category,
        specs,
        isActive,
        updatedAt.toString(),
        loadType,
        sourceFile,
        ingestionTs);
  }
}
