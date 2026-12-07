package com.dataplatform.product;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.dataplatform.common.RejectedRecord;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.GZIPOutputStream;
import org.apache.beam.sdk.io.Compression;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CatalogFileTransformTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();
  @Rule public final transient TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void validAndInvalidCsvRowsSplitBetweenOutputs() throws IOException {
    String csv =
        "product_id,ean,name,brand,category,specifications,is_active,updated_at\n"
            + "PRD-004821,8806095123456,\"Samsung QLED TV 55\"\" Q70D 4K\",Samsung,TV,"
            + "\"{\"\"screen_size_in\"\":55}\",true,2024-11-05T02:00:00Z\n"
            + "BAD_ID,8806095123456,Invalid Product,Samsung,TV,{},true,2024-11-05T02:00:00Z\n"
            + "PRD-000002,123,Short EAN,LG,TV,{},true,2024-11-05T02:00:00Z\n";

    Path gzFile = tempFolder.newFile("catalog.csv.gz").toPath();
    Files.write(gzFile, gzip(csv));

    PCollectionTuple out =
        pipeline
            .apply(FileIO.match().filepattern(gzFile.toAbsolutePath().toString()))
            .apply(FileIO.readMatches().withCompression(Compression.AUTO))
            .apply(new CatalogFileTransform("delta"));

    PAssert.that(out.get(CatalogFileTransform.VALID))
        .satisfies(
            records -> {
              int count = 0;
              for (CatalogProductRecord r : records) {
                assertEquals("PRD-004821", r.getProductId());
                assertEquals("8806095123456", r.getEan());
                assertEquals("Samsung QLED TV 55\" Q70D 4K", r.getName());
                assertEquals("delta", r.getLoadType());
                assertTrue(r.isActive());
                count++;
              }
              assertEquals(1, count);
              return null;
            });

    PAssert.that(out.get(CatalogFileTransform.INVALID))
        .satisfies(
            rejects -> {
              int count = 0;
              for (RejectedRecord reject : rejects) {
                assertEquals("catalog", reject.getSource());
                assertEquals("catalog_product", reject.getInterfaceName());
                count++;
              }
              assertEquals(2, count);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  private static byte[] gzip(String content) throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
      gz.write(content.getBytes(StandardCharsets.UTF_8));
    }
    return baos.toByteArray();
  }
}
