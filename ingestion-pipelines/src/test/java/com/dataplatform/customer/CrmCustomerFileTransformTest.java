package com.dataplatform.customer;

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

public class CrmCustomerFileTransformTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();
  @Rule public final transient TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void normalizesEmailAndRoutesInvalidRowsToRejects() throws IOException {
    String csv =
        "customer_id,first_name,last_name,email,phone,address,is_active,updated_at\n"
            + "CUS-000001,Camille,Martin,  Camille.Martin@EXAMPLE.COM ,+33600000001,\"10 Rue de Rivoli, Paris\",true,2024-11-05T02:00:00Z\n"
            + "BAD-ID,Lucas,Bernard,lucas@example.com,+33600000002,Lyon,true,2024-11-05T02:00:00Z\n"
            + "CUS-000002,Sofia,Dupont,not-an-email,+33600000003,Nice,true,2024-11-05T02:00:00Z\n";

    Path gzFile = tempFolder.newFile("customers.csv.gz").toPath();
    Files.write(gzFile, gzip(csv));

    PCollectionTuple out =
        pipeline
            .apply(FileIO.match().filepattern(gzFile.toAbsolutePath().toString()))
            .apply(FileIO.readMatches().withCompression(Compression.AUTO))
            .apply(new CrmCustomerFileTransform("delta"));

    PAssert.that(out.get(CrmCustomerFileTransform.VALID))
        .satisfies(
            records -> {
              int count = 0;
              for (CrmCustomerRecord r : records) {
                assertEquals("CUS-000001", r.getCustomerId());
                assertEquals("camille.martin@example.com", r.getEmail());
                assertTrue(r.isActive());
                count++;
              }
              assertEquals(1, count);
              return null;
            });

    PAssert.that(out.get(CrmCustomerFileTransform.INVALID))
        .satisfies(
            rejects -> {
              int count = 0;
              for (RejectedRecord r : rejects) {
                assertEquals("crm", r.getSource());
                assertEquals("crm_customer", r.getInterfaceName());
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
