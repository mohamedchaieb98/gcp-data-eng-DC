package com.dataplatform.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import org.junit.jupiter.api.Test;

class DoneManifestTest {

  @Test
  void parsesValidManifestAndChecksRowCount() throws IOException {
    String json =
        """
        {
          "object": "product",
          "load_type": "delta",
          "files": ["part_001.csv.gz", "part_002.csv.gz"],
          "row_count": 4210
        }
        """;

    DoneManifest manifest = DoneManifest.parse(json);
    assertEquals("product", manifest.getObject());
    assertEquals("delta", manifest.getLoadType());
    assertEquals(2, manifest.getFiles().size());
    manifest.verifyRowCount(4210);
  }

  @Test
  void throwsOnRowCountMismatch() throws IOException {
    String json =
        """
        {
          "object": "product",
          "load_type": "delta",
          "files": ["part_001.csv.gz"],
          "row_count": 100
        }
        """;
    DoneManifest manifest = DoneManifest.parse(json);
    assertThrows(IllegalStateException.class, () -> manifest.verifyRowCount(99));
  }

  @Test
  void enforcesFullLoadTwentyPercentDropGuard() throws IOException {
    String json =
        """
        {
          "object": "product",
          "load_type": "full",
          "files": ["full_001.csv.gz"],
          "row_count": 110000
        }
        """;
    DoneManifest manifest = DoneManifest.parse(json);
    assertThrows(
        IllegalStateException.class, () -> manifest.verifyFullLoadDropGuard(150000L, 0.20));
  }
}
