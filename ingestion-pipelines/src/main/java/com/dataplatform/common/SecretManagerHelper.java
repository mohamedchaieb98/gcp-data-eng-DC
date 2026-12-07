package com.dataplatform.common;

import com.google.cloud.secretmanager.v1.AccessSecretVersionResponse;
import com.google.cloud.secretmanager.v1.SecretManagerServiceClient;
import com.google.cloud.secretmanager.v1.SecretVersionName;
import java.io.IOException;

/** Helper for retrieving runtime secrets from GCP Secret Manager with local test override. */
public final class SecretManagerHelper {

  private SecretManagerHelper() {}

  public static String resolveSecret(
      String overrideValue, String projectId, String secretId) throws IOException {
    if (overrideValue != null && !overrideValue.isBlank()) {
      return overrideValue;
    }
    if (projectId == null || projectId.isBlank() || secretId == null || secretId.isBlank()) {
      throw new IllegalArgumentException(
          "Both projectId and secretId are required when no override secret value is supplied");
    }
    try (SecretManagerServiceClient client = SecretManagerServiceClient.create()) {
      SecretVersionName name = SecretVersionName.of(projectId, secretId, "latest");
      AccessSecretVersionResponse response = client.accessSecretVersion(name);
      return response.getPayload().getData().toStringUtf8().trim();
    }
  }
}
