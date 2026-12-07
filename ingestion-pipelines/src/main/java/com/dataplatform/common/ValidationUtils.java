package com.dataplatform.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.regex.Pattern;

/** Contract validation helpers shared across pipelines. */
public final class ValidationUtils {

  private static final Pattern PRODUCT_ID_PATTERN = Pattern.compile("^PRD-[0-9]{6,}$");
  private static final Pattern CUSTOMER_ID_PATTERN = Pattern.compile("^CUS-[0-9]{6,}$");
  private static final Pattern EAN_13_PATTERN = Pattern.compile("^[0-9]{13}$");
  private static final Pattern EMAIL_PATTERN =
      Pattern.compile("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$");
  private static final Set<String> ALLOWED_CURRENCIES = Set.of("EUR", "USD", "GBP");
  private static final Set<String> ALLOWED_AVAILABILITIES =
      Set.of("IN_STOCK", "OUT_OF_STOCK", "PREORDER");
  private static final Set<String> ALLOWED_ACCOUNT_STATUSES =
      Set.of("ACTIVE", "SUSPENDED", "CLOSED");
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private ValidationUtils() {}

  public static String requireNonBlank(String value, String fieldName) {
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException("Missing required field: " + fieldName);
    }
    return value.trim();
  }

  public static String requireProductId(String productId) {
    String trimmed = requireNonBlank(productId, "product_id");
    if (!PRODUCT_ID_PATTERN.matcher(trimmed).matches()) {
      throw new IllegalArgumentException("Invalid product_id format: " + trimmed);
    }
    return trimmed;
  }

  public static String requireEan13(String ean) {
    String trimmed = requireNonBlank(ean, "ean");
    if (!EAN_13_PATTERN.matcher(trimmed).matches()) {
      throw new IllegalArgumentException("Invalid 13-digit EAN: " + trimmed);
    }
    return trimmed;
  }

  public static String validateOptionalJson(String rawJson, String fieldName) {
    if (rawJson == null || rawJson.trim().isEmpty()) {
      return null;
    }
    String trimmed = rawJson.trim();
    try {
      MAPPER.readTree(trimmed);
      return trimmed;
    } catch (Exception e) {
      throw new IllegalArgumentException("Invalid JSON in field: " + fieldName, e);
    }
  }

  public static boolean parseStrictBoolean(String value, String fieldName) {
    String trimmed = requireNonBlank(value, fieldName).toLowerCase();
    if ("true".equals(trimmed) || "1".equals(trimmed)) {
      return true;
    }
    if ("false".equals(trimmed) || "0".equals(trimmed)) {
      return false;
    }
    throw new IllegalArgumentException("Invalid boolean for " + fieldName + ": " + value);
  }

  public static Instant parseIsoInstant(String value, String fieldName) {
    String trimmed = requireNonBlank(value, fieldName);
    try {
      return Instant.parse(trimmed);
    } catch (DateTimeParseException e) {
      throw new IllegalArgumentException("Invalid ISO-8601 timestamp for " + fieldName + ": " + trimmed, e);
    }
  }

  public static LocalDate parseIsoDate(String value, String fieldName) {
    String trimmed = requireNonBlank(value, fieldName);
    try {
      return LocalDate.parse(trimmed);
    } catch (DateTimeParseException e) {
      throw new IllegalArgumentException("Invalid ISO date for " + fieldName + ": " + trimmed, e);
    }
  }

  public static BigDecimal requirePositivePrice(BigDecimal price) {
    if (price == null || price.compareTo(BigDecimal.ZERO) <= 0) {
      throw new IllegalArgumentException("Price must be > 0, got: " + price);
    }
    return price;
  }

  public static String requireCurrency(String currency) {
    String upper = requireNonBlank(currency, "currency").toUpperCase();
    if (!ALLOWED_CURRENCIES.contains(upper)) {
      throw new IllegalArgumentException("Unsupported currency: " + upper);
    }
    return upper;
  }

  public static String requireAvailability(String availability) {
    String upper = requireNonBlank(availability, "availability").toUpperCase();
    if (!ALLOWED_AVAILABILITIES.contains(upper)) {
      throw new IllegalArgumentException("Invalid availability: " + upper);
    }
    return upper;
  }

  public static String requireCustomerId(String customerId) {
    String trimmed = requireNonBlank(customerId, "customer_id");
    if (!CUSTOMER_ID_PATTERN.matcher(trimmed).matches()) {
      throw new IllegalArgumentException("Invalid customer_id format: " + trimmed);
    }
    return trimmed;
  }

  public static String normalizeAndRequireEmail(String email) {
    String normalized = requireNonBlank(email, "email").toLowerCase();
    if (!EMAIL_PATTERN.matcher(normalized).matches()) {
      throw new IllegalArgumentException("Invalid email address: " + normalized);
    }
    return normalized;
  }

  public static String requireAccountStatus(String status) {
    String upper = requireNonBlank(status, "account_status").toUpperCase();
    if (!ALLOWED_ACCOUNT_STATUSES.contains(upper)) {
      throw new IllegalArgumentException("Invalid account_status: " + upper);
    }
    return upper;
  }
}
