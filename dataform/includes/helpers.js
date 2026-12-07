const normalizeEmail = (col) => `LOWER(TRIM(${col}))`;
const trimOrNull = (col) => `NULLIF(TRIM(${col}), '')`;
const normalizeEan = (col) => `TRIM(${col})`;
const maskEmail = (col) =>
  `CASE WHEN ${col} IS NULL THEN NULL ELSE CONCAT(SUBSTR(${col}, 1, 2), '***@', SPLIT(${col}, '@')[SAFE_OFFSET(1)]) END`;
const maskPhone = (col) =>
  `CASE WHEN ${col} IS NULL THEN NULL ELSE CONCAT('***', RIGHT(${col}, 4)) END`;

module.exports = {
  normalizeEmail,
  trimOrNull,
  normalizeEan,
  maskEmail,
  maskPhone,
};
