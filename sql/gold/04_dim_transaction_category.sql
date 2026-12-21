-- dim_transaction_category: PhonePe transaction categories + P2P / P2M classification.
SELECT
  CAST(ROW_NUMBER() OVER (ORDER BY c.category) AS INT)    AS category_key,
  c.category                                              AS category_name,
  COALESCE(r.payment_type, 'Unknown')                     AS payment_type,
  COALESCE(CAST(r.is_merchant_payment AS BOOLEAN), FALSE) AS is_merchant_payment,
  r.description
FROM (SELECT DISTINCT category FROM {silver}.txn_category_quarterly) c
LEFT JOIN {silver}.ref_category r ON r.category_name = c.category
