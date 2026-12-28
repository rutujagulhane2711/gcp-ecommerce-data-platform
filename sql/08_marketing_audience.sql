SELECT customer_token, region, segment, loyalty_tier, valid_from AS consent_effective_at, source_run_id
FROM `${project}.curated.dim_customer`
WHERE valid_to IS NULL AND valid_from <= CURRENT_TIMESTAMP() AND marketing_consent = 'Y' AND NOT is_inferred
