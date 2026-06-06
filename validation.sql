-- Perbandingan dpp_pb1 per branch
-- tax_ready_to_send (staging) vs data_cores (dengan filter yang sama)
-- Filter sama: deleted_at IS NULL AND amount > 0 AND pb1 = 'Y'

-- SUMMARY PER BRANCH
WITH
  data_cores_summary AS (
    SELECT
      dc.branch_id,
      COUNT(DISTINCT dc.id_bill) AS total_bills,
      ROUND(SUM(dc.amount), 2) AS total_amount_pb1,
      SUM(
        ROUND(
          CASE
            WHEN
              UPPER(TRIM(dc.pb1)) = 'Y'
              AND br.pb1_pct IS NOT NULL
              AND br.pb1_pct > 0
              THEN dc.amount / (1 + br.pb1_pct / 100)
            WHEN UPPER(TRIM(dc.pb1)) = 'Y'
              THEN dc.amount
            ELSE 0
            END,
          2)) AS total_dpp_pb1
    FROM `analytics-integrations-data.data_cores_replica.data_cores` AS dc
    LEFT JOIN `tuku-data-mart.finance_data_mart.vw_branch_tax_rates` AS br
      ON
        dc.branch_id = br.branch_id
        AND DATE(dc.order_date) BETWEEN br.effective_date AND br.expiry_date
    WHERE
      DATE(dc.order_date) BETWEEN '2026-06-01' AND '2026-06-05'
      AND dc.branch_id IN ('TK19', 'TK32', 'TK36', 'TK48', 'TK60', 'TK73')
      AND dc.deleted_at IS NULL
      AND dc.amount > 0
      AND UPPER(TRIM(dc.pb1)) = 'Y'
    GROUP BY dc.branch_id
  ),
  staging_summary AS (
    SELECT
      branch_id,
      COUNT(*) AS total_bills,
      ROUND(SUM(dpp_pb1), 2) AS total_dpp_pb1
    FROM `analytics-integrations-data.ppn_jatim.tax_ready_to_send`
    WHERE
      order_date BETWEEN '2026-06-01' AND '2026-06-05'
      AND branch_id IN ('TK19', 'TK32', 'TK36', 'TK48', 'TK60', 'TK73')
      AND source_pos IN ('POS1', 'DWH')
    GROUP BY branch_id
  )
SELECT
  COALESCE(d.branch_id, s.branch_id) AS branch_id,
  d.total_bills AS bills_data_cores,
  s.total_bills AS bills_staging,
  d.total_bills - s.total_bills AS selisih_bills,
  ROUND(d.total_amount_pb1, 2) AS total_amount_pb1_data_cores,
  ROUND(d.total_dpp_pb1, 2) AS total_dpp_pb1_data_cores,
  ROUND(s.total_dpp_pb1, 2) AS total_dpp_pb1_staging,
  ROUND(
    COALESCE(s.total_dpp_pb1, 0)
      - COALESCE(d.total_dpp_pb1, 0),
    2) AS selisih_dpp_pb1,
  CASE
    WHEN ABS(COALESCE(s.total_dpp_pb1, 0) - COALESCE(d.total_dpp_pb1, 0)) < 1
      THEN 'MATCH'
    WHEN
      COALESCE(s.total_dpp_pb1, 0)
      > COALESCE(d.total_dpp_pb1, 0)
      THEN 'STAGING LEBIH'
    ELSE 'STAGING KURANG'
    END AS status
FROM data_cores_summary AS d
FULL OUTER JOIN staging_summary AS s
  ON d.branch_id = s.branch_id
ORDER BY branch_id;

-- DETAIL PER ORDER_DATE (hanya yang selisih)
WITH
  data_cores_daily AS (
    SELECT
      DATE(dc.order_date) AS order_date,
      dc.branch_id,
      COUNT(DISTINCT dc.id_bill) AS total_bills,
      SUM(
        ROUND(
          CASE
            WHEN
              UPPER(TRIM(dc.pb1)) = 'Y'
              AND br.pb1_pct IS NOT NULL
              AND br.pb1_pct > 0
              THEN dc.amount / (1 + br.pb1_pct / 100)
            WHEN UPPER(TRIM(dc.pb1)) = 'Y'
              THEN dc.amount
            ELSE 0
            END,
          2)) AS total_dpp_pb1
    FROM `analytics-integrations-data.data_cores_replica.data_cores` AS dc
    LEFT JOIN `tuku-data-mart.finance_data_mart.vw_branch_tax_rates` AS br
      ON
        dc.branch_id = br.branch_id
        AND DATE(dc.order_date) BETWEEN br.effective_date AND br.expiry_date
    WHERE
      DATE(dc.order_date) BETWEEN '2026-06-01' AND '2026-06-05'
      AND dc.branch_id IN ('TK19', 'TK32', 'TK36', 'TK48', 'TK60', 'TK73')
      AND dc.deleted_at IS NULL
      AND dc.amount > 0
      AND UPPER(TRIM(dc.pb1)) = 'Y'
    GROUP BY DATE(dc.order_date), dc.branch_id
  ),
  staging_daily AS (
    SELECT
      order_date,
      branch_id,
      COUNT(*) AS total_bills,
      ROUND(SUM(dpp_pb1), 2) AS total_dpp_pb1
    FROM `analytics-integrations-data.ppn_jatim.tax_ready_to_send`
    WHERE
      order_date BETWEEN '2026-06-01' AND '2026-06-05'
      AND branch_id IN ('TK19', 'TK32', 'TK36', 'TK48', 'TK60', 'TK73')
      AND source_pos IN ('POS1', 'DWH')
    GROUP BY order_date, branch_id
  )
SELECT
  COALESCE(d.order_date, s.order_date) AS order_date,
  COALESCE(d.branch_id, s.branch_id) AS branch_id,
  d.total_bills AS bills_data_cores,
  s.total_bills AS bills_staging,
  d.total_bills - s.total_bills AS selisih_bills,
  ROUND(d.total_dpp_pb1, 2) AS dpp_pb1_data_cores,
  ROUND(s.total_dpp_pb1, 2) AS dpp_pb1_staging,
  ROUND(
    COALESCE(s.total_dpp_pb1, 0)
      - COALESCE(d.total_dpp_pb1, 0),
    2) AS selisih_dpp_pb1,
  CASE
    WHEN ABS(COALESCE(s.total_dpp_pb1, 0) - COALESCE(d.total_dpp_pb1, 0)) < 0.01
      THEN 'MATCH'
    WHEN
      COALESCE(s.total_dpp_pb1, 0)
      > COALESCE(d.total_dpp_pb1, 0)
      THEN 'STAGING LEBIH'
    ELSE 'STAGING KURANG'
    END AS status
FROM data_cores_daily AS d
FULL OUTER JOIN staging_daily AS s
  ON
    d.order_date = s.order_date
    AND d.branch_id = s.branch_id
WHERE
  ABS(
    COALESCE(s.total_dpp_pb1, 0)
    - COALESCE(d.total_dpp_pb1, 0))
  > 0.01
ORDER BY ABS(selisih_dpp_pb1) DESC, branch_id, order_date;
