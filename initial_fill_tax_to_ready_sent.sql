-- INITIAL FILL: Tax Ready to Send
-- Target  : analytics-integrations-data.ppn_jatim.tax_ready_to_send
-- Method  : INSERT INTO (langsung, tidak perlu query settings UI)

INSERT INTO `analytics-integrations-data.ppn_jatim.tax_ready_to_send`
  (
    order_date,
    branch_id,
    branch_name,
    no_bill,
    source_pos,
    tanggal,
    dpp_pb1,
    service_charge,
    discount,
    created_at)
WITH
  pos1_raw AS (
    SELECT
      DATE(dc.order_date) AS order_date,
      dc.branch_id,
      dc.branch_name,
      dc.id_bill,
      dc.order_begin,
      dc.amount,
      dc.total_discount,
      UPPER(TRIM(dc.pb1)) AS pb1_flag,
      COALESCE(br.pb1_pct, 0) AS pb1_pct
    FROM `analytics-integrations-data.data_cores_replica.data_cores` AS dc
    LEFT JOIN `tuku-data-mart.finance_data_mart.vw_branch_tax_rates` AS br
      ON
        dc.branch_id = br.branch_id
        AND DATE(dc.order_date) BETWEEN br.effective_date AND br.expiry_date
    WHERE
      DATE(dc.order_date) BETWEEN '2026-06-01' AND '2026-06-05'
      AND dc.branch_id IN ('TK32', 'TK19', 'TK48', 'TK73', 'TK36', 'TK60')
      AND dc.deleted_at IS NULL
      AND dc.amount > 0
  ),
  pos1_aggregated AS (
    SELECT
      order_date,
      branch_id,
      MAX(branch_name) AS branch_name,
      id_bill,
      FORMAT_TIMESTAMP(
        '%m/%d/%Y %H:%M:%S',
        MIN(TIMESTAMP(order_begin))) AS tanggal,
      SUM(
        ROUND(
          CASE
            WHEN pb1_flag = 'Y' AND pb1_pct IS NOT NULL AND pb1_pct > 0
              THEN amount / (1 + pb1_pct / 100)
            WHEN pb1_flag = 'Y' AND pb1_pct = 0
              THEN amount
            WHEN pb1_flag = 'Y'
              THEN amount
            ELSE 0
            END,
          2)) AS dpp_pb1,
      ROUND(SUM(COALESCE(total_discount, 0)), 2) AS discount,
      CASE
        WHEN STRPOS(id_bill, '-') > 0
          THEN REGEXP_EXTRACT(id_bill, r'-([^-]+)$')
        ELSE id_bill
        END AS no_bill
    FROM pos1_raw
    GROUP BY order_date, branch_id, id_bill
  ),
  pos1_final AS (
    SELECT
      order_date,
      branch_id,
      branch_name,
      no_bill,
      'POS1' AS source_pos,
      tanggal,
      CAST(dpp_pb1 AS NUMERIC) AS dpp_pb1,
      CAST(0 AS NUMERIC) AS service_charge,
      CAST(discount AS NUMERIC) AS discount,
      CURRENT_TIMESTAMP() AS created_at
    FROM pos1_aggregated
    WHERE dpp_pb1 > 0
  ),
  pos2_raw AS (
    SELECT
      DATE(e.sales_date) AS order_date,
      e.branch AS branch_id,
      e.branch AS branch_name,
      e.bill_number,
      e.sales_date_out,
      CAST(e.nett_sales AS FLOAT64) AS nett_sales,
      CAST(e.tax AS FLOAT64) AS tax,
      CAST(e.discount AS FLOAT64) AS discount,
      CAST(e.bill_discount AS FLOAT64) AS bill_discount
    FROM
      `analytics-integrations-data.esb_integrations.raw_sales_recap_detail` AS e
    WHERE
      DATE(e.sales_date) BETWEEN '2026-06-01' AND '2026-06-05'
      AND e.branch IN ('Exhibition 01', 'Exhibition 02')
      AND e.sales_type = 'Sales'
  ),
  pos2_aggregated AS (
    SELECT
      order_date,
      branch_id,
      MAX(branch_name) AS branch_name,
      bill_number,
      FORMAT_TIMESTAMP(
        '%m/%d/%Y %H:%M:%S',
        MAX(sales_date_out)) AS tanggal,
      SUM(
        ROUND(
          CASE
            WHEN tax > 0 THEN nett_sales
            ELSE 0
            END,
          2)) AS dpp_pb1,
      ROUND(
        SUM(COALESCE(discount, 0))
          + SUM(COALESCE(bill_discount, 0)),
        2) AS discount,
      CASE
        WHEN STRPOS(bill_number, '-') > 0
          THEN REGEXP_EXTRACT(bill_number, r'-([^-]+)$')
        ELSE bill_number
        END AS no_bill
    FROM pos2_raw
    GROUP BY order_date, branch_id, bill_number
  ),
  pos2_final AS (
    SELECT
      order_date,
      branch_id,
      branch_name,
      no_bill,
      'POS2' AS source_pos,
      tanggal,
      CAST(dpp_pb1 AS NUMERIC) AS dpp_pb1,
      CAST(0 AS NUMERIC) AS service_charge,
      CAST(discount AS NUMERIC) AS discount,
      CURRENT_TIMESTAMP() AS created_at
    FROM pos2_aggregated
    WHERE dpp_pb1 > 0
  )
SELECT * FROM pos1_final
UNION ALL
SELECT *
FROM pos2_final
ORDER BY order_date, branch_id, tanggal;
