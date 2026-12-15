WITH a AS (
    SELECT COUNT(*) AS accepted_rows, COALESCE(SUM(revenue), 0) AS detail_revenue
    FROM accepted
), r AS (
    SELECT COUNT(*) AS rejected_rows FROM rejected
), d AS (
    SELECT COALESCE(SUM(order_count), 0) AS report_rows,
           COALESCE(SUM(revenue), 0) AS report_revenue
    FROM daily_sales
)
SELECT i.input_rows, a.accepted_rows, r.rejected_rows, d.report_rows,
       a.detail_revenue, d.report_revenue,
       i.input_rows = a.accepted_rows + r.rejected_rows AS count_balanced,
       a.accepted_rows = d.report_rows AS report_count_balanced,
       a.detail_revenue = d.report_revenue AS revenue_balanced
FROM input_counts i CROSS JOIN a CROSS JOIN r CROSS JOIN d
