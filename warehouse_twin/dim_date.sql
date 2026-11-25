SELECT
    d AS date_key,
    YEAR(d) AS year_num,
    MONTH(d) AS month_num,
    LEFT(CAST(d AS VARCHAR(10)), 7) AS period
FROM (
    SELECT invoice_date AS d FROM ledger.dbo.gold_ap_open_items
    UNION SELECT due_date FROM ledger.dbo.gold_ap_open_items
    UNION SELECT invoice_date FROM ledger.dbo.gold_ar_open_items
    UNION SELECT due_date FROM ledger.dbo.gold_ar_open_items
) AS dates
