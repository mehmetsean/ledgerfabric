CREATE PROCEDURE dw.usp_load_ledger
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRANSACTION;

    MERGE dw.dim_account AS t
    USING (
        SELECT account_id, MIN(period) AS first_period, MAX(period) AS last_period FROM ledger.dbo.gold_trial_balance GROUP BY account_id
    ) AS s
    ON t.account_id = s.account_id
    WHEN MATCHED AND (t.first_period <> s.first_period OR t.last_period <> s.last_period) THEN
        UPDATE SET first_period = s.first_period, last_period = s.last_period
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (account_id, first_period, last_period) VALUES (s.account_id, s.first_period, s.last_period);

    MERGE dw.dim_vendor AS t
    USING (
        SELECT vendor_id, MIN(invoice_date) AS first_invoice_date, MAX(invoice_date) AS last_invoice_date FROM ledger.dbo.gold_ap_open_items GROUP BY vendor_id
    ) AS s
    ON t.vendor_id = s.vendor_id
    WHEN MATCHED AND (t.first_invoice_date <> s.first_invoice_date OR t.last_invoice_date <> s.last_invoice_date) THEN
        UPDATE SET first_invoice_date = s.first_invoice_date, last_invoice_date = s.last_invoice_date
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (vendor_id, first_invoice_date, last_invoice_date) VALUES (s.vendor_id, s.first_invoice_date, s.last_invoice_date);

    MERGE dw.dim_customer AS t
    USING (
        SELECT customer_id, MIN(invoice_date) AS first_invoice_date, MAX(invoice_date) AS last_invoice_date FROM ledger.dbo.gold_ar_open_items GROUP BY customer_id
    ) AS s
    ON t.customer_id = s.customer_id
    WHEN MATCHED AND (t.first_invoice_date <> s.first_invoice_date OR t.last_invoice_date <> s.last_invoice_date) THEN
        UPDATE SET first_invoice_date = s.first_invoice_date, last_invoice_date = s.last_invoice_date
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (customer_id, first_invoice_date, last_invoice_date) VALUES (s.customer_id, s.first_invoice_date, s.last_invoice_date);

    MERGE dw.dim_date AS t
    USING (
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
    ) AS s
    ON t.date_key = s.date_key
    WHEN MATCHED AND (t.year_num <> s.year_num OR t.month_num <> s.month_num OR t.period <> s.period) THEN
        UPDATE SET year_num = s.year_num, month_num = s.month_num, period = s.period
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (date_key, year_num, month_num, period) VALUES (s.date_key, s.year_num, s.month_num, s.period);

    DELETE FROM dw.fct_gl_line
    WHERE period IN (SELECT DISTINCT period FROM ledger.dbo.gold_trial_balance);

    DELETE FROM dw.fct_ap_open;

    DELETE FROM dw.fct_ar_open;

    INSERT INTO dw.fct_gl_line (period, account_id, debit_cents, credit_cents, balance_cents)
    SELECT period, account_id, debit_cents, credit_cents, balance_cents FROM ledger.dbo.gold_trial_balance;

    INSERT INTO dw.fct_ap_open (invoice_id, vendor_id, invoice_date, due_date, amount_cents, paid_cents, open_cents)
    SELECT invoice_id, vendor_id, invoice_date, due_date, amount_cents, paid_cents, open_cents FROM ledger.dbo.gold_ap_open_items;

    INSERT INTO dw.fct_ar_open (invoice_id, customer_id, invoice_date, due_date, amount_cents, paid_cents, open_cents)
    SELECT invoice_id, customer_id, invoice_date, due_date, amount_cents, paid_cents, open_cents FROM ledger.dbo.gold_ar_open_items;

    COMMIT TRANSACTION;
END;
