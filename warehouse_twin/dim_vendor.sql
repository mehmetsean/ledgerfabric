SELECT vendor_id, MIN(invoice_date) AS first_invoice_date, MAX(invoice_date) AS last_invoice_date FROM ledger.dbo.gold_ap_open_items GROUP BY vendor_id
