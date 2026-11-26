SELECT
    period,
    count(*) AS lines,
    CAST(sum(debit_cents) AS BIGINT) AS debit_cents,
    CAST(sum(credit_cents) AS BIGINT) AS credit_cents
FROM ledger_lines_latest
GROUP BY period
ORDER BY period
