SELECT account_id, MIN(period) AS first_period, MAX(period) AS last_period FROM ledger.dbo.gold_trial_balance GROUP BY account_id
