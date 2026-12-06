-- Monthly balances in EUR per entity and account, for the Bigtable serving table.
-- The first column is the row key ("IT01#4000#2025-11"); every other column becomes a cell.
-- Amounts in other currencies are converted at the month-end rate, as in the trial balance.
SELECT concat_ws('#', e.entity_code, a.account_code, date_format(b.period_month, 'yyyy-MM')) AS row_key,
       b.debit_eur,
       b.credit_eur,
       b.balance_eur,
       b.line_count
FROM (
    SELECT trunc(l.entry_date, 'MM') AS period_month,
           l.entity_id,
           l.account_id,
           CAST(SUM(CASE WHEN l.side = 'D' THEN l.amount * r.close_rate ELSE 0 END) AS DECIMAL(19, 4)) AS debit_eur,
           CAST(SUM(CASE WHEN l.side = 'C' THEN l.amount * r.close_rate ELSE 0 END) AS DECIMAL(19, 4)) AS credit_eur,
           CAST(SUM(CASE WHEN l.side = 'D' THEN l.amount ELSE -l.amount END * r.close_rate) AS DECIMAL(19, 4)) AS balance_eur,
           COUNT(*) AS line_count
    FROM ledger_period_lines AS l
    JOIN ledger_monthly_rates AS r
      ON r.period_month = trunc(l.entry_date, 'MM') AND r.currency_code = l.currency_code
    GROUP BY trunc(l.entry_date, 'MM'), l.entity_id, l.account_id
) AS b
JOIN ledger_entities AS e ON e.entity_id = b.entity_id
JOIN ledger_accounts AS a ON a.account_id = b.account_id
