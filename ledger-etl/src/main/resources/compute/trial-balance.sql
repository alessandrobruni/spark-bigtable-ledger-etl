-- Debit and credit totals per month, entity and account, and the balance in EUR at the month-end rate.
SELECT t.period_month,
       t.entity_id,
       t.account_id,
       t.currency_code,
       CAST(t.debit_total AS DECIMAL(19, 4))                                  AS debit_total,
       CAST(t.credit_total AS DECIMAL(19, 4))                                 AS credit_total,
       CAST(t.debit_total - t.credit_total AS DECIMAL(19, 4))                 AS balance,
       CAST((t.debit_total - t.credit_total) * r.close_rate AS DECIMAL(19, 4)) AS balance_eur
FROM (
    SELECT trunc(l.entry_date, 'MM') AS period_month,
           l.entity_id,
           l.account_id,
           l.currency_code,
           SUM(CASE WHEN l.side = 'D' THEN l.amount ELSE 0 END) AS debit_total,
           SUM(CASE WHEN l.side = 'C' THEN l.amount ELSE 0 END) AS credit_total
    FROM ledger_period_lines AS l
    GROUP BY trunc(l.entry_date, 'MM'), l.entity_id, l.account_id, l.currency_code
) AS t
JOIN ledger_monthly_rates AS r ON r.period_month = t.period_month AND r.currency_code = t.currency_code
