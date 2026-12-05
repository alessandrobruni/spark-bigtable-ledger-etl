-- Revenue and expenses per month and entity, and the net income in EUR at the monthly average rate.
SELECT t.period_month,
       t.entity_id,
       t.currency_code,
       CAST(t.revenue AS DECIMAL(19, 4))                            AS revenue,
       CAST(t.expenses AS DECIMAL(19, 4))                           AS expenses,
       CAST(t.revenue - t.expenses AS DECIMAL(19, 4))               AS net_income,
       CAST((t.revenue - t.expenses) * r.avg_rate AS DECIMAL(19, 4)) AS net_income_eur
FROM (
    SELECT trunc(l.entry_date, 'MM') AS period_month,
           l.entity_id,
           l.currency_code,
           -- Revenue accounts grow with credits, expense accounts with debits.
           SUM(CASE WHEN a.account_type = 'REVENUE' THEN CASE WHEN l.side = 'C' THEN l.amount ELSE -l.amount END ELSE 0 END) AS revenue,
           SUM(CASE WHEN a.account_type = 'EXPENSE' THEN CASE WHEN l.side = 'D' THEN l.amount ELSE -l.amount END ELSE 0 END) AS expenses
    FROM ledger_period_lines AS l
    JOIN ledger_accounts AS a ON a.account_id = l.account_id
    WHERE a.account_type IN ('REVENUE', 'EXPENSE')
    GROUP BY trunc(l.entry_date, 'MM'), l.entity_id, l.currency_code
) AS t
JOIN ledger_monthly_rates AS r ON r.period_month = t.period_month AND r.currency_code = t.currency_code
