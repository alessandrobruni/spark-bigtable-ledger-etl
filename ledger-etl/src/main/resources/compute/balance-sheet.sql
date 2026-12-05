-- Cumulative assets, liabilities and equity at each month end.
-- Equity includes the cumulative net income, so assets = liabilities + equity whenever every entry balances.
WITH signed AS (
    -- Debit-positive amounts: assets grow with debits; liabilities, equity and income with credits.
    SELECT trunc(l.entry_date, 'MM') AS period_month,
           l.entity_id,
           l.currency_code,
           a.account_type,
           CASE WHEN l.side = 'D' THEN l.amount ELSE -l.amount END AS debit_amount
    FROM ledger_lines AS l
    JOIN ledger_accounts AS a ON a.account_id = l.account_id
),
monthly AS (
    SELECT period_month,
           entity_id,
           currency_code,
           SUM(CASE WHEN account_type = 'ASSET' THEN debit_amount ELSE 0 END)                            AS asset_change,
           SUM(CASE WHEN account_type = 'LIABILITY' THEN -debit_amount ELSE 0 END)                       AS liability_change,
           SUM(CASE WHEN account_type IN ('EQUITY', 'REVENUE', 'EXPENSE') THEN -debit_amount ELSE 0 END) AS equity_change
    FROM signed
    GROUP BY period_month, entity_id, currency_code
),
cumulative AS (
    SELECT period_month,
           entity_id,
           currency_code,
           SUM(asset_change)     OVER running AS assets,
           SUM(liability_change) OVER running AS liabilities,
           SUM(equity_change)    OVER running AS equity
    FROM monthly
    WINDOW running AS (PARTITION BY entity_id ORDER BY period_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
SELECT last_day(c.period_month)                         AS period_end,
       c.entity_id,
       c.currency_code,
       CAST(c.assets AS DECIMAL(19, 4))                 AS assets,
       CAST(c.liabilities AS DECIMAL(19, 4))            AS liabilities,
       CAST(c.equity AS DECIMAL(19, 4))                 AS equity,
       CAST(c.assets * r.close_rate AS DECIMAL(19, 4))  AS assets_eur
FROM cumulative AS c
JOIN ledger_monthly_rates AS r ON r.period_month = c.period_month AND r.currency_code = c.currency_code
