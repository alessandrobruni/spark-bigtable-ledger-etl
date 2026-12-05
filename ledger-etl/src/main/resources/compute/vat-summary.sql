-- VAT per month, entity and rate.
-- Sales: taxable base on revenue lines, VAT on account 2100 (VAT payable).
-- Purchases: taxable base on expense lines, VAT on account 1200 (VAT receivable).
SELECT trunc(l.entry_date, 'MM') AS period_month,
       l.entity_id,
       l.vat_rate,
       l.currency_code,
       CAST(SUM(CASE WHEN a.account_type = 'REVENUE' THEN l.amount ELSE 0 END) AS DECIMAL(19, 4)) AS taxable_sales,
       CAST(SUM(CASE WHEN a.account_code = '2100' THEN l.amount ELSE 0 END) AS DECIMAL(19, 4))    AS output_vat,
       CAST(SUM(CASE WHEN a.account_type = 'EXPENSE' THEN l.amount ELSE 0 END) AS DECIMAL(19, 4)) AS taxable_purchases,
       CAST(SUM(CASE WHEN a.account_code = '1200' THEN l.amount ELSE 0 END) AS DECIMAL(19, 4))    AS input_vat,
       CAST(SUM(CASE WHEN a.account_code = '2100' THEN l.amount
                     WHEN a.account_code = '1200' THEN -l.amount
                     ELSE 0 END) AS DECIMAL(19, 4))                                              AS vat_due
FROM ledger_period_lines AS l
JOIN ledger_accounts AS a ON a.account_id = l.account_id
WHERE l.vat_rate IS NOT NULL
GROUP BY trunc(l.entry_date, 'MM'), l.entity_id, l.vat_rate, l.currency_code
