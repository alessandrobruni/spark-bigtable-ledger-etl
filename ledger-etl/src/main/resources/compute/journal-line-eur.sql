-- Every journal line with its amount in EUR at the daily rate of its entry date.
-- A detail-level output (about 1 million rows in FULL mode): here the write method makes a difference.
-- The columns are in the same order as out.journal_line_eur: the driver's bulk copy needs that.
-- BROADCAST(f): copy the small fx table to every task and keep the journal lines' partitions,
-- so the write runs with several connections instead of one.
SELECT /*+ BROADCAST(f) */
       trunc(l.entry_date, 'MM')                        AS period_month,
       l.line_id,
       l.entry_id,
       l.entry_date,
       l.entity_id,
       l.account_id,
       l.side,
       l.currency_code,
       CAST(l.amount AS DECIMAL(19, 4))                 AS amount,
       CAST(f.rate_to_eur AS DECIMAL(18, 8))            AS rate_to_eur,
       CAST(l.amount * f.rate_to_eur AS DECIMAL(19, 4)) AS amount_eur,
       CAST(l.vat_rate AS DECIMAL(5, 2))                AS vat_rate
FROM ledger_period_lines AS l
JOIN ledger_fx AS f ON f.rate_date = l.entry_date AND f.currency_code = l.currency_code
