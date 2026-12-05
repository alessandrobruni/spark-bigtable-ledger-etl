-- Journal lines, built from a range of entry ids (view entry_ids).
-- Every random-looking value is a hash of (seed, entry id, salt): the data is the same on every run
-- and does not depend on the number of cores or partitions.

WITH entries AS (
    SELECT id AS entry_id,
           pmod(xxhash64(:seed, id, 'kind'), 100)                                              AS kind_draw,
           CAST(pmod(xxhash64(:seed, id, 'entity'), :entity_count) + 1 AS SMALLINT)            AS entity_id,
           date_add(:start_date, CAST(pmod(xxhash64(:seed, id, 'day'), :days) AS INT))         AS entry_date,
           CAST((pmod(xxhash64(:seed, id, 'amount'), 500000) + 1000) / 100 AS DECIMAL(19, 4))  AS net_amount,
           element_at(array(4.00, 10.00, 22.00), CAST(pmod(xxhash64(:seed, id, 'vat'), 3) + 1 AS INT)) AS vat_draw
    FROM entry_ids
),

-- Kind of entry, with fixed weights: sales 35%, purchases 30%, payments 30%, salaries 5%.
kinds AS (
    SELECT *,
           CASE
               WHEN kind_draw < 20 THEN 'SALE_PRODUCT'
               WHEN kind_draw < 35 THEN 'SALE_SERVICE'
               WHEN kind_draw < 50 THEN 'PURCHASE_GOODS'
               WHEN kind_draw < 55 THEN 'PURCHASE_RENT'
               WHEN kind_draw < 60 THEN 'PURCHASE_UTILITIES'
               WHEN kind_draw < 65 THEN 'PURCHASE_IT'
               WHEN kind_draw < 80 THEN 'CUSTOMER_PAYMENT'
               WHEN kind_draw < 95 THEN 'SUPPLIER_PAYMENT'
               ELSE 'SALARIES'
           END AS kind
    FROM entries
),

-- Sales and purchases carry VAT; payments and salaries do not.
vat AS (
    SELECT *,
           CASE WHEN kind LIKE 'SALE%' OR kind LIKE 'PURCHASE%' THEN CAST(vat_draw AS DECIMAL(5, 2)) END AS vat_rate
    FROM kinds
),

-- Gross = net + VAT, so every entry balances by construction.
amounts AS (
    SELECT *,
           CAST(round(net_amount * coalesce(vat_rate, 0) / 100, 2) AS DECIMAL(19, 4)) AS vat_amount
    FROM vat
),

-- Posting rules: which lines each kind of entry produces (line number, account, side, amount).
posting_rules AS (
    SELECT * FROM VALUES
        ('SALE_PRODUCT',       0, 1100, 'D', 'GROSS'),
        ('SALE_PRODUCT',       1, 4000, 'C', 'NET'),
        ('SALE_PRODUCT',       2, 2100, 'C', 'VAT'),
        ('SALE_SERVICE',       0, 1100, 'D', 'GROSS'),
        ('SALE_SERVICE',       1, 4100, 'C', 'NET'),
        ('SALE_SERVICE',       2, 2100, 'C', 'VAT'),
        ('PURCHASE_GOODS',     0, 5000, 'D', 'NET'),
        ('PURCHASE_GOODS',     1, 1200, 'D', 'VAT'),
        ('PURCHASE_GOODS',     2, 2000, 'C', 'GROSS'),
        ('PURCHASE_RENT',      0, 5200, 'D', 'NET'),
        ('PURCHASE_RENT',      1, 1200, 'D', 'VAT'),
        ('PURCHASE_RENT',      2, 2000, 'C', 'GROSS'),
        ('PURCHASE_UTILITIES', 0, 5300, 'D', 'NET'),
        ('PURCHASE_UTILITIES', 1, 1200, 'D', 'VAT'),
        ('PURCHASE_UTILITIES', 2, 2000, 'C', 'GROSS'),
        ('PURCHASE_IT',        0, 5400, 'D', 'NET'),
        ('PURCHASE_IT',        1, 1200, 'D', 'VAT'),
        ('PURCHASE_IT',        2, 2000, 'C', 'GROSS'),
        ('CUSTOMER_PAYMENT',   0, 1000, 'D', 'GROSS'),
        ('CUSTOMER_PAYMENT',   1, 1100, 'C', 'GROSS'),
        ('SUPPLIER_PAYMENT',   0, 2000, 'D', 'GROSS'),
        ('SUPPLIER_PAYMENT',   1, 1000, 'C', 'GROSS'),
        ('SALARIES',           0, 5100, 'D', 'GROSS'),
        ('SALARIES',           1, 1000, 'C', 'GROSS')
    AS t(kind, line_no, account_id, side, amount_type)
)

SELECT a.entry_id * 3 + r.line_no                                     AS line_id,
       a.entry_id,
       a.entry_date,
       a.entity_id,
       CAST(r.account_id AS INT)                                      AS account_id,
       r.side,
       e.functional_currency                                          AS currency_code,
       CASE r.amount_type
           WHEN 'NET' THEN a.net_amount
           WHEN 'VAT' THEN a.vat_amount
           ELSE a.net_amount + a.vat_amount
       END                                                            AS amount,
       CASE WHEN r.amount_type IN ('NET', 'VAT') THEN a.vat_rate END  AS vat_rate
FROM amounts AS a
JOIN posting_rules AS r ON r.kind = a.kind
JOIN source_entity AS e ON e.entity_id = a.entity_id
