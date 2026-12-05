-- A small chart of accounts. The type decides the statement:
-- ASSET / LIABILITY / EQUITY -> balance sheet, REVENUE / EXPENSE -> income statement.
SELECT CAST(account_id AS INT) AS account_id, account_code, name, account_type
FROM VALUES
    (1000, '1000', 'Cash',                'ASSET'),
    (1100, '1100', 'Accounts receivable', 'ASSET'),
    (1200, '1200', 'VAT receivable',      'ASSET'),
    (1500, '1500', 'Equipment',           'ASSET'),
    (2000, '2000', 'Accounts payable',    'LIABILITY'),
    (2100, '2100', 'VAT payable',         'LIABILITY'),
    (3000, '3000', 'Share capital',       'EQUITY'),
    (3100, '3100', 'Retained earnings',   'EQUITY'),
    (4000, '4000', 'Product sales',       'REVENUE'),
    (4100, '4100', 'Service revenue',     'REVENUE'),
    (5000, '5000', 'Cost of goods sold',  'EXPENSE'),
    (5100, '5100', 'Salaries',            'EXPENSE'),
    (5200, '5200', 'Rent',                'EXPENSE'),
    (5300, '5300', 'Utilities',           'EXPENSE'),
    (5400, '5400', 'IT services',         'EXPENSE')
AS t(account_id, account_code, name, account_type)
