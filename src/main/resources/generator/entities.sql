-- Legal entities of the invented group: few and fixed, so they are plain data.
SELECT CAST(entity_id AS SMALLINT) AS entity_id, entity_code, name, country_code, functional_currency
FROM VALUES
    (1, 'IT01', 'Ledger Italia Srl',        'IT', 'EUR'),
    (2, 'DE01', 'Ledger Deutschland GmbH',  'DE', 'EUR'),
    (3, 'FR01', 'Ledger France SAS',        'FR', 'EUR'),
    (4, 'ES01', 'Ledger Espana SL',         'ES', 'EUR'),
    (5, 'UK01', 'Ledger UK Ltd',            'GB', 'GBP'),
    (6, 'US01', 'Ledger USA Inc',           'US', 'USD'),
    (7, 'CH01', 'Ledger Schweiz AG',        'CH', 'CHF'),
    (8, 'PL01', 'Ledger Polska Sp z o o',   'PL', 'PLN')
AS t(entity_id, entity_code, name, country_code, functional_currency)
