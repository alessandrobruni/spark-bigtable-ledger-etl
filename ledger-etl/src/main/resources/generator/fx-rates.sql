-- One rate per day and currency, expressed in EUR.
-- EUR has rate 1 too, so every currency used by an entity has a rate and no special case is needed.
-- Each rate moves smoothly around a base value (a sine wave): same dates, same rates.
SELECT d.rate_date,
       c.currency_code,
       CAST(c.base_rate * (1 + c.swing * sin(datediff(d.rate_date, :start_date) / 30.0)) AS DECIMAL(18, 8)) AS rate_to_eur
FROM (SELECT explode(sequence(:start_date, :end_date, INTERVAL 1 DAY)) AS rate_date) AS d
CROSS JOIN VALUES
    ('EUR', 1.0000, 0.00),
    ('GBP', 1.1700, 0.03),
    ('USD', 0.9200, 0.05),
    ('CHF', 1.0500, 0.02),
    ('PLN', 0.2300, 0.04)
AS c(currency_code, base_rate, swing)
