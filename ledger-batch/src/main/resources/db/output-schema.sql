-- Output schema (out). Idempotent: creates only the tables that are missing.
-- The tables are heaps (no clustered index): bulk loads are fastest without indexes,
-- which are created after the load in FULL mode.

-- Debit and credit totals per entity, account and month, in the entity's currency and in EUR.
IF OBJECT_ID('out.trial_balance', 'U') IS NULL
CREATE TABLE out.trial_balance (
    period_month   DATE           NOT NULL,   -- first day of the month
    entity_id      SMALLINT       NOT NULL,
    account_id     INT            NOT NULL,
    currency_code  CHAR(3)        NOT NULL,
    debit_total    DECIMAL(19, 4) NOT NULL,
    credit_total   DECIMAL(19, 4) NOT NULL,
    balance        DECIMAL(19, 4) NOT NULL,   -- debit - credit
    balance_eur    DECIMAL(19, 4) NOT NULL    -- converted at the month-end rate
);

-- Revenue, expenses and net income per entity and month.
IF OBJECT_ID('out.income_statement', 'U') IS NULL
CREATE TABLE out.income_statement (
    period_month   DATE           NOT NULL,
    entity_id      SMALLINT       NOT NULL,
    currency_code  CHAR(3)        NOT NULL,
    revenue        DECIMAL(19, 4) NOT NULL,
    expenses       DECIMAL(19, 4) NOT NULL,
    net_income     DECIMAL(19, 4) NOT NULL,
    net_income_eur DECIMAL(19, 4) NOT NULL    -- converted at the monthly average rate
);

-- Assets, liabilities and equity at the end of each month (cumulative balances).
IF OBJECT_ID('out.balance_sheet', 'U') IS NULL
CREATE TABLE out.balance_sheet (
    period_end     DATE           NOT NULL,   -- last day of the month
    entity_id      SMALLINT       NOT NULL,
    currency_code  CHAR(3)        NOT NULL,
    assets         DECIMAL(19, 4) NOT NULL,
    liabilities    DECIMAL(19, 4) NOT NULL,
    equity         DECIMAL(19, 4) NOT NULL,   -- includes the cumulative net income
    assets_eur     DECIMAL(19, 4) NOT NULL    -- converted at the month-end rate
);

-- VAT per entity, month and rate: sales VAT collected, purchase VAT paid, balance due.
IF OBJECT_ID('out.vat_summary', 'U') IS NULL
CREATE TABLE out.vat_summary (
    period_month      DATE           NOT NULL,
    entity_id         SMALLINT       NOT NULL,
    vat_rate          DECIMAL(5, 2)  NOT NULL,
    currency_code     CHAR(3)        NOT NULL,
    taxable_sales     DECIMAL(19, 4) NOT NULL,
    output_vat        DECIMAL(19, 4) NOT NULL,
    taxable_purchases DECIMAL(19, 4) NOT NULL,
    input_vat         DECIMAL(19, 4) NOT NULL,
    vat_due           DECIMAL(19, 4) NOT NULL  -- output_vat - input_vat
);

-- Every journal line with its amount in EUR at the daily rate: the detail-level fact table (about 1 million rows).
IF OBJECT_ID('out.journal_line_eur', 'U') IS NULL
CREATE TABLE out.journal_line_eur (
    period_month   DATE           NOT NULL,   -- first day of the month of entry_date
    line_id        BIGINT         NOT NULL,
    entry_id       BIGINT         NOT NULL,
    entry_date     DATE           NOT NULL,
    entity_id      SMALLINT       NOT NULL,
    account_id     INT            NOT NULL,
    side           CHAR(1)        NOT NULL,   -- D = debit, C = credit
    currency_code  CHAR(3)        NOT NULL,
    amount         DECIMAL(19, 4) NOT NULL,   -- in the line's currency
    rate_to_eur    DECIMAL(18, 8) NOT NULL,   -- daily rate of entry_date
    amount_eur     DECIMAL(19, 4) NOT NULL,
    vat_rate       DECIMAL(5, 2)  NULL
);

-- One row per computation and run: what was written and how long it took.
IF OBJECT_ID('out.job_audit', 'U') IS NULL
CREATE TABLE out.job_audit (
    job_execution_id  BIGINT        NOT NULL,
    computation       VARCHAR(40)   NOT NULL,
    load_mode         VARCHAR(10)   NOT NULL,
    period            CHAR(7)       NULL,
    status            VARCHAR(10)   NOT NULL,
    rows_written      BIGINT        NOT NULL,
    duration_ms       BIGINT        NOT NULL,
    finished_at       DATETIME2(3)  NOT NULL
);
