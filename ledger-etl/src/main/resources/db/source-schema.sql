-- Source schema (src): an invented general ledger.
-- Idempotent: drops and recreates the tables, used by the data generator before loading.

IF OBJECT_ID('src.journal_line', 'U') IS NOT NULL DROP TABLE src.journal_line;
IF OBJECT_ID('src.fx_rate', 'U') IS NOT NULL DROP TABLE src.fx_rate;
IF OBJECT_ID('src.account', 'U') IS NOT NULL DROP TABLE src.account;
IF OBJECT_ID('src.entity', 'U') IS NOT NULL DROP TABLE src.entity;

-- Legal entities (companies of a group).
CREATE TABLE src.entity (
    entity_id            SMALLINT      NOT NULL,
    entity_code          VARCHAR(10)   NOT NULL,
    name                 NVARCHAR(100) NOT NULL,
    country_code         CHAR(2)       NOT NULL,
    functional_currency  CHAR(3)       NOT NULL,
    CONSTRAINT pk_entity PRIMARY KEY (entity_id),
    CONSTRAINT uq_entity_code UNIQUE (entity_code)
);

-- Chart of accounts. The account type decides which statement the account belongs to:
-- ASSET / LIABILITY / EQUITY -> balance sheet, REVENUE / EXPENSE -> income statement.
CREATE TABLE src.account (
    account_id    INT           NOT NULL,
    account_code  VARCHAR(10)   NOT NULL,
    name          NVARCHAR(100) NOT NULL,
    account_type  VARCHAR(10)   NOT NULL,
    CONSTRAINT pk_account PRIMARY KEY (account_id),
    CONSTRAINT uq_account_code UNIQUE (account_code),
    CONSTRAINT ck_account_type CHECK (account_type IN ('ASSET', 'LIABILITY', 'EQUITY', 'REVENUE', 'EXPENSE'))
);

-- Daily exchange rates to the group currency (EUR).
CREATE TABLE src.fx_rate (
    rate_date      DATE           NOT NULL,
    currency_code  CHAR(3)        NOT NULL,
    rate_to_eur    DECIMAL(18, 8) NOT NULL,
    CONSTRAINT pk_fx_rate PRIMARY KEY (rate_date, currency_code)
);

-- Journal lines. One journal entry (entry_id) has two or more lines and must balance:
-- sum of debits (side = 'D') = sum of credits (side = 'C'). Amounts are always positive.
-- NOTE-> line_id is a dense numeric key: Spark uses it as partitionColumn for parallel JDBC reads.
CREATE TABLE src.journal_line (
    line_id        BIGINT         NOT NULL,
    entry_id       BIGINT         NOT NULL,
    entry_date     DATE           NOT NULL,
    entity_id      SMALLINT       NOT NULL,
    account_id     INT            NOT NULL,
    side           CHAR(1)        NOT NULL,
    currency_code  CHAR(3)        NOT NULL,
    amount         DECIMAL(19, 4) NOT NULL,
    vat_rate       DECIMAL(5, 2)  NULL,      -- only on lines that carry VAT
    CONSTRAINT pk_journal_line PRIMARY KEY CLUSTERED (line_id),
    CONSTRAINT ck_journal_line_side CHECK (side IN ('D', 'C')),
    CONSTRAINT ck_journal_line_amount CHECK (amount >= 0)
);

-- Supports the period filter used in UPDATE mode (one month at a time).
CREATE INDEX ix_journal_line_date_entity ON src.journal_line (entry_date, entity_id);
