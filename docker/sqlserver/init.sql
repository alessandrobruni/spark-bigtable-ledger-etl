-- Idempotent bootstrap: safe to run on every "docker compose up".

IF DB_ID('ledger') IS NULL
    CREATE DATABASE ledger;
GO

-- Simple recovery keeps the transaction log small during bulk loads (local benchmarks only).
ALTER DATABASE ledger SET RECOVERY SIMPLE;
GO

USE ledger;
GO

IF SCHEMA_ID('src') IS NULL EXEC('CREATE SCHEMA src');    -- source data (generated)
IF SCHEMA_ID('out') IS NULL EXEC('CREATE SCHEMA out');    -- job output
IF SCHEMA_ID('batch') IS NULL EXEC('CREATE SCHEMA batch'); -- Spring Batch metadata
GO

IF SUSER_ID('ledger_app') IS NULL
    CREATE LOGIN ledger_app WITH PASSWORD = '$(APP_PASSWORD)', CHECK_POLICY = OFF;
GO

-- Default schema "batch": Spring Batch creates its unqualified BATCH_* tables there.
-- Application tables are always schema-qualified (src.*, out.*).
IF USER_ID('ledger_app') IS NULL
    CREATE USER ledger_app FOR LOGIN ledger_app WITH DEFAULT_SCHEMA = batch;
GO

ALTER ROLE db_owner ADD MEMBER ledger_app;
GO

PRINT 'ledger database ready';
GO
