-- brownfield_fixture.sql
-- Pure brownfield fixture schema (unrelated to the demo domain) for M6.6 multi-domain E2E verification.
-- Contains ZERO Retcon objects or tracking columns.

CREATE TABLE Accounts (
  AccountId UUID NOT NULL,
  HolderName STRING(256),
  Status STRING(32),
  Balance NUMERIC NOT NULL,
  RiskNote STRING(MAX)
) PRIMARY KEY (AccountId);

CREATE TABLE AccountHolds (
  AccountId UUID NOT NULL,
  HoldId UUID NOT NULL,
  Amount NUMERIC NOT NULL,
  Reason STRING(256)
) PRIMARY KEY (AccountId, HoldId),
  INTERLEAVE IN PARENT Accounts ON DELETE CASCADE;

CREATE TABLE Transfers (
  TransferId UUID NOT NULL,
  FromAccountId UUID NOT NULL,
  ToAccountId UUID NOT NULL,
  Amount NUMERIC NOT NULL,
  Status STRING(32),
  CONSTRAINT FK_Transfers_From FOREIGN KEY (FromAccountId) REFERENCES Accounts(AccountId),
  CONSTRAINT FK_Transfers_To FOREIGN KEY (ToAccountId) REFERENCES Accounts(AccountId)
) PRIMARY KEY (TransferId);

CREATE INDEX TransfersByFrom ON Transfers(FromAccountId);
CREATE INDEX TransfersByTo ON Transfers(ToAccountId);

-- Colliding customer default-schema table (must coexist untouched with retcon.Actions).
CREATE TABLE Actions (
  ActionId STRING(64) NOT NULL,
  Description STRING(256)
) PRIMARY KEY (ActionId);

-- Non-opted-in customer table (must remain completely untouched).
CREATE TABLE LegacyAudit (
  AuditId INT64 NOT NULL,
  Payload STRING(MAX)
) PRIMARY KEY (AuditId);

CREATE SCHEMA ledger;

CREATE TABLE ledger.LedgerEntries (
  AccountId UUID NOT NULL,
  PostedAt TIMESTAMP NOT NULL,
  EntryId UUID NOT NULL,
  Delta NUMERIC NOT NULL,
  Memo STRING(256)
) PRIMARY KEY (AccountId, PostedAt, EntryId);

CREATE TABLE ledger.ComplianceTags (
  TagKey BYTES(16) NOT NULL,
  EffectiveDate DATE NOT NULL,
  Active BOOL NOT NULL,
  Label STRING(128)
) PRIMARY KEY (TagKey, EffectiveDate, Active);
