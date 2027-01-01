-- support_portal.sql
-- Cloud Support Portal schema extension layered strictly AFTER
-- schema/migrations/0001_retcon_core.sql and demo/schema/support_swarm.sql.
--
-- Does NOT alter Customers or remove existing columns/indexes.
-- Adds tracked business tables in the default schema and untracked operational
-- tables in the `portal` named schema (excluded from retcon.TrackedTables, with
-- no RetconStepId/RetconCommitTs).

-- ---------------------------------------------------------------------------
-- 1. Additive columns on existing tracked business tables
-- ---------------------------------------------------------------------------

ALTER TABLE Tickets ADD COLUMN OrderId STRING(64);
ALTER TABLE Tickets ADD COLUMN Queue STRING(32);
ALTER TABLE Tickets ADD COLUMN Priority STRING(16);
ALTER TABLE Tickets ADD COLUMN Category STRING(64);
ALTER TABLE Tickets ADD COLUMN OwnerKind STRING(16);
ALTER TABLE Tickets ADD COLUMN OwnerId STRING(128);
ALTER TABLE Tickets ADD COLUMN RunTag STRING(64);
ALTER TABLE Tickets ADD COLUMN UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true);

ALTER TABLE Orders ADD COLUMN Currency STRING(8);
ALTER TABLE Orders ADD COLUMN Carrier STRING(64);
ALTER TABLE Orders ADD COLUMN TrackingNumber STRING(64);
ALTER TABLE Orders ADD COLUMN OrderedAt TIMESTAMP;
ALTER TABLE Orders ADD COLUMN DeliveredAt TIMESTAMP;

-- ---------------------------------------------------------------------------
-- 2. New tracked business tables (default schema, inline tracking)
-- ---------------------------------------------------------------------------

CREATE TABLE OrderItems (
  OrderId STRING(64) NOT NULL,
  ItemId STRING(64) NOT NULL,
  Sku STRING(64),
  Title STRING(256),
  Variant STRING(128),
  Quantity INT64,
  UnitPriceCents INT64,
  Currency STRING(8),
  ImageSlug STRING(64),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (OrderId, ItemId);

ALTER TABLE OrderItems ADD COLUMN PackedQuantity INT64;  -- NULL means fully packed

CREATE TABLE ShipmentEvents (
  EventId STRING(64) NOT NULL,
  OrderId STRING(64) NOT NULL,
  Status STRING(32),
  Location STRING(128),
  Summary STRING(512),
  OccurredAt TIMESTAMP,
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (EventId);

CREATE INDEX ShipmentEventsByOrder ON ShipmentEvents(OrderId, OccurredAt);

CREATE TABLE CaseMessages (
  MessageId STRING(64) NOT NULL,
  TicketId STRING(64) NOT NULL,
  AuthorKind STRING(16),
  AuthorId STRING(128),
  AuthorName STRING(128),
  Visibility STRING(16),
  Body STRING(MAX),
  CitedFacts JSON,
  CreatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (MessageId);

CREATE INDEX CaseMessagesByTicket ON CaseMessages(TicketId, CreatedAt);

CREATE TABLE WorkReceipts (
  WorkId STRING(64) NOT NULL,
  TicketId STRING(64) NOT NULL,
  AgentId STRING(64) NOT NULL,
  StepKind STRING(32),
  CompletedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (WorkId);

CREATE TABLE Payments (
  PaymentId STRING(64) NOT NULL,
  OrderId STRING(64) NOT NULL,
  CustomerId STRING(64),
  Kind STRING(16),  -- CHARGE | AUTH_HOLD
  AmountCents INT64,
  Currency STRING(8),
  Status STRING(16),  -- CAPTURED | PENDING | VOIDED
  CreatedAt TIMESTAMP,
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (PaymentId);

CREATE INDEX PaymentsByOrder ON Payments(OrderId);

CREATE TABLE LoyaltyLedger (
  EntryId STRING(64) NOT NULL,
  CustomerId STRING(64) NOT NULL,
  OrderId STRING(64),
  Kind STRING(16),  -- EARN | ADJUST
  Points INT64,
  Note STRING(256),
  CreatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (EntryId);

CREATE INDEX LoyaltyLedgerByCustomer ON LoyaltyLedger(CustomerId);

CREATE TABLE Fulfillments (
  FulfillmentId STRING(64) NOT NULL,
  OrderId STRING(64) NOT NULL,
  ItemId STRING(64),
  TicketId STRING(64),
  Kind STRING(24),  -- REPLACEMENT | RETURN_LABEL | EXCHANGE
  Sku STRING(64),
  Variant STRING(128),
  Status STRING(24),  -- CREATED
  CreatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (FulfillmentId);

CREATE INDEX FulfillmentsByOrder ON Fulfillments(OrderId);

-- ---------------------------------------------------------------------------
-- 3. Additional indexes on Tickets
-- ---------------------------------------------------------------------------

CREATE INDEX TicketsByQueueUpdated ON Tickets(Queue, UpdatedAt DESC);
CREATE INDEX TicketsByOrder ON Tickets(OrderId);
CREATE INDEX TicketsByRunTag ON Tickets(RunTag);

-- ---------------------------------------------------------------------------
-- 4. Untracked operational schema `portal` (controller-owned state)
-- ---------------------------------------------------------------------------

CREATE SCHEMA portal;

CREATE TABLE portal.Meta (
  Key STRING(64) NOT NULL,
  Value STRING(MAX),
  UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (Key);

CREATE TABLE portal.Runs (
  RunId STRING(64) NOT NULL,
  Mode STRING(16),
  Status STRING(16),
  Prefix STRING(64),
  CreatedBy STRING(128),
  DurationSeconds INT64,
  MaxModelAttempts INT64,
  UsedModelAttempts INT64 NOT NULL,
  TargetWorkers INT64,
  StartedAt TIMESTAMP,
  ExpiresAt TIMESTAMP,
  StoppedAt TIMESTAMP,
  Archived BOOL NOT NULL,
  Metadata JSON,
  UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (RunId);

CREATE TABLE portal.CaseControl (
  TicketId STRING(64) NOT NULL,
  RunId STRING(64),
  Version INT64 NOT NULL,
  ControlState STRING(24) NOT NULL,
  ActiveWorkId STRING(64),
  AssignedHuman STRING(128),
  MaxModelAttempts INT64 NOT NULL,
  UsedModelAttempts INT64 NOT NULL,
  Archived BOOL NOT NULL,
  UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TicketId);

CREATE TABLE portal.WorkItems (
  WorkId STRING(64) NOT NULL,
  RunId STRING(64),
  TicketId STRING(64) NOT NULL,
  Role STRING(32) NOT NULL,
  AgentId STRING(64) NOT NULL,
  ConvRunId STRING(64) NOT NULL,
  Priority INT64 NOT NULL,
  Status STRING(24) NOT NULL,
  HandoffId STRING(64),
  DependsOnStepId STRING(36),
  DependsOnWorkIds JSON,
  PauseAfterRead BOOL NOT NULL,
  ReleaseRequested BOOL NOT NULL,
  PayloadRef JSON,
  LeaseOwner STRING(128),
  LeaseToken STRING(64),
  LeaseExpiresAt TIMESTAMP,
  SlotId INT64,
  TurnId STRING(64),
  StepId STRING(36),
  Stage STRING(32),
  AttemptCount INT64 NOT NULL,
  MaxAttempts INT64 NOT NULL,
  LastError STRING(1024),
  CreatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  StartedAt TIMESTAMP,
  FinishedAt TIMESTAMP,
  UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (WorkId);

CREATE INDEX portal.WorkItemsByStatus ON portal.WorkItems(Status, Priority DESC, CreatedAt);
CREATE INDEX portal.WorkItemsByTicket ON portal.WorkItems(TicketId, CreatedAt);
CREATE INDEX portal.WorkItemsByRun ON portal.WorkItems(RunId);

CREATE TABLE portal.WorkerSlots (
  SlotId INT64 NOT NULL,
  WorkId STRING(64),
  LeaseToken STRING(64),
  LeaseOwner STRING(128),
  AgentId STRING(64),
  Role STRING(32),
  TicketId STRING(64),
  AcquiredAt TIMESTAMP,
  ExpiresAt TIMESTAMP,
  UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (SlotId);

CREATE TABLE portal.BudgetCounters (
  ScopeKey STRING(128) NOT NULL,
  MaxAttempts INT64 NOT NULL,
  UsedAttempts INT64 NOT NULL,
  InputTokens INT64 NOT NULL,
  OutputTokens INT64 NOT NULL,
  ThrottledCount INT64 NOT NULL,
  FailedCount INT64 NOT NULL,
  UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (ScopeKey);

CREATE TABLE portal.TaskOutbox (
  OutboxId STRING(64) NOT NULL,
  WorkId STRING(64) NOT NULL,
  TaskName STRING(128) NOT NULL,
  ScheduleAt TIMESTAMP,
  Status STRING(16) NOT NULL,
  Attempts INT64 NOT NULL,
  CreatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  DispatchedAt TIMESTAMP
) PRIMARY KEY (OutboxId);

CREATE INDEX portal.TaskOutboxByStatus ON portal.TaskOutbox(Status, ScheduleAt);

CREATE TABLE portal.IdempotencyKeys (
  KeyHash STRING(128) NOT NULL,
  Route STRING(128) NOT NULL,
  Actor STRING(128) NOT NULL,
  StatusCode INT64 NOT NULL,
  ResponseJson JSON,
  CreatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (KeyHash),
  ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL 7 DAY));

CREATE TABLE portal.ActivityEvents (
  EventId STRING(64) NOT NULL,
  SeqTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  Kind STRING(32) NOT NULL,
  TicketId STRING(64),
  RunId STRING(64),
  AgentId STRING(64),
  StepId STRING(36),
  IncidentId STRING(36),
  Summary STRING(256),
  Meta JSON
) PRIMARY KEY (EventId);

CREATE INDEX portal.ActivityBySeq ON portal.ActivityEvents(SeqTs DESC, EventId DESC);
