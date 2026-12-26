-- 0001_retcon_core.sql
-- Core Retcon lineage, quarantine, escrow, review, drift, queue, property graph,
-- and change stream schema.
--
-- Core tables, indexes, and the property graph live inside the `retcon` named schema.
-- Queues (`retcon_HandoffQueue`, `retcon_ActionQueue`) and the change stream
-- (`RetconChanges`) remain at top level because Cloud Spanner does not currently
-- support queues or change streams inside named schemas, nor cross-schema interleaving
-- (see docs/spanner-notes.md and D18).

ALTER DATABASE `${DATABASE}` SET OPTIONS (version_retention_period = '7d');

CREATE SCHEMA retcon;

CREATE TABLE retcon.AgentSteps (
  StepId STRING(36) NOT NULL,
  AgentId STRING(64) NOT NULL,
  RunId STRING(64) NOT NULL,
  TurnSeq INT64 NOT NULL,
  Kind STRING(16) NOT NULL,            -- AGENT | HUMAN | RETCON | IMPORT
  PrevStepId STRING(36),
  SnapshotTs TIMESTAMP,                -- snapshot the step read (D6)
  CommitTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  Status STRING(16) NOT NULL,          -- CLEAN | QUARANTINED
  IncidentId STRING(36),
  QuarantinedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  CONSTRAINT StepKindCheck CHECK (Kind IN ('AGENT','HUMAN','RETCON','IMPORT')),
  CONSTRAINT StepStatusCheck CHECK (Status IN ('CLEAN','QUARANTINED'))
) PRIMARY KEY (StepId);

CREATE UNIQUE INDEX retcon.AgentStepsByConversation ON retcon.AgentSteps(AgentId, RunId, TurnSeq);
CREATE NULL_FILTERED INDEX retcon.AgentStepsByIncident ON retcon.AgentSteps(IncidentId);

CREATE TABLE retcon.RowWrites (
  StepId STRING(36) NOT NULL,
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  Op STRING(8) NOT NULL,               -- INSERT | UPDATE | DELETE
  CommitTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (StepId, TableName, RowKey), INTERLEAVE IN PARENT retcon.AgentSteps ON DELETE NO ACTION;

CREATE INDEX retcon.RowWritesByRow ON retcon.RowWrites(TableName, RowKey, CommitTs) STORING (Op);

CREATE TABLE retcon.StepInputs (       -- causal edges: SourceStepId fed StepId
  SourceStepId STRING(36) NOT NULL,    -- 'untracked' if the row had no RetconStepId
  StepId STRING(36) NOT NULL,
  Kind STRING(8) NOT NULL,             -- READ | TURN | HANDOFF
  TableName STRING(260) NOT NULL,      -- '' unless READ
  RowKey STRING(1024) NOT NULL,        -- READ: row key; TURN: StepId; HANDOFF: HandoffId
  SnapshotTs TIMESTAMP NOT NULL
) PRIMARY KEY (SourceStepId, StepId, Kind, TableName, RowKey);

CREATE INDEX retcon.StepInputsByRow ON retcon.StepInputs(TableName, RowKey, SnapshotTs);
CREATE INDEX retcon.StepInputsByStep ON retcon.StepInputs(StepId);

CREATE TABLE retcon.StepScopes (
  StepId STRING(36) NOT NULL,
  ScopeSeq INT64 NOT NULL,
  TableName STRING(260) NOT NULL,
  Kind STRING(16) NOT NULL,            -- GET | QUERY | AGGREGATE | VECTOR | SQL
  Filters JSON NOT NULL,               -- equality filters only
  RowLimit INT64,
  SnapshotTs TIMESTAMP NOT NULL
) PRIMARY KEY (StepId, ScopeSeq), INTERLEAVE IN PARENT retcon.AgentSteps ON DELETE NO ACTION;

CREATE TABLE retcon.Handoffs (
  HandoffId STRING(36) NOT NULL,
  StepId STRING(36) NOT NULL,          -- step that sent it
  ToAgent STRING(64) NOT NULL,
  Payload JSON NOT NULL,
  Status STRING(16) NOT NULL,          -- QUEUED | CONSUMED | CANCELLED
  ConsumedByStepId STRING(36),
  ReplayOf STRING(36),
  IncidentId STRING(36),
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (HandoffId);

CREATE INDEX retcon.HandoffsByStep ON retcon.Handoffs(StepId);
CREATE NULL_FILTERED INDEX retcon.HandoffsByConsumer ON retcon.Handoffs(ConsumedByStepId);
CREATE UNIQUE NULL_FILTERED INDEX retcon.HandoffsByReplayOf ON retcon.Handoffs(ReplayOf);

CREATE TABLE retcon.EscrowPolicies (
  ActionType STRING(64) NOT NULL,
  RiskTier STRING(16) NOT NULL,        -- LOW | MEDIUM | HIGH
  HoldSeconds INT64 NOT NULL
) PRIMARY KEY (ActionType);

CREATE TABLE retcon.Actions (
  ActionId STRING(36) NOT NULL,        -- also the idempotency key
  StepId STRING(36) NOT NULL,
  ActionType STRING(64) NOT NULL,
  Payload JSON NOT NULL,
  Status STRING(24) NOT NULL,          -- PENDING | SENDING | SENT | CANCELLED | COMPENSATION_REQUIRED
  HoldUntil TIMESTAMP NOT NULL,
  SendingAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  SentAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  IncidentId STRING(36),
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (ActionId);

CREATE INDEX retcon.ActionsByStep ON retcon.Actions(StepId);
CREATE INDEX retcon.ActionsByStatus ON retcon.Actions(Status, SendingAt);

CREATE TABLE retcon.Incidents (
  IncidentId STRING(36) NOT NULL,
  FlaggedStepId STRING(36) NOT NULL,
  Reason STRING(1024),
  FlaggedBy STRING(128) NOT NULL,
  Phase STRING(16) NOT NULL,           -- FLAGGED | CONTAINING | CONTAINED | RESOLVING | REVIEW | RESOLVED
  Sweeps INT64 NOT NULL,
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  ContainedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  ResolvedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (IncidentId);

CREATE UNIQUE INDEX retcon.IncidentsByStep ON retcon.Incidents(FlaggedStepId);

CREATE TABLE retcon.QuarantinedRows (  -- row is poisoned for snapshots in [PoisonTs, RestoredTs)
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  IncidentId STRING(36) NOT NULL,
  PoisonTs TIMESTAMP NOT NULL,
  RestoredTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, RowKey, IncidentId);

CREATE INDEX retcon.QuarantinedRowsByIncident ON retcon.QuarantinedRows(IncidentId);

CREATE TABLE retcon.ReviewItems (
  IncidentId STRING(36) NOT NULL,
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  Reason STRING(24) NOT NULL,          -- OVERLAP | EDITED_INSERT | RETENTION_EXPIRED
  ConflictColumns ARRAY<STRING(128)>,
  BaseImage JSON,
  PoisonImage JSON,
  CurrentImage JSON,
  Status STRING(16) NOT NULL,          -- OPEN | RESOLVED
  Choice STRING(16),                   -- keep_current | restore_base
  ResolvedBy STRING(128),
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  ResolvedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (IncidentId, TableName, RowKey);

CREATE TABLE retcon.DriftEvents (
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  CommitTs TIMESTAMP NOT NULL,
  ModType STRING(8) NOT NULL,
  ServerTransactionId STRING(MAX),
  DetectedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, RowKey, CommitTs);

CREATE TABLE retcon.StreamPartitions (
  StreamName STRING(128) NOT NULL,
  PartitionToken STRING(MAX) NOT NULL,
  ParentTokens ARRAY<STRING(MAX)>,
  StartTs TIMESTAMP NOT NULL,
  Watermark TIMESTAMP NOT NULL,
  State STRING(16) NOT NULL            -- CREATED | RUNNING | FINISHED
) PRIMARY KEY (StreamName, PartitionToken);

CREATE TABLE retcon.TrackedTables (
  TableName STRING(260) NOT NULL,
  TrackingMode STRING(16) NOT NULL,    -- INLINE | SIDECAR
  AttachedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  CONSTRAINT TrackedTableModeCheck CHECK (TrackingMode IN ('INLINE','SIDECAR'))
) PRIMARY KEY (TableName);

CREATE TABLE retcon.RowHeads (
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  LastStepId STRING(36) NOT NULL,
  LastCommitTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, RowKey);

-- Top-level non-interleaved queues (Spanner disallows queues in named schemas and
-- cross-schema interleaving; kept in sync with retcon.Handoffs / retcon.Actions via
-- transactional Send/Ack).
CREATE QUEUE retcon_HandoffQueue (
  HandoffId STRING(36) NOT NULL,
  Payload JSON NOT NULL                -- {"to_agent": "..."} only
) PRIMARY KEY (HandoffId);

CREATE QUEUE retcon_ActionQueue (
  ActionId STRING(36) NOT NULL,
  Payload JSON NOT NULL                -- {"action_type": "..."} only
) PRIMARY KEY (ActionId);

CREATE PROPERTY GRAPH retcon.RetconGraph
  NODE TABLES (
    retcon.AgentSteps KEY (StepId) LABEL Step PROPERTIES (StepId, AgentId, RunId, Kind, Status, IncidentId, CommitTs),
    retcon.RowWrites AS WrittenRows KEY (StepId, TableName, RowKey) LABEL WrittenRow PROPERTIES (TableName, RowKey, Op, CommitTs),
    retcon.Handoffs KEY (HandoffId) LABEL Handoff PROPERTIES (HandoffId, ToAgent, Status),
    retcon.Actions KEY (ActionId) LABEL Action PROPERTIES (ActionId, ActionType, Status)
  )
  EDGE TABLES (
    retcon.StepInputs AS Fed KEY (SourceStepId, StepId, Kind, TableName, RowKey)
      SOURCE KEY (SourceStepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (StepId) REFERENCES AgentSteps (StepId)
      LABEL Fed PROPERTIES (Kind, SnapshotTs),
    retcon.RowWrites AS Wrote KEY (StepId, TableName, RowKey)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (StepId, TableName, RowKey) REFERENCES WrittenRows (StepId, TableName, RowKey)
      LABEL Wrote NO PROPERTIES,
    retcon.Handoffs AS SentHandoff KEY (HandoffId)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (HandoffId) REFERENCES Handoffs (HandoffId)
      LABEL SentHandoff NO PROPERTIES,
    retcon.Actions AS QueuedAction KEY (ActionId)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (ActionId) REFERENCES Actions (ActionId)
      LABEL QueuedAction NO PROPERTIES
  );

-- Top-level change stream (Spanner disallows change streams in named schemas).
-- Watches core recovery tables by default; attach/fixture DDL expands this list with
-- opted-in business tables. Never watch retcon.StreamPartitions or retcon.DriftEvents.
CREATE CHANGE STREAM RetconChanges
  FOR retcon.Incidents, retcon.Actions, retcon.ReviewItems, retcon.QuarantinedRows
  OPTIONS (
    retention_period = '7d',
    value_capture_type = 'NEW_ROW_AND_OLD_VALUES'
  );
