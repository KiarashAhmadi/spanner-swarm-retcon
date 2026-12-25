-- 0001_retcon_core.sql
-- Core Retcon lineage, quarantine, escrow, review, drift, queue, and property graph schema.

ALTER DATABASE `${DATABASE}` SET OPTIONS (version_retention_period = '7d');

CREATE TABLE AgentSteps (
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

CREATE UNIQUE INDEX AgentStepsByConversation ON AgentSteps(AgentId, RunId, TurnSeq);
CREATE NULL_FILTERED INDEX AgentStepsByIncident ON AgentSteps(IncidentId);

CREATE TABLE RowWrites (
  StepId STRING(36) NOT NULL,
  TableName STRING(128) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  Op STRING(8) NOT NULL,               -- INSERT | UPDATE | DELETE
  CommitTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (StepId, TableName, RowKey), INTERLEAVE IN PARENT AgentSteps ON DELETE NO ACTION;

CREATE INDEX RowWritesByRow ON RowWrites(TableName, RowKey, CommitTs) STORING (Op);

CREATE TABLE StepInputs (              -- causal edges: SourceStepId fed StepId
  SourceStepId STRING(36) NOT NULL,    -- 'untracked' if the row had no RetconStepId
  StepId STRING(36) NOT NULL,
  Kind STRING(8) NOT NULL,             -- READ | TURN | HANDOFF
  TableName STRING(128) NOT NULL,      -- '' unless READ
  RowKey STRING(1024) NOT NULL,        -- READ: row key; TURN: StepId; HANDOFF: HandoffId
  SnapshotTs TIMESTAMP NOT NULL
) PRIMARY KEY (SourceStepId, StepId, Kind, TableName, RowKey);

CREATE INDEX StepInputsByRow ON StepInputs(TableName, RowKey, SnapshotTs);
CREATE INDEX StepInputsByStep ON StepInputs(StepId);

CREATE TABLE StepScopes (
  StepId STRING(36) NOT NULL,
  ScopeSeq INT64 NOT NULL,
  TableName STRING(128) NOT NULL,
  Kind STRING(16) NOT NULL,            -- GET | QUERY | AGGREGATE | VECTOR | SQL
  Filters JSON NOT NULL,               -- equality filters only
  RowLimit INT64,
  SnapshotTs TIMESTAMP NOT NULL
) PRIMARY KEY (StepId, ScopeSeq), INTERLEAVE IN PARENT AgentSteps ON DELETE NO ACTION;

CREATE TABLE Handoffs (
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

CREATE INDEX HandoffsByStep ON Handoffs(StepId);
CREATE NULL_FILTERED INDEX HandoffsByConsumer ON Handoffs(ConsumedByStepId);
CREATE UNIQUE NULL_FILTERED INDEX HandoffsByReplayOf ON Handoffs(ReplayOf);

CREATE QUEUE HandoffQueue (
  HandoffId STRING(36) NOT NULL,
  Payload JSON NOT NULL                -- {"to_agent": "..."} only
) PRIMARY KEY (HandoffId), INTERLEAVE IN PARENT Handoffs ON DELETE CASCADE;

CREATE TABLE EscrowPolicies (
  ActionType STRING(64) NOT NULL,
  RiskTier STRING(16) NOT NULL,        -- LOW | MEDIUM | HIGH
  HoldSeconds INT64 NOT NULL
) PRIMARY KEY (ActionType);

CREATE TABLE Actions (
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

CREATE INDEX ActionsByStep ON Actions(StepId);
CREATE INDEX ActionsByStatus ON Actions(Status, SendingAt);

CREATE QUEUE ActionQueue (
  ActionId STRING(36) NOT NULL,
  Payload JSON NOT NULL                -- {"action_type": "..."} only
) PRIMARY KEY (ActionId), INTERLEAVE IN PARENT Actions ON DELETE CASCADE;

CREATE TABLE Incidents (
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

CREATE UNIQUE INDEX IncidentsByStep ON Incidents(FlaggedStepId);

CREATE TABLE QuarantinedRows (         -- row is poisoned for snapshots in [PoisonTs, RestoredTs)
  TableName STRING(128) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  IncidentId STRING(36) NOT NULL,
  PoisonTs TIMESTAMP NOT NULL,
  RestoredTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, RowKey, IncidentId);

CREATE INDEX QuarantinedRowsByIncident ON QuarantinedRows(IncidentId);

CREATE TABLE ReviewItems (
  IncidentId STRING(36) NOT NULL,
  TableName STRING(128) NOT NULL,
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

CREATE TABLE DriftEvents (
  TableName STRING(128) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  CommitTs TIMESTAMP NOT NULL,
  ModType STRING(8) NOT NULL,
  ServerTransactionId STRING(MAX),
  DetectedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, RowKey, CommitTs);

CREATE TABLE StreamPartitions (
  StreamName STRING(128) NOT NULL,
  PartitionToken STRING(MAX) NOT NULL,
  ParentTokens ARRAY<STRING(MAX)>,
  StartTs TIMESTAMP NOT NULL,
  Watermark TIMESTAMP NOT NULL,
  State STRING(16) NOT NULL            -- CREATED | RUNNING | FINISHED
) PRIMARY KEY (StreamName, PartitionToken);

CREATE PROPERTY GRAPH RetconGraph
  NODE TABLES (
    AgentSteps KEY (StepId) LABEL Step PROPERTIES (StepId, AgentId, RunId, Kind, Status, IncidentId, CommitTs),
    RowWrites AS WrittenRows KEY (StepId, TableName, RowKey) LABEL WrittenRow PROPERTIES (TableName, RowKey, Op, CommitTs),
    Handoffs KEY (HandoffId) LABEL Handoff PROPERTIES (HandoffId, ToAgent, Status),
    Actions KEY (ActionId) LABEL Action PROPERTIES (ActionId, ActionType, Status)
  )
  EDGE TABLES (
    StepInputs AS Fed KEY (SourceStepId, StepId, Kind, TableName, RowKey)
      SOURCE KEY (SourceStepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (StepId) REFERENCES AgentSteps (StepId)
      LABEL Fed PROPERTIES (Kind, SnapshotTs),
    RowWrites AS Wrote KEY (StepId, TableName, RowKey)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (StepId, TableName, RowKey) REFERENCES WrittenRows (StepId, TableName, RowKey)
      LABEL Wrote NO PROPERTIES,
    Handoffs AS SentHandoff KEY (HandoffId)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (HandoffId) REFERENCES Handoffs (HandoffId)
      LABEL SentHandoff NO PROPERTIES,
    Actions AS QueuedAction KEY (ActionId)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (ActionId) REFERENCES Actions (ActionId)
      LABEL QueuedAction NO PROPERTIES
  );
