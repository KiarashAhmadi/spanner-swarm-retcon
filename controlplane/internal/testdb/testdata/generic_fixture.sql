-- generic_fixture.sql
-- Domain-agnostic test schema used by non-demo Go, Python SDK, and core E2E
-- integration tests. Applied alongside schema/migrations/0001_retcon_core.sql.

CREATE TABLE Entities (
  EntityId STRING(64) NOT NULL,
  Label STRING(256),
  AttrA STRING(256),
  AttrB STRING(64),
  Notes STRING(MAX),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (EntityId);

CREATE TABLE EntityLinks (
  EntityId STRING(64) NOT NULL,
  LinkedEntityId STRING(64) NOT NULL,
  Relation STRING(64),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (EntityId, LinkedEntityId);

CREATE INDEX EntityLinksByEntity ON EntityLinks(EntityId);

CREATE TABLE Records (
  RecordId STRING(64) NOT NULL,
  EntityId STRING(64),
  Amount INT64,
  Score INT64,
  State STRING(32),
  Body STRING(MAX),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (RecordId);

CREATE INDEX RecordsByEntity ON Records(EntityId);

CREATE TABLE Embeddings (
  EmbeddingId STRING(64) NOT NULL,
  EntityId STRING(64),
  OwnerId STRING(64),
  Content STRING(MAX),
  Embedding ARRAY<FLOAT32>(vector_length=>768),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (EmbeddingId);

CREATE INDEX EmbeddingsByEntity ON Embeddings(EntityId);

CREATE PROPERTY GRAPH EntityGraph
  NODE TABLES (
    Entities KEY (EntityId)
      LABEL Entity
      PROPERTIES (EntityId, Label, AttrA, AttrB, Notes, RetconStepId, RetconCommitTs)
  )
  EDGE TABLES (
    EntityLinks AS LinkedTo KEY (EntityId, LinkedEntityId)
      SOURCE KEY (EntityId) REFERENCES Entities (EntityId)
      DESTINATION KEY (LinkedEntityId) REFERENCES Entities (EntityId)
      LABEL LinkedTo
      PROPERTIES (Relation, RetconStepId, RetconCommitTs)
  );

CREATE SCHEMA app;

CREATE TABLE app.Assets (
  AssetId STRING(64) NOT NULL,
  OwnerEntityId STRING(64),
  Status STRING(32),
  Value INT64,
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (AssetId);

-- Untracked default-schema table sharing the unqualified name `Actions` to prove
-- zero collision with `retcon.Actions`.
CREATE TABLE Actions (
  ActionId STRING(64) NOT NULL,
  Note STRING(128)
) PRIMARY KEY (ActionId);

-- Untracked control table (no RetconStepId) that must never appear in the catalog.
CREATE TABLE UntrackedNotes (
  NoteId STRING(64) NOT NULL,
  Body STRING(MAX)
) PRIMARY KEY (NoteId);

-- Universal primary-key type fixture tables (M6.2).
CREATE TABLE TypedItems (
  KeyUuid UUID NOT NULL,
  KeyTs TIMESTAMP NOT NULL,
  KeyDate DATE NOT NULL,
  KeyBytes BYTES(16) NOT NULL,
  KeyBool BOOL NOT NULL,
  KeyInt INT64 NOT NULL,
  KeyStr STRING(32) NOT NULL,
  Payload STRING(256),
  Amount NUMERIC,
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (KeyUuid, KeyTs, KeyDate, KeyBytes, KeyBool, KeyInt, KeyStr);

CREATE TABLE BinaryKeys (
  KeyBytes BYTES(16) NOT NULL,
  Label STRING(64),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (KeyBytes);

ALTER CHANGE STREAM RetconChanges
  SET FOR Entities, EntityLinks, Records, Embeddings, app.Assets, TypedItems, BinaryKeys,
          retcon.Incidents, retcon.Actions, retcon.ReviewItems, retcon.QuarantinedRows;
