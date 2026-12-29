-- support_swarm.sql
-- E-commerce support swarm demo business tables, indexes, property graph, and
-- RetconChanges watch-list update (applied alongside schema/migrations/0001_retcon_core.sql).

CREATE TABLE Customers (
  CustomerId STRING(64) NOT NULL,
  Name STRING(256),
  Email STRING(256),
  Tier STRING(32),
  Notes STRING(MAX),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (CustomerId);

CREATE TABLE CustomerLinks (
  CustomerId STRING(64) NOT NULL,
  LinkedCustomerId STRING(64) NOT NULL,
  Relation STRING(64),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (CustomerId, LinkedCustomerId);

CREATE INDEX CustomerLinksByCustomer ON CustomerLinks(CustomerId);

CREATE TABLE Tickets (
  TicketId STRING(64) NOT NULL,
  CustomerId STRING(64),
  Subject STRING(512),
  Body STRING(MAX),
  Status STRING(32),
  Resolution STRING(MAX),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TicketId);

CREATE INDEX TicketsByCustomer ON Tickets(CustomerId);

CREATE TABLE Orders (
  OrderId STRING(64) NOT NULL,
  CustomerId STRING(64),
  AmountCents INT64,
  DiscountPct INT64,
  Status STRING(32),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (OrderId);

CREATE INDEX OrdersByCustomer ON Orders(CustomerId);

CREATE TABLE Refunds (
  RefundId STRING(64) NOT NULL,
  OrderId STRING(64),
  CustomerId STRING(64),
  AmountCents INT64,
  Status STRING(32),
  ReviewNote STRING(512),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (RefundId);

CREATE INDEX RefundsByCustomer ON Refunds(CustomerId);

CREATE TABLE AgentMemory (
  MemoryId STRING(64) NOT NULL,
  CustomerId STRING(64),
  AgentId STRING(64),
  Content STRING(MAX),
  Embedding ARRAY<FLOAT32>(vector_length=>768),
  RetconStepId STRING(36),
  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (MemoryId);

CREATE INDEX AgentMemoryByCustomer ON AgentMemory(CustomerId);

CREATE PROPERTY GRAPH SupportGraph
  NODE TABLES (
    Customers KEY (CustomerId)
      LABEL Customer
      PROPERTIES (CustomerId, Name, Email, Tier, Notes, RetconStepId, RetconCommitTs)
  )
  EDGE TABLES (
    CustomerLinks AS LinkedTo KEY (CustomerId, LinkedCustomerId)
      SOURCE KEY (CustomerId) REFERENCES Customers (CustomerId)
      DESTINATION KEY (LinkedCustomerId) REFERENCES Customers (CustomerId)
      LABEL LinkedTo
      PROPERTIES (Relation, RetconStepId, RetconCommitTs)
  );

-- Watch all demo business tables and recovery tables; never watch retcon.StreamPartitions or retcon.DriftEvents.
ALTER CHANGE STREAM RetconChanges
  SET FOR Customers, CustomerLinks, Tickets, Orders, Refunds, AgentMemory,
          retcon.Incidents, retcon.Actions, retcon.ReviewItems, retcon.QuarantinedRows;
