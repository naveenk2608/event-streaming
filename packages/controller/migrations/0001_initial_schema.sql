-- Cluster metadata and consumer offsets (docs/PLAN.md, "Schema").

CREATE TABLE cluster (
  id               smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  controller_epoch bigint   NOT NULL DEFAULT 0
);

CREATE TABLE brokers (
  broker_id     int  PRIMARY KEY,
  host          text NOT NULL,
  port          int  NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE topics (
  name               text  PRIMARY KEY,
  topic_id           uuid  NOT NULL UNIQUE,
  partition_count    int   NOT NULL CHECK (partition_count > 0),
  replication_factor int   NOT NULL CHECK (replication_factor > 0),
  config             jsonb NOT NULL DEFAULT '{}',
  created_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE partitions (
  topic           text  NOT NULL REFERENCES topics(name) ON DELETE CASCADE,
  partition       int   NOT NULL,
  replicas        int[] NOT NULL,           -- preferred leader first
  leader          int,                      -- NULL while offline
  leader_epoch    int   NOT NULL DEFAULT 0,
  isr             int[] NOT NULL,
  partition_epoch int   NOT NULL DEFAULT 0, -- bumps on every leader or ISR change
  PRIMARY KEY (topic, partition)
);

CREATE TABLE consumer_offsets (
  group_id     text   NOT NULL,
  topic        text   NOT NULL,
  partition    int    NOT NULL,
  committed    bigint NOT NULL,              -- next offset to read
  metadata     text,
  committed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (group_id, topic, partition)
);

CREATE SEQUENCE producer_id_seq;            -- InitProducerId hands these out

-- The single cluster row that every controller transaction locks first.
INSERT INTO cluster (id) VALUES (1);
