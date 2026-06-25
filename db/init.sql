-- LedgerNet database schema.
-- Owned by the database, not the application. PostgreSQL runs this once, when the
-- container's data directory is first initialized (the file is mounted into
-- /docker-entrypoint-initdb.d by docker-compose.yml). The application code only
-- reads and writes these tables — it never issues DDL.

-- Paxos write-ahead log: one row per persisted promise/accept/learn record,
-- tagged with the owning replica's node key (e.g. "NORTH-node0").
CREATE TABLE IF NOT EXISTS wal_record (
    seq     BIGSERIAL PRIMARY KEY,
    node    TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_wal_record_node_seq ON wal_record (node, seq);

-- 2PC coordinator decision journal: Started / Decided / Settled entries,
-- tagged with the coordinator key, used to recover in-flight transactions.
CREATE TABLE IF NOT EXISTS decision_entry (
    seq         BIGSERIAL PRIMARY KEY,
    coordinator TEXT NOT NULL,
    payload     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_decision_entry_coord_seq ON decision_entry (coordinator, seq);
