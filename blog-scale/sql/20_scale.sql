-- SIS #4 additions to the SIS #3 schema (run once on the primary; the replica receives them through WAL).
-- Safe to run twice.
--   docker exec -i pg-primary psql -U blog -d blog -v ON_ERROR_STOP=1 < sql/20_scale.sql

-- Transactional outbox. A write (CreatePost / AddComment) inserts its event here IN THE SAME TRANSACTION
-- as the post/comment row, so "row committed but event lost" (or the reverse) cannot happen.
-- The relay in the worker pods reads it with FOR UPDATE SKIP LOCKED, sends to Kafka, then deletes the rows.
CREATE TABLE IF NOT EXISTS outbox (
    id         bigserial   PRIMARY KEY,
    topic      text        NOT NULL,
    key        text        NOT NULL,          -- Kafka message key = partition choice (postId / authorId)
    payload    text        NOT NULL,          -- JSON event
    created_at timestamptz NOT NULL DEFAULT now()
);
-- Every row is inserted and deleted within ~100 ms: dead rows pile up fast, so vacuum it after every
-- 1000 dead rows instead of the default "20% of the table".
ALTER TABLE outbox SET (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
                        autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 1000);

-- Kafka delivery is at-least-once (a relay crash between "sent" and "deleted" re-sends a batch).
-- The comment counter remembers which comments it already counted, so a duplicate event adds nothing.
CREATE TABLE IF NOT EXISTS comment_counted (
    comment_id bigint      PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now()
);
-- rows arrive in time order: a BRIN index (a few KB) is enough for "DELETE ... WHERE created_at < x"
CREATE INDEX IF NOT EXISTS comment_counted_created_brin ON comment_counted USING brin (created_at);

-- Each pod leases a node number at start-up for its id generator (several pods create ids at the same time).
CREATE SEQUENCE IF NOT EXISTS node_id_seq;
