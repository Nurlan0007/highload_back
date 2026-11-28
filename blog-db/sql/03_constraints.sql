-- BEFORE setup: only what correctness needs. Primary keys (each creates a unique B-tree index) and foreign keys.
-- No index serves the feed / comments / replies queries yet: that is step 1 of the tuning.
\timing on
SET maintenance_work_mem = '1GB';

ALTER TABLE blog_user       ADD PRIMARY KEY (user_id);
ALTER TABLE post            ADD PRIMARY KEY (post_id);
ALTER TABLE comment         ADD PRIMARY KEY (comment_id);
ALTER TABLE idempotency_key ADD PRIMARY KEY (key);

ALTER TABLE post    ADD FOREIGN KEY (author_id) REFERENCES blog_user (user_id);
ALTER TABLE comment ADD FOREIGN KEY (post_id)   REFERENCES post (post_id),
                    ADD FOREIGN KEY (user_id)   REFERENCES blog_user (user_id),
                    ADD FOREIGN KEY (parent_id) REFERENCES comment (comment_id);

-- VACUUM sets the visibility map (needed for index-only scans), ANALYZE gathers the statistics the planner uses
VACUUM (ANALYZE) blog_user, post, comment, idempotency_key;

SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) AS total, reltuples::bigint AS rows_estimate
FROM pg_class WHERE relname IN ('blog_user', 'post', 'comment', 'idempotency_key') ORDER BY 1;
