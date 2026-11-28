-- STEP 1: one index per hot query. Rule: the columns the query filters on with "=" first, then the ORDER BY
-- columns in the same order and direction. Then Postgres walks the index from the right position, rows come out
-- already sorted, and it stops after LIMIT rows: no full scan, no sort.
--
-- CONCURRENTLY: builds the index without blocking INSERT/UPDATE on the table (how you do it on a live system).
-- It cannot run inside a transaction block, and takes longer (two passes over the table).
\timing on
SET maintenance_work_mem = '1GB';

-- ListAuthorPosts: WHERE author_id = ? [AND (published_at, post_id) < cursor] ORDER BY published_at DESC, post_id DESC
-- post_id is the tie-breaker: two posts may share published_at, and a cursor must point to exactly one row.
CREATE INDEX CONCURRENTLY IF NOT EXISTS post_author_feed_idx
    ON post (author_id, published_at DESC, post_id DESC);

-- ListComments: WHERE post_id = ? AND parent_id IS NULL ORDER BY created_at, comment_id
-- Partial index: only top-level comments (70% of rows) are in it, so it is smaller and stays in memory better.
CREATE INDEX CONCURRENTLY IF NOT EXISTS comment_top_level_idx
    ON comment (post_id, created_at, comment_id) WHERE parent_id IS NULL;

-- ListReplies: WHERE parent_id = ? ORDER BY created_at, comment_id
-- Partial index: only replies (30% of rows). "parent_id = ?" implies "parent_id IS NOT NULL", so the planner
-- can use it. It also serves the foreign key comment.parent_id (deleting a comment must find its replies).
CREATE INDEX CONCURRENTLY IF NOT EXISTS comment_replies_idx
    ON comment (parent_id, created_at, comment_id) WHERE parent_id IS NOT NULL;

ANALYZE post;
ANALYZE comment;

SELECT indexrelid::regclass AS index, pg_size_pretty(pg_relation_size(indexrelid)) AS size
FROM pg_index WHERE indrelid IN ('post'::regclass, 'comment'::regclass) ORDER BY 1;
