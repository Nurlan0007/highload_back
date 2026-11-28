-- EXPLAIN (ANALYZE, BUFFERS) of every query the service runs (same SQL text as BlogRepository.java).
-- Run:  docker exec pg-primary psql -U blog -d blog -f /sql/explain.sql > results/explain_<step>.txt
--
-- Each query is executed once without output first (warm-up), then measured, so the plan shows the steady state
-- (what the benchmark sees), not the first cold read from disk.
--
-- How to read a plan node:
--   Seq Scan / Index Scan / Index Only Scan / Bitmap Heap Scan  how rows are found
--   (cost=startup..total rows=N)       the planner's ESTIMATE, in abstract cost units
--   (actual time=first..last rows=N loops=L)  what really happened, ms per loop; rows per loop
--   Buffers: shared hit=H read=R       8 KB pages found in shared_buffers (hit) / fetched from the OS or disk (read)
--   Rows Removed by Filter             rows read and thrown away: work an index could have avoided
--   Sort Method: top-N heapsort / external merge   sorting was needed because no index gives the order
\pset pager off
\timing off
SET max_parallel_workers_per_gather = 2;

SELECT (1704067200000 + 2500000 * 10000::bigint) << 12 AS cold_post,
       (1704067200000 + 5000000 * 10000::bigint) << 12 AS hot_post \gset

\echo '################ 1. GetPost (a post from the middle of the table)'
\o /dev/null
SELECT p.post_id, p.author_id, u.name, p.title, p.body, p.published_at, p.comment_count FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.post_id = :cold_post;
\o
EXPLAIN (ANALYZE, BUFFERS)
SELECT p.post_id, p.author_id, u.name, p.title, p.body, p.published_at, p.comment_count FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.post_id = :cold_post;

\echo '################ 2. ListAuthorPosts, first page, normal author (about 25 posts)'
\o /dev/null
SELECT p.post_id, p.author_id, u.name, p.title, p.published_at, p.comment_count FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.author_id = 12345 ORDER BY p.published_at DESC, p.post_id DESC LIMIT 21;
\o
EXPLAIN (ANALYZE, BUFFERS)
SELECT p.post_id, p.author_id, u.name, p.title, p.published_at, p.comment_count FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.author_id = 12345 ORDER BY p.published_at DESC, p.post_id DESC LIMIT 21;

\echo '################ 3. ListAuthorPosts, first page, power author (10 000 posts)'
EXPLAIN (ANALYZE, BUFFERS)
SELECT p.post_id, p.author_id, u.name, p.title, p.published_at, p.comment_count FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.author_id = 3 ORDER BY p.published_at DESC, p.post_id DESC LIMIT 21;

\echo '################ 4a. ListAuthorPosts, page 251 with OFFSET 5000 (power author)'
EXPLAIN (ANALYZE, BUFFERS)
SELECT p.post_id, p.author_id, u.name, p.title, p.published_at, p.comment_count FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.author_id = 3 ORDER BY p.published_at DESC, p.post_id DESC LIMIT 21 OFFSET 5000;

\echo '################ 4b. ListAuthorPosts, the same page 251 with a KEYSET cursor'
SELECT published_at AS feed_ts, post_id AS feed_id FROM post WHERE author_id = 3
ORDER BY published_at DESC, post_id DESC OFFSET 4999 LIMIT 1 \gset
EXPLAIN (ANALYZE, BUFFERS)
SELECT p.post_id, p.author_id, u.name, p.title, p.published_at, p.comment_count FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.author_id = 3 AND (p.published_at, p.post_id) < (:'feed_ts', :feed_id) ORDER BY p.published_at DESC, p.post_id DESC LIMIT 21;

\echo '################ 5. ListComments, first page, normal post (about 3 comments)'
\o /dev/null
SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment WHERE post_id = :cold_post AND parent_id IS NULL ORDER BY created_at, comment_id LIMIT 21;
\o
EXPLAIN (ANALYZE, BUFFERS)
SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment WHERE post_id = :cold_post AND parent_id IS NULL ORDER BY created_at, comment_id LIMIT 21;

\echo '################ 6. ListComments, first page, hot post (2 000 comments)'
EXPLAIN (ANALYZE, BUFFERS)
SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment WHERE post_id = :hot_post AND parent_id IS NULL ORDER BY created_at, comment_id LIMIT 21;

\echo '################ 7a. ListComments, page 51 with OFFSET 1000 (hot post)'
EXPLAIN (ANALYZE, BUFFERS)
SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment WHERE post_id = :hot_post AND parent_id IS NULL ORDER BY created_at, comment_id LIMIT 21 OFFSET 1000;

\echo '################ 7b. ListComments, the same page 51 with a KEYSET cursor'
SELECT created_at AS cmt_ts, comment_id AS cmt_id FROM comment WHERE post_id = :hot_post AND parent_id IS NULL
ORDER BY created_at, comment_id OFFSET 999 LIMIT 1 \gset
EXPLAIN (ANALYZE, BUFFERS)
SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment WHERE post_id = :hot_post AND parent_id IS NULL AND (created_at, comment_id) > (:'cmt_ts', :cmt_id) ORDER BY created_at, comment_id LIMIT 21;

\echo '################ 8. ListReplies (comment 1 has 10 replies)'
\o /dev/null
SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment WHERE parent_id = 1 ORDER BY created_at, comment_id LIMIT 21;
\o
EXPLAIN (ANALYZE, BUFFERS)
SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment WHERE parent_id = 1 ORDER BY created_at, comment_id LIMIT 21;

\echo '################ 9. AddComment transaction (rolled back, nothing is kept)'
BEGIN;
EXPLAIN (ANALYZE, BUFFERS)
INSERT INTO idempotency_key (key, request_hash, result_id) VALUES ('comment:explain-demo', '\x00', 1) ON CONFLICT (key) DO NOTHING;
EXPLAIN (ANALYZE, BUFFERS)
UPDATE post SET comment_count = comment_count + 1 WHERE post_id = :hot_post;
EXPLAIN (ANALYZE, BUFFERS)
INSERT INTO comment (comment_id, post_id, user_id, parent_id, body, created_at) VALUES (9000000000000000001, :hot_post, 42, NULL, 'explain demo', now());
ROLLBACK;

\echo '################ 10. CreatePost (rolled back)'
BEGIN;
EXPLAIN (ANALYZE, BUFFERS)
INSERT INTO post (post_id, author_id, title, body, published_at) VALUES (9000000000000000001, 42, 'explain demo', 'body', now());
ROLLBACK;
