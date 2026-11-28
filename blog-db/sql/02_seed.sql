-- Deterministic data set for the T10 NFR "5 million posts".
-- Every value is a formula of the row number, so the Java benchmark can compute valid ids without asking the DB
-- (see Seed.java, which repeats these exact formulas).
--
--   users     200 000         user_id 1..200000
--   posts     5 000 000       post i (1..5M): published at 2024-01-01 + i*10 s, post_id = (epoch_ms << 12)
--                             author: every 50th post belongs to one of 10 "power authors" (1..10, 10 000 posts each),
--                             the rest are spread over authors 11..200000 (~25 posts each)
--                             body 512 chars, so the table is ~3.5 GB (bigger than shared_buffers = 1 GB)
--   comments  17 500 000 top-level + 7 500 000 replies = 25 000 000 (5 per post on average)
--             top-level t (1..17.5M): t <= 2M go to the 1 000 newest "hot" posts (2 000 comments each),
--                                     the rest are spread over all 5M posts
--             reply r  (1..7.5M), comment_id 17.5M + r: r <= 4M answer the first 400 000 comments (10 replies each),
--                                     the rest answer random top-level comments
\timing on
SET work_mem = '512MB';
SET maintenance_work_mem = '1GB';

INSERT INTO blog_user (user_id, name)
SELECT u, 'user_' || u FROM generate_series(1, 200000) u;

-- top-level comments
INSERT INTO comment (comment_id, post_id, user_id, parent_id, body, created_at)
SELECT t,
       (1704067200000 + pi * 10000) << 12,
       1 + (t * 7919) % 200000,
       NULL,
       'comment ' || t || ' ' || md5(t::text),
       to_timestamp(1704067200 + pi * 10 + t % 2592000)               -- within 30 days after the post
FROM (SELECT t,
             CASE WHEN t <= 2000000 THEN 5000000 - (t - 1) % 1000      -- hot posts 4 999 001 .. 5 000 000
                  ELSE 1 + (t * 104729) % 5000000 END AS pi            -- 104729 is prime: uniform over 1..5M
      FROM generate_series(1, 17500000::bigint) t) s;

-- replies (same post as the parent, created after it)
INSERT INTO comment (comment_id, post_id, user_id, parent_id, body, created_at)
SELECT 17500000 + r,
       (1704067200000 + pi * 10000) << 12,
       1 + (r * 7907) % 200000,
       pt,
       'reply ' || r || ' ' || md5(r::text),
       to_timestamp(1704067200 + pi * 10 + pt % 2592000 + 60 + r % 86400)
FROM (SELECT r, pt,
             CASE WHEN pt <= 2000000 THEN 5000000 - (pt - 1) % 1000
                  ELSE 1 + (pt * 104729) % 5000000 END AS pi
      FROM (SELECT r,
                   CASE WHEN r <= 4000000 THEN 1 + (r - 1) % 400000
                        ELSE 2000001 + (r * 11) % 15500000 END AS pt
            FROM generate_series(1, 7500000::bigint) r) a) s;

-- posts, with comment_count computed from the comments above
INSERT INTO post (post_id, author_id, title, body, published_at, comment_count)
SELECT (1704067200000 + i * 10000) << 12,
       CASE WHEN i % 50 = 0 THEN 1 + (i / 50) % 10
            ELSE 11 + (i * 7919) % 199990 END,
       'Post ' || i || ' ' || md5(i::text),
       repeat(md5(i::text), 16),
       to_timestamp(1704067200 + i * 10),
       coalesce(c.n, 0)
FROM generate_series(1, 5000000::bigint) i
LEFT JOIN (SELECT post_id, count(*)::int AS n FROM comment GROUP BY post_id) c
       ON c.post_id = (1704067200000 + i * 10000) << 12;
