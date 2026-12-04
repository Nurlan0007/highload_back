package kz.blog.scale.core;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.postgresql.util.PSQLException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Repository;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

/**
 * The SIS #3 queries (keyset pagination, idempotency keys) with two SIS #4 changes in the write path:
 *
 * 1. Every write also INSERTs its event into the outbox table in the same transaction (transactional outbox).
 * 2. AddComment no longer runs "UPDATE post SET comment_count = comment_count + 1".
 *    That UPDATE row-locked the post until commit, so all comments on one hot post were serialised.
 *    Now the comment counter (a Kafka consumer) adds the counts in batches, and the INSERT only takes the
 *    foreign-key check's FOR KEY SHARE lock on the post, which does not block other commenters.
 *
 * Ids are written as JSON strings: new ids are > 2^53, and a JavaScript client (browser, k6) would round them.
 */
@Repository
public class BlogRepository {

    public record PostView(@JsonFormat(shape = JsonFormat.Shape.STRING) long id,
                           @JsonFormat(shape = JsonFormat.Shape.STRING) long authorId,
                           String author, String title, String body, OffsetDateTime publishedAt, int commentCount) {}

    public record CommentView(@JsonFormat(shape = JsonFormat.Shape.STRING) long id,
                              @JsonFormat(shape = JsonFormat.Shape.STRING) long postId,
                              @JsonFormat(shape = JsonFormat.Shape.STRING) long userId,
                              @JsonFormat(shape = JsonFormat.Shape.STRING) Long parentId,
                              String body, OffsetDateTime createdAt) {}

    public record Page<T>(List<T> items, String nextCursor) {}

    public record Created(@JsonFormat(shape = JsonFormat.Shape.STRING) long id, boolean replayed) {}

    /** The event put into the outbox (and later onto Kafka). */
    public record BlogEvent(String type, long postId, long authorId, Long commentId, Long parentId, long userId) {}

    public static final String TOPIC_POSTS = "blog.posts";
    public static final String TOPIC_COMMENTS = "blog.comments";

    // ------------------------------------------------------------------ SQL

    static final String GET_POST =
            "SELECT p.post_id, p.author_id, u.name, p.title, p.body, p.published_at, p.comment_count " +
            "FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.post_id = ?";

    private static final String FEED_COLS =
            "SELECT p.post_id, p.author_id, u.name, p.title, p.published_at, p.comment_count " +
            "FROM post p JOIN blog_user u ON u.user_id = p.author_id WHERE p.author_id = ? ";
    private static final String FEED_ORDER = "ORDER BY p.published_at DESC, p.post_id DESC LIMIT ?";
    static final String FEED_FIRST  = FEED_COLS + FEED_ORDER;
    static final String FEED_KEYSET = FEED_COLS + "AND (p.published_at, p.post_id) < (?, ?) " + FEED_ORDER;

    private static final String CMT_COLS = "SELECT comment_id, post_id, user_id, parent_id, body, created_at FROM comment ";
    private static final String CMT_ORDER = "ORDER BY created_at, comment_id LIMIT ?";
    static final String COMMENTS_FIRST  = CMT_COLS + "WHERE post_id = ? AND parent_id IS NULL " + CMT_ORDER;
    static final String COMMENTS_KEYSET = CMT_COLS + "WHERE post_id = ? AND parent_id IS NULL AND (created_at, comment_id) > (?, ?) " + CMT_ORDER;
    static final String REPLIES_FIRST   = CMT_COLS + "WHERE parent_id = ? " + CMT_ORDER;
    static final String REPLIES_KEYSET  = CMT_COLS + "WHERE parent_id = ? AND (created_at, comment_id) > (?, ?) " + CMT_ORDER;

    static final String CLAIM_KEY =
            "INSERT INTO idempotency_key (key, request_hash, result_id) VALUES (?, ?, ?) ON CONFLICT (key) DO NOTHING";
    static final String READ_KEY = "SELECT request_hash, result_id FROM idempotency_key WHERE key = ?";
    static final String INSERT_POST =
            "INSERT INTO post (post_id, author_id, title, body, published_at) VALUES (?, ?, ?, ?, now())";
    static final String POST_AUTHOR = "SELECT author_id FROM post WHERE post_id = ?";
    static final String PARENT_POST = "SELECT post_id FROM comment WHERE comment_id = ?";
    static final String INSERT_COMMENT =
            "INSERT INTO comment (comment_id, post_id, user_id, parent_id, body, created_at) VALUES (?, ?, ?, ?, ?, now())";
    static final String INSERT_OUTBOX = "INSERT INTO outbox (topic, key, payload) VALUES (?, ?, ?)";

    private final DataSource primary;
    private final DataSource replica;
    private final Ids ids;
    private final ObjectMapper json;

    public BlogRepository(@Qualifier("primaryDataSource") DataSource primary,
                          @Qualifier("replicaDataSource") DataSource replica, Ids ids, ObjectMapper json) {
        this.primary = primary;
        this.replica = replica;
        this.ids = ids;
        this.json = json;
    }

    // ------------------------------------------------------------------ reads (replica)

    public PostView getPost(long postId) throws SQLException {
        try (Connection c = replica.getConnection(); PreparedStatement ps = c.prepareStatement(GET_POST)) {
            ps.setLong(1, postId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) throw new BlogError.NotFound("post " + postId + " not found");
                return new PostView(rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4), rs.getString(5),
                        rs.getObject(6, OffsetDateTime.class), rs.getInt(7));
            }
        }
    }

    /** Author feed, newest first, summaries only (no body). */
    public Page<PostView> listAuthorPosts(long authorId, int limit, String cursor) throws SQLException {
        try (Connection c = replica.getConnection();
             PreparedStatement ps = prepare(c, cursor, FEED_FIRST, FEED_KEYSET, authorId, limit)) {
            List<PostView> items = new ArrayList<>(limit + 1);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next())
                    items.add(new PostView(rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4), null,
                            rs.getObject(5, OffsetDateTime.class), rs.getInt(6)));
            }
            return page(items, limit, p -> keyCursor(p.publishedAt(), p.id()));
        }
    }

    public Page<CommentView> listComments(long postId, int limit, String cursor) throws SQLException {
        return comments(COMMENTS_FIRST, COMMENTS_KEYSET, postId, limit, cursor);
    }

    public Page<CommentView> listReplies(long commentId, int limit, String cursor) throws SQLException {
        return comments(REPLIES_FIRST, REPLIES_KEYSET, commentId, limit, cursor);
    }

    private Page<CommentView> comments(String first, String keyset, long key, int limit, String cursor)
            throws SQLException {
        try (Connection c = replica.getConnection(); PreparedStatement ps = prepare(c, cursor, first, keyset, key, limit)) {
            List<CommentView> items = new ArrayList<>(limit + 1);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long p = rs.getLong(4);
                    Long parent = rs.wasNull() ? null : p;     // wasNull() refers to the LAST column read: ask right away
                    items.add(new CommentView(rs.getLong(1), rs.getLong(2), rs.getLong(3), parent,
                            rs.getString(5), rs.getObject(6, OffsetDateTime.class)));
                }
            }
            return page(items, limit, cv -> keyCursor(cv.createdAt(), cv.id()));
        }
    }

    /** Asks for limit+1 rows: if the extra row exists there is a next page (no COUNT(*)). */
    private PreparedStatement prepare(Connection c, String cursor, String first, String keyset, long key, int limit)
            throws SQLException {
        if (cursor == null || cursor.isEmpty()) {
            PreparedStatement ps = c.prepareStatement(first);
            ps.setLong(1, key);
            ps.setInt(2, limit + 1);
            return ps;
        }
        long micros, id;
        try {
            String[] p = cursor.split(":");
            if (p.length != 3 || !"k".equals(p[0])) throw new IllegalArgumentException();
            micros = Long.parseLong(p[1]);
            id = Long.parseLong(p[2]);
        } catch (RuntimeException e) {
            throw new BlogError.Invalid("bad cursor");
        }
        PreparedStatement ps = c.prepareStatement(keyset);
        ps.setLong(1, key);
        ps.setObject(2, OffsetDateTime.ofInstant(Instant.EPOCH.plus(micros, ChronoUnit.MICROS), ZoneOffset.UTC));
        ps.setLong(3, id);
        ps.setInt(4, limit + 1);
        return ps;
    }

    private static <T> Page<T> page(List<T> items, int limit, Function<T, String> key) {
        if (items.size() <= limit) return new Page<>(items, "");
        List<T> pageItems = items.subList(0, limit);
        return new Page<>(pageItems, key.apply(pageItems.get(limit - 1)));
    }

    static String keyCursor(OffsetDateTime ts, long id) {
        Instant i = ts.toInstant();
        return "k:" + (i.getEpochSecond() * 1_000_000L + i.getNano() / 1_000) + ":" + id;
    }

    // ------------------------------------------------------------------ writes (primary)

    /** idempotency key + post + outbox event: ONE transaction. */
    public Created createPost(String idemKey, byte[] requestHash, long authorId, String title, String body)
            throws SQLException {
        try (Connection c = primary.getConnection()) {
            c.setAutoCommit(false);
            try {
                long id = ids.next();
                Created replay = claim(c, "post:" + idemKey, requestHash, id);
                if (replay != null) { c.commit(); return replay; }
                try (PreparedStatement ps = c.prepareStatement(INSERT_POST)) {
                    ps.setLong(1, id);
                    ps.setLong(2, authorId);
                    ps.setString(3, title);
                    ps.setString(4, body);
                    ps.executeUpdate();
                }
                outbox(c, TOPIC_POSTS, authorId, new BlogEvent("PostCreated", id, authorId, null, null, authorId));
                c.commit();
                return new Created(id, false);
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw translate(e, "author " + authorId + " not found");
            }
        }
    }

    /** idempotency key + comment + outbox event: ONE transaction. The count is updated later, by Kafka. */
    public Created addComment(String idemKey, byte[] requestHash, long postId, long userId, String text, Long parentId)
            throws SQLException {
        try (Connection c = primary.getConnection()) {
            c.setAutoCommit(false);
            try {
                long id = ids.next();
                Created replay = claim(c, "comment:" + idemKey, requestHash, id);
                if (replay != null) { c.commit(); return replay; }

                long authorId;
                try (PreparedStatement ps = c.prepareStatement(POST_AUTHOR)) {        // existence + who to notify
                    ps.setLong(1, postId);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (!rs.next()) throw new BlogError.NotFound("post " + postId + " not found");
                        authorId = rs.getLong(1);
                    }
                }
                if (parentId != null) {
                    try (PreparedStatement ps = c.prepareStatement(PARENT_POST)) {
                        ps.setLong(1, parentId);
                        try (ResultSet rs = ps.executeQuery()) {
                            if (!rs.next()) throw new BlogError.NotFound("parent comment " + parentId + " not found");
                            if (rs.getLong(1) != postId) throw new BlogError.Invalid("parent comment belongs to another post");
                        }
                    }
                }
                try (PreparedStatement ps = c.prepareStatement(INSERT_COMMENT)) {
                    ps.setLong(1, id);
                    ps.setLong(2, postId);
                    ps.setLong(3, userId);
                    if (parentId == null) ps.setNull(4, Types.BIGINT); else ps.setLong(4, parentId);
                    ps.setString(5, text);
                    ps.executeUpdate();
                }
                outbox(c, TOPIC_COMMENTS, postId, new BlogEvent("CommentAdded", postId, authorId, id, parentId, userId));
                c.commit();
                return new Created(id, false);
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw translate(e, "user " + userId + " not found");
            }
        }
    }

    private void outbox(Connection c, String topic, long key, BlogEvent event) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(INSERT_OUTBOX)) {
            ps.setString(1, topic);
            ps.setString(2, Long.toString(key));
            ps.setString(3, json.writeValueAsString(event));
            ps.executeUpdate();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Idempotency (SIS #3): the first request with a key inserts it; a concurrent duplicate WAITS on the
     * unique index and then inserts nothing. Returns null if this request owns the key, otherwise the stored
     * result (replay), or Conflict if the same key came with a different body.
     */
    private Created claim(Connection c, String key, byte[] hash, long id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(CLAIM_KEY)) {
            ps.setString(1, key);
            ps.setBytes(2, hash);
            ps.setLong(3, id);
            if (ps.executeUpdate() == 1) return null;
        }
        try (PreparedStatement ps = c.prepareStatement(READ_KEY)) {
            ps.setString(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                if (!Arrays.equals(rs.getBytes(1), hash))
                    throw new BlogError.Conflict("idempotency key was already used with a different request");
                return new Created(rs.getLong(2), true);
            }
        }
    }

    private static RuntimeException translate(Exception e, String fkMessage) throws SQLException {
        if (e instanceof RuntimeException re) return re;
        SQLException se = (SQLException) e;
        if ("23503".equals(se.getSQLState())) return new BlogError.NotFound(fkMessage);   // foreign_key_violation
        if (se instanceof PSQLException && "23514".equals(se.getSQLState()))              // check_violation
            return new BlogError.Invalid("value out of range");
        throw se;
    }
}
