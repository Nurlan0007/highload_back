package kz.blog.scale.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import kz.blog.scale.core.BlogRepository;
import kz.blog.scale.core.BlogRepository.BlogEvent;
import kz.blog.scale.core.ResponseCache;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Keeps post.comment_count up to date, asynchronously and in batches (consumer group "comment-counter").
 *
 * Before (SIS #3): every AddComment ran UPDATE post ... +1 inside its transaction. 100 comments/s on one hot
 * post = 100 UPDATEs of the same row, each waiting for the previous one's row lock.
 * Now: one Kafka poll returns up to 500 events; they are summed per post in memory and written as ONE UPDATE
 * per post per batch ("+37" instead of 37 x "+1").
 *
 * Exactly-once effect on top of at-least-once delivery: comment ids are inserted into comment_counted with
 * ON CONFLICT DO NOTHING ... RETURNING, in the same transaction as the UPDATE. A re-delivered event returns no
 * row, so it is not counted twice. The Kafka offset is committed only after this transaction commits.
 */
@Component
@ConditionalOnProperty(name = "blog.role", havingValue = "worker")
public class CommentCounter {
    private static final Logger log = LoggerFactory.getLogger(CommentCounter.class);

    private static final String MARK =
            "INSERT INTO comment_counted (comment_id) SELECT unnest(?::bigint[]) ON CONFLICT DO NOTHING RETURNING comment_id";
    private static final String BUMP =
            "UPDATE post AS p SET comment_count = p.comment_count + d.n " +
            "FROM unnest(?::bigint[], ?::int[]) AS d(post_id, n) WHERE p.post_id = d.post_id";

    private final DataSource primary;
    private final ResponseCache cache;
    private final ObjectMapper json;
    private final Counter counted, duplicates;

    public CommentCounter(@Qualifier("primaryDataSource") DataSource primary, ResponseCache cache, ObjectMapper json,
                          MeterRegistry m) {
        this.primary = primary;
        this.cache = cache;
        this.json = json;
        this.counted = m.counter("blog.events.consumed", "consumer", "comment-counter");
        this.duplicates = m.counter("blog.events.duplicates", "consumer", "comment-counter");
    }

    @KafkaListener(id = "comment-counter", groupId = "comment-counter", topics = BlogRepository.TOPIC_COMMENTS)
    public void onBatch(List<ConsumerRecord<String, String>> records) throws Exception {
        Map<Long, Long> postOfComment = new HashMap<>();
        for (ConsumerRecord<String, String> r : records) {
            BlogEvent e = parse(r);
            if (e != null && "CommentAdded".equals(e.type()) && e.commentId() != null)
                postOfComment.put(e.commentId(), e.postId());
        }
        if (postOfComment.isEmpty()) return;

        TreeMap<Long, Integer> delta = new TreeMap<>();      // sorted by post_id: a fixed lock order, no deadlocks
        try (Connection c = primary.getConnection()) {
            c.setAutoCommit(false);
            try {
                try (PreparedStatement ps = c.prepareStatement(MARK)) {
                    ps.setArray(1, c.createArrayOf("bigint", postOfComment.keySet().toArray()));
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) delta.merge(postOfComment.get(rs.getLong(1)), 1, Integer::sum);
                    }
                }
                if (!delta.isEmpty()) {
                    try (PreparedStatement ps = c.prepareStatement(BUMP)) {
                        ps.setArray(1, c.createArrayOf("bigint", delta.keySet().toArray()));
                        ps.setArray(2, c.createArrayOf("integer", delta.values().toArray()));
                        ps.executeUpdate();
                    }
                }
                c.commit();
            } catch (Exception e) {
                c.rollback();
                throw e;                                       // -> error handler backoff, batch is re-delivered
            }
        }
        int fresh = delta.values().stream().mapToInt(Integer::intValue).sum();
        counted.increment(fresh);
        duplicates.increment(postOfComment.size() - fresh);

        // the cached GetPost shows comment_count: drop it so the next read sees the new number
        List<String> keys = new ArrayList<>(delta.size());
        for (Long postId : delta.keySet()) keys.add("post:" + postId);
        cache.evict(keys);
    }

    private BlogEvent parse(ConsumerRecord<String, String> r) {
        try {
            return json.readValue(r.value(), BlogEvent.class);
        } catch (Exception e) {
            log.error("skipping unreadable event at {}-{}@{}: {}", r.topic(), r.partition(), r.offset(), e.toString());
            return null;                                       // a poison message must not block the partition
        }
    }

    /** Re-delivery happens within minutes, so the dedupe memory only needs the last hour. */
    @Scheduled(fixedDelay = 60_000, initialDelay = 60_000)
    public void prune() {
        try (Connection c = primary.getConnection(); Statement st = c.createStatement()) {
            int n = st.executeUpdate("DELETE FROM comment_counted WHERE created_at < now() - interval '1 hour'");
            if (n > 0) log.info("pruned {} old comment_counted rows", n);
        } catch (Exception e) {
            log.debug("prune failed: {}", e.toString());
        }
    }
}
