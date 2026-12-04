package kz.blog.scale.worker;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import kz.blog.scale.core.BlogProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Moves events from the outbox table to Kafka (worker role).
 *
 * Every 100 ms, in one transaction:
 *   1. SELECT up to 500 oldest rows FOR UPDATE SKIP LOCKED
 *        FOR UPDATE   : the rows are ours until commit
 *        SKIP LOCKED  : another worker pod skips rows we hold and takes the next ones, so several relays
 *                       run in parallel without sending the same row twice and without waiting on each other
 *   2. send them all to Kafka and wait for the acks (acks=all)
 *   3. DELETE them, COMMIT
 * If Kafka is down, step 2 fails, we ROLLBACK, the rows stay, and the next poll tries again.
 * The API does not notice: it only INSERTs into the outbox. Its backlog is the gauge blog_outbox_backlog.
 *
 * Delivery is at-least-once: a crash after step 2 and before the COMMIT re-sends the batch, so consumers
 * must be idempotent (CommentCounter dedupes by comment_id; cache eviction and notifications tolerate repeats).
 */
@Component
@ConditionalOnProperty(name = "blog.role", havingValue = "worker")
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private static final String SELECT =
            "SELECT id, topic, key, payload FROM outbox ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED";
    private static final String DELETE = "DELETE FROM outbox WHERE id = ANY (?)";

    private final DataSource primary;
    private final KafkaTemplate<String, String> kafka;
    private final int batch;
    private final Counter published, failures;
    private final AtomicLong backlog = new AtomicLong();
    private final AtomicLong oldestAgeMs = new AtomicLong();

    public OutboxRelay(@Qualifier("primaryDataSource") DataSource primary, KafkaTemplate<String, String> kafka,
                       BlogProperties props, MeterRegistry m) {
        this.primary = primary;
        this.kafka = kafka;
        this.batch = props.outbox().batch();
        this.published = m.counter("blog.outbox.published");
        this.failures = m.counter("blog.outbox.failures");
        m.gauge("blog.outbox.backlog", backlog);
        m.gauge("blog.outbox.oldest.age.ms", oldestAgeMs);
    }

    @Scheduled(fixedDelayString = "${blog.outbox.poll-ms}")
    public void drain() {
        int n;
        do {
            n = relayOnce();
        } while (n == batch);                        // a full batch: there is probably more, go again at once
    }

    int relayOnce() {
        try (Connection c = primary.getConnection()) {
            c.setAutoCommit(false);
            try {
                List<Long> ids = new ArrayList<>(batch);
                List<CompletableFuture<?>> acks = new ArrayList<>(batch);
                try (PreparedStatement ps = c.prepareStatement(SELECT)) {
                    ps.setInt(1, batch);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            ids.add(rs.getLong(1));
                            acks.add(kafka.send(rs.getString(2), rs.getString(3), rs.getString(4)));
                        }
                    }
                }
                if (ids.isEmpty()) { c.commit(); return 0; }
                CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new)).get(15, TimeUnit.SECONDS);
                try (PreparedStatement ps = c.prepareStatement(DELETE)) {
                    Array arr = c.createArrayOf("bigint", ids.toArray());
                    ps.setArray(1, arr);
                    ps.executeUpdate();
                }
                c.commit();
                published.increment(ids.size());
                return ids.size();
            } catch (Exception e) {
                c.rollback();
                failures.increment();
                log.warn("outbox relay failed, will retry: {}", e.toString());
                return 0;
            }
        } catch (Exception e) {
            failures.increment();
            log.warn("outbox relay cannot reach PostgreSQL: {}", e.toString());
            return 0;
        }
    }

    /** Backlog size and age, from the primary-key index only (no table scan even with millions of rows). */
    @Scheduled(fixedDelay = 5_000)
    public void measureBacklog() {
        try (Connection c = primary.getConnection(); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT coalesce(max(id) - min(id) + 1, 0), " +
                     "       (SELECT created_at FROM outbox ORDER BY id LIMIT 1) FROM outbox")) {
            rs.next();
            backlog.set(rs.getLong(1));
            OffsetDateTime oldest = rs.getObject(2, OffsetDateTime.class);
            oldestAgeMs.set(oldest == null ? 0 : System.currentTimeMillis() - oldest.toInstant().toEpochMilli());
        } catch (Exception e) {
            log.debug("backlog query failed: {}", e.toString());
        }
    }
}
