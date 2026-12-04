package kz.blog.scale.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

/**
 * Time-ordered 64-bit ids for posts and comments, safe with MANY pods (Snowflake layout):
 *
 *   | 41 bits: ms since 2024-01-01 | 10 bits: node | 12 bits: sequence |
 *
 * SIS #2/#3 had one process, so "millis << 12 | seq" was enough. With N pods two pods can create an id in the
 * same millisecond, so each pod leases a node number (0..1023) from a PostgreSQL sequence when it first needs one.
 * Why not UUIDv4: 16 bytes instead of 8, and random keys spread inserts over the whole B-tree (no locality).
 * New ids are larger than every seeded id, so "newest first" ordering still holds.
 */
@Component
public class Ids {
    private static final Logger log = LoggerFactory.getLogger(Ids.class);
    static final long EPOCH = 1_704_067_200_000L;   // 2024-01-01T00:00:00Z

    private final DataSource primary;
    private long node = -1;
    private long lastMs = -1;
    private long seq;

    public Ids(@Qualifier("primaryDataSource") DataSource primary) {
        this.primary = primary;
    }

    public synchronized long next() {
        if (node < 0) node = leaseNode();
        long now = Math.max(System.currentTimeMillis(), lastMs);   // a clock that steps back never reuses ids
        if (now == lastMs) {
            seq = (seq + 1) & 0xFFF;
            if (seq == 0) {                                         // 4096 ids in this ms: wait for the next ms
                while (now <= lastMs) now = System.currentTimeMillis();
            }
        } else {
            seq = 0;
        }
        lastMs = now;
        return ((now - EPOCH) << 22) | (node << 12) | seq;
    }

    private long leaseNode() {
        try (Connection c = primary.getConnection(); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT nextval('node_id_seq')")) {
            rs.next();
            long n = rs.getLong(1) % 1024;
            log.info("id generator node = {}", n);
            return n;
        } catch (Exception e) {
            throw new IllegalStateException("cannot lease an id node from PostgreSQL", e);
        }
    }
}
