package kz.blog.scale.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import kz.blog.scale.core.BlogRepository;
import kz.blog.scale.core.BlogRepository.BlogEvent;
import kz.blog.scale.core.ResponseCache;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Drops cached pages that a write made stale (consumer group "cache-invalidator", its own copy of every event):
 *   PostCreated  -> "feed:{authorId}"     (the author's first feed page has a new post on top)
 *   CommentAdded -> "comments:{postId}"   (only for top-level comments; replies are not cached)
 *
 * It DELETES instead of writing the new value: the next reader refills it from the DB. Writing values from
 * events could put an OLD value back if two events were handled out of order; a delete is always safe.
 * If Redis is down the delete is skipped and the entry expires by its TTL (30-60 s): bounded staleness.
 */
@Component
@ConditionalOnProperty(name = "blog.role", havingValue = "worker")
public class CacheInvalidator {
    private final ResponseCache cache;
    private final ObjectMapper json;
    private final Counter consumed;

    public CacheInvalidator(ResponseCache cache, ObjectMapper json, MeterRegistry m) {
        this.cache = cache;
        this.json = json;
        this.consumed = m.counter("blog.events.consumed", "consumer", "cache-invalidator");
    }

    @KafkaListener(id = "cache-invalidator", groupId = "cache-invalidator",
                   topics = {BlogRepository.TOPIC_POSTS, BlogRepository.TOPIC_COMMENTS})
    public void onBatch(List<ConsumerRecord<String, String>> records) {
        Set<String> keys = new LinkedHashSet<>();
        for (ConsumerRecord<String, String> r : records) {
            try {
                BlogEvent e = json.readValue(r.value(), BlogEvent.class);
                if ("PostCreated".equals(e.type())) keys.add("feed:" + e.authorId());
                else if ("CommentAdded".equals(e.type()) && e.parentId() == null) keys.add("comments:" + e.postId());
            } catch (Exception ignored) {
                // unreadable event: nothing to invalidate
            }
        }
        cache.evict(keys);
        consumed.increment(records.size());
    }
}
