package kz.blog.scale.worker;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import kz.blog.scale.core.BlogProperties;
import kz.blog.scale.core.BlogRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * "Someone commented on your post" (consumer group "notifier"). A stand-in for a slow external call
 * (push / e-mail provider): each event costs blog.notifier.work-ms.
 *
 * This is the work that must NOT run inside the HTTP request: with it inline, AddComment would wait for the
 * e-mail provider, and an outage of the provider would fail comments. Through Kafka it only adds consumer lag.
 */
@Component
@ConditionalOnProperty(name = "blog.role", havingValue = "worker")
public class Notifier {
    private final int workMs;
    private final Counter consumed;

    public Notifier(BlogProperties props, MeterRegistry m) {
        this.workMs = props.notifier().workMs();
        this.consumed = m.counter("blog.events.consumed", "consumer", "notifier");
    }

    @KafkaListener(id = "notifier", groupId = "notifier", topics = BlogRepository.TOPIC_COMMENTS)
    public void onBatch(List<ConsumerRecord<String, String>> records) throws InterruptedException {
        for (ConsumerRecord<String, String> r : records) {
            if (workMs > 0) Thread.sleep(workMs);
            consumed.increment();
        }
    }
}
