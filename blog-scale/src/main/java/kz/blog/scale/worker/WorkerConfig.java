package kz.blog.scale.worker;

import kz.blog.scale.core.BlogRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import org.apache.kafka.clients.admin.NewTopic;

/**
 * Kafka topics and the consumers' failure policy (worker role only).
 *
 * 6 partitions per topic = at most 6 consumers of one group can work in parallel. That is the scaling limit of
 * the workers: the worker HPA may go up to 3 pods x 2 consumer threads = 6. A 7th consumer would sit idle.
 * Message key = postId (comments) / authorId (posts): all events of one post go to one partition, so one
 * consumer handles them in order and two consumers never update the same post row at the same time.
 */
@Configuration
@ConditionalOnProperty(name = "blog.role", havingValue = "worker")
public class WorkerConfig {

    @Bean
    NewTopic postsTopic() {
        return TopicBuilder.name(BlogRepository.TOPIC_POSTS).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic commentsTopic() {
        return TopicBuilder.name(BlogRepository.TOPIC_COMMENTS).partitions(6).replicas(1).build();
    }

    /**
     * A batch that throws (e.g. PostgreSQL is down) is retried with backoff 0.5 s, 1 s, 2 s ... max 10 s, for ever.
     * The offset is not committed, so nothing is lost: the consumer just falls behind (lag grows) and catches up
     * when the DB is back. Spring's default would give up after 10 tries and SKIP the batch (lost counts).
     */
    @Bean
    CommonErrorHandler kafkaErrorHandler() {
        ExponentialBackOff backOff = new ExponentialBackOff(500, 2.0);
        backOff.setMaxInterval(10_000);
        backOff.setMaxElapsedTime(Long.MAX_VALUE);
        return new DefaultErrorHandler(backOff);
    }
}
