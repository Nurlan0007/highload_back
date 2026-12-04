package kz.blog.scale.core;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/** Everything under "blog:" in application.yml. */
@ConfigurationProperties("blog")
public record BlogProperties(String role, Db db, Cache cache, Outbox outbox, Notifier notifier) {

    public record Db(String primaryUrl, String replicaUrl, String user, String password,
                     boolean readFromReplica, int primaryPool, int replicaPool, int statementTimeoutMs) {}

    public record Cache(boolean enabled, Duration postTtl, Duration feedTtl, Duration commentsTtl) {}

    public record Outbox(int pollMs, int batch) {}

    public record Notifier(int workMs) {}
}
