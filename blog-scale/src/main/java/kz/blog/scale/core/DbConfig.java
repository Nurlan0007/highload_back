package kz.blog.scale.core;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import javax.sql.DataSource;

/**
 * Two HikariCP pools per pod (the SIS #3 result: a fixed-size pool, sized from a measured sweep):
 *   primary : all writes (and the outbox / comment counter in the worker role)
 *   replica : all API reads (streaming replica of SIS #3), unless blog.db.read-from-replica=false
 *
 * Per-pod pools multiply with the number of pods. The budget (README, "connection budget"):
 *   api    max 8 pods x (8 primary + 16 replica)  =  64 primary + 128 replica
 *   worker max 3 pods x  4 primary                =  12 primary
 * which stays well under max_connections = 300 on each server.
 */
@Configuration
public class DbConfig {

    @Bean
    @Primary
    public DataSource primaryDataSource(BlogProperties props) {
        BlogProperties.Db db = props.db();
        int size = "worker".equals(props.role()) ? 4 : db.primaryPool();
        return pool("primary", db.primaryUrl(), db, size);
    }

    @Bean
    public DataSource replicaDataSource(BlogProperties props, @Qualifier("primaryDataSource") DataSource primary) {
        BlogProperties.Db db = props.db();
        if (!db.readFromReplica() || !"api".equals(props.role())) return primary;   // Hikari close() is idempotent
        return pool("replica", db.replicaUrl(), db, db.replicaPool());
    }

    private static HikariDataSource pool(String name, String url, BlogProperties.Db db, int size) {
        HikariConfig hc = new HikariConfig();
        hc.setPoolName(name);
        hc.setJdbcUrl(url);
        hc.setUsername(db.user());
        hc.setPassword(db.password());
        hc.setMaximumPoolSize(size);
        hc.setMinimumIdle(size);                      // fixed size: no connection churn under load (SIS #3 step 2)
        hc.setConnectionTimeout(1_000);               // no free connection within 1 s -> SQLTransientConnectionException
        hc.setMaxLifetime(30 * 60_000);
        hc.setInitializationFailTimeout(-1);          // start even if the DB is down; readiness/circuit breaker handle it
        hc.addDataSourceProperty("options", "-c statement_timeout=" + db.statementTimeoutMs());
        hc.addDataSourceProperty("tcpKeepAlive", "true");
        hc.addDataSourceProperty("ApplicationName",
                "blog-scale-" + System.getenv().getOrDefault("HOSTNAME", "local") + "-" + name);
        return new HikariDataSource(hc);
    }
}
