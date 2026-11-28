package kz.blog.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * Where connections come from. Two switches, so each benchmark step changes one thing:
 *
 *   pool    = NONE   : every operation opens a new physical connection (TCP + auth + a new backend process
 *                      on the server) and closes it afterwards.
 *             HIKARI : a fixed set of open connections is reused; getConnection() only borrows one.
 *   replica = false  : reads and writes go to the primary.
 *             true   : reads go to the streaming replica, writes to the primary.
 */
public final class Db implements AutoCloseable {
    public enum Pool { NONE, HIKARI }

    public record Config(String primaryUrl, String replicaUrl, String user, String password,
                         Pool pool, int poolSize, boolean replica, int statementTimeoutMs) {}

    private final DataSource writeSource;
    private final DataSource readSource;
    private final Config cfg;

    public Db(Config cfg) {
        this.cfg = cfg;
        this.writeSource = source(cfg.primaryUrl(), "primary");
        this.readSource = cfg.replica() ? source(cfg.replicaUrl(), "replica") : writeSource;
    }

    private DataSource source(String url, String name) {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setURL(url);
        ds.setUser(cfg.user());
        ds.setPassword(cfg.password());
        ds.setApplicationName("blog-db-" + name);
        // a query never runs longer than this: a stuck request fails instead of holding a connection forever
        ds.setOptions("-c statement_timeout=" + cfg.statementTimeoutMs());
        ds.setTcpNoDelay(true);
        if (cfg.pool() == Pool.NONE) return ds;            // PGSimpleDataSource opens a NEW connection per call

        HikariConfig hc = new HikariConfig();
        hc.setPoolName(name);
        hc.setDataSource(ds);
        hc.setMaximumPoolSize(cfg.poolSize());
        hc.setMinimumIdle(cfg.poolSize());                 // fixed-size pool: no opening/closing under load
        hc.setConnectionTimeout(2_000);                    // waiting longer than 2 s for a free connection = error
        hc.setMaxLifetime(30 * 60_000);
        return new HikariDataSource(hc);
    }

    public Connection write() throws SQLException { return writeSource.getConnection(); }

    public Connection read() throws SQLException { return readSource.getConnection(); }

    public Config config() { return cfg; }

    @Override public void close() {
        if (writeSource instanceof HikariDataSource h) h.close();
        if (readSource != writeSource && readSource instanceof HikariDataSource h) h.close();
    }
}
