package kz.blog.grpc;

import io.grpc.Status;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Failure injection for the demo. Applied to WRITE calls only.
 *  before():  fails BEFORE the write is executed        (request lost / server briefly down)
 *  after():   fails AFTER the write was committed       (response lost / server too slow)
 * The "after" case is the dangerous one: the client sees an error although the data was saved,
 * so a naive retry would create a duplicate. Idempotency keys make it safe.
 */
public class FaultInjector {
    public volatile boolean enabled = true;
    private final double pBefore, pAfterError, pAfterSlow;
    private final long slowMillis;

    public final AtomicInteger beforeFailures = new AtomicInteger();
    public final AtomicInteger afterErrors = new AtomicInteger();
    public final AtomicInteger afterSlow = new AtomicInteger();

    public FaultInjector(double pBefore, double pAfterError, double pAfterSlow, long slowMillis) {
        this.pBefore = pBefore;
        this.pAfterError = pAfterError;
        this.pAfterSlow = pAfterSlow;
        this.slowMillis = slowMillis;
    }

    public static FaultInjector off() {
        FaultInjector f = new FaultInjector(0, 0, 0, 0);
        f.enabled = false;
        return f;
    }

    public void before() {
        if (enabled && ThreadLocalRandom.current().nextDouble() < pBefore) {
            beforeFailures.incrementAndGet();
            throw Status.UNAVAILABLE.withDescription("injected: failed before commit").asRuntimeException();
        }
    }

    public void after() {
        if (!enabled) return;
        double x = ThreadLocalRandom.current().nextDouble();
        if (x < pAfterSlow) {
            afterSlow.incrementAndGet();
            try { Thread.sleep(slowMillis); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        } else if (x < pAfterSlow + pAfterError) {
            afterErrors.incrementAndGet();
            throw Status.UNAVAILABLE.withDescription("injected: failed after commit").asRuntimeException();
        }
    }
}
