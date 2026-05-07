package com.example.dbtester.orchestrator.workload;

/**
 * Lightweight token-bucket rate limiter with one-second refill resolution.
 * Threads call acquire() before issuing each operation; if the bucket is empty,
 * the calling thread parks briefly until the next refill window.
 *
 * Pass permitsPerSecond <= 0 for an unbounded limiter.
 */
public final class SimpleRateLimiter {

    private final boolean unbounded;
    private final int permitsPerSecond;
    private long windowStartNanos;
    private int permitsLeftInWindow;
    private static final long ONE_SEC_NANOS = 1_000_000_000L;

    public SimpleRateLimiter(int permitsPerSecond) {
        this.unbounded = permitsPerSecond <= 0;
        this.permitsPerSecond = permitsPerSecond;
        this.windowStartNanos = System.nanoTime();
        this.permitsLeftInWindow = permitsPerSecond;
    }

    public synchronized void acquire() {
        if (unbounded) return;
        while (true) {
            long now = System.nanoTime();
            long elapsed = now - windowStartNanos;
            if (elapsed >= ONE_SEC_NANOS) {
                windowStartNanos = now;
                permitsLeftInWindow = permitsPerSecond;
            }
            if (permitsLeftInWindow > 0) {
                permitsLeftInWindow--;
                return;
            }
            long parkNanos = ONE_SEC_NANOS - elapsed;
            // Release monitor while parking so other threads can refill.
            try {
                wait(Math.max(1L, parkNanos / 1_000_000L));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
