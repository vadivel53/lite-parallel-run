package com.example.dbtester.orchestrator.workload;

import com.example.dbtester.common.dto.UserEvent;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Deterministic data generator. The "key index" -> UUID mapping is reproducible from
 * the seed alone, so any thread can re-derive a previously-written user_id and read it
 * back to verify durability.
 *
 * The event_time is the current wall-clock time at write time (not derived) — this is
 * realistic for time-series workloads. Verification reads use the partition key
 * (user_id) and rely on LIMIT 1 / partition scan.
 */
public final class DataGenerator {

    private final WorkloadConfig cfg;
    private final long seed;
    private final AtomicLong insertCounter = new AtomicLong();

    // Sample event types — chosen at write time and stored, so updates can verify changes.
    private static final String[] EVENT_TYPES = {
            "LOGIN", "LOGOUT", "PURCHASE", "VIEW", "CLICK", "ERROR", "HEARTBEAT", "REFUND"
    };

    public DataGenerator(WorkloadConfig cfg) {
        this.cfg = cfg;
        this.seed = cfg.seed;
    }

    /** Map a zero-based index into the deterministic keyspace to a UUID. */
    public UUID userIdForIndex(long index) {
        // Use SHA-256(seed || index) and take 16 bytes -> deterministic UUID.
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            ByteBuffer buf = ByteBuffer.allocate(16);
            buf.putLong(seed);
            buf.putLong(index);
            byte[] digest = md.digest(buf.array());
            long msb = bytesToLong(digest, 0);
            long lsb = bytesToLong(digest, 8);
            // Force RFC 4122 variant + version 4 (random) bits for compliance.
            msb &= ~(0xFL << 12);
            msb |=  (0x4L << 12);
            lsb &= ~(0xCL << 60);
            lsb |=  (0x8L << 60);
            return new UUID(msb, lsb);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }

    /** Build an INSERT event for a freshly-allocated logical row. */
    public UserEvent newInsertEvent() {
        long idx = ThreadLocalRandom.current().nextLong(cfg.keyspaceSize);
        UUID userId = userIdForIndex(idx);
        long n = insertCounter.incrementAndGet();
        Instant eventTime = Instant.now();
        String eventType = EVENT_TYPES[(int) (n % EVENT_TYPES.length)];
        String payload = randomPayload(cfg.payloadBytes);
        return new UserEvent(userId, eventTime, eventType, payload);
    }

    /** Build an UPDATE event targeting a known recent user_id with a fresh timestamp. */
    public UserEvent newUpdateEvent() {
        // Updates rebuild a row on a recent partition with a recent eventTime so they hit
        // existing data most of the time. We approximate "recent" by reusing the most
        // common keyspace range.
        long idx = ThreadLocalRandom.current().nextLong(cfg.keyspaceSize);
        UUID userId = userIdForIndex(idx);
        Instant eventTime = Instant.now().minusSeconds(ThreadLocalRandom.current().nextInt(3600));
        String eventType = EVENT_TYPES[ThreadLocalRandom.current().nextInt(EVENT_TYPES.length)];
        String payload = randomPayload(cfg.payloadBytes);
        return new UserEvent(userId, eventTime, eventType, payload);
    }

    /** Pick a deterministic UUID for read/delete operations. */
    public UUID randomKnownUserId() {
        long idx = ThreadLocalRandom.current().nextLong(cfg.keyspaceSize);
        return userIdForIndex(idx);
    }

    private static String randomPayload(int bytes) {
        // Cheap deterministic-ish payload of the requested size.
        byte[] arr = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(arr);
        // Encode in hex for safe text storage; doubles size, so generate half then encode.
        byte[] half = new byte[(bytes + 1) / 2];
        System.arraycopy(arr, 0, half, 0, half.length);
        StringBuilder sb = new StringBuilder(bytes);
        for (byte b : half) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.length() > bytes ? sb.substring(0, bytes) : sb.toString();
    }

    private static long bytesToLong(byte[] b, int off) {
        long v = 0;
        for (int i = 0; i < 8; i++) v = (v << 8) | (b[off + i] & 0xFFL);
        return v;
    }
}
