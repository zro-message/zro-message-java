package io.zromessage.client;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public final class UpdateOptions {
    Long deliverAtMs = null;
    byte[] payload = null;
    Integer maxConsumers = null;
    Integer priority = null;
    boolean ifUndeliveredOnly = false;
    boolean crc = true;

    private UpdateOptions() {}

    public static UpdateOptions create() {
        return new UpdateOptions();
    }

    public UpdateOptions withDelay(Duration delay) {
        this.deliverAtMs = (delay != null && !delay.isZero() && !delay.isNegative())
                ? System.currentTimeMillis() + delay.toMillis()
                : 0L;
        return this;
    }

    public UpdateOptions withDeliverAtMs(long epochMs) {
        this.deliverAtMs = Math.max(0L, epochMs);
        return this;
    }

    public UpdateOptions withImmediate() {
        this.deliverAtMs = 0L;
        return this;
    }

    public UpdateOptions withPayload(byte[] payload) {
        this.payload = payload;
        return this;
    }

    public UpdateOptions withPayload(String payload) {
        this.payload = payload.getBytes(StandardCharsets.UTF_8);
        return this;
    }

    public UpdateOptions withMaxConsumers(int maxConsumers) {
        this.maxConsumers = Math.max(0, maxConsumers);
        return this;
    }

    public UpdateOptions withPriority(int priority) {
        this.priority = Math.max(0, Math.min(7, priority));
        return this;
    }

    public UpdateOptions onlyIfUndelivered(boolean flag) {
        this.ifUndeliveredOnly = flag;
        return this;
    }
}
