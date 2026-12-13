package io.zromessage.client;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public final class ZroMessage {
    private final ZroClient client;
    private final UuidV7 uuid;
    private final int subjectId;
    private final int subId;
    private final int maxConsumers;
    private final long deliverAtMs;
    private final Integer originClusterId;
    private final byte[] payload;

    ZroMessage(
            ZroClient client,
            UuidV7 uuid,
            int subjectId,
            int subId,
            int maxConsumers,
            long deliverAtMs,
            Integer originClusterId,
            byte[] payload
    ) {
        this.client = client;
        this.uuid = uuid;
        this.subjectId = subjectId;
        this.subId = subId;
        this.maxConsumers = maxConsumers;
        this.deliverAtMs = deliverAtMs;
        this.originClusterId = originClusterId;
        this.payload = payload;
    }

    public UuidV7 uuid() { return uuid; }
    public String id() { return uuid.toString(); }
    public int subjectId() { return subjectId; }
    public int subId() { return subId; }
    public int maxConsumers() { return maxConsumers; }
    public long deliverAtMs() { return deliverAtMs; }
    public Integer originClusterId() { return originClusterId; }
    public byte[] payload() { return payload; }
    public String text() { return new String(payload, StandardCharsets.UTF_8); }

    public void ack() { client.ack(this); }
    public void nack() { client.nack(this, Duration.ZERO); }
    public void nack(Duration retryDelay) { client.nack(this, retryDelay); }
    public void term() { client.term(this); }
}
