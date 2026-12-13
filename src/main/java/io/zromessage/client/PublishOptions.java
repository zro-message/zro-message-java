package io.zromessage.client;

import java.time.Duration;

public final class PublishOptions {
    public static final int CATEGORY_BROADCAST = 0;
    public static final int CATEGORY_ONE_TO_ONE = 1;

    int maxConsumers = CATEGORY_ONE_TO_ONE;
    long deliverAtMs = 0L;
    DeliveryTier tier = DeliveryTier.LOCAL_WAL;
    int priority = 0;
    boolean crc = true;
    UuidV7 msgUuid = null;
    Integer originClusterId = null;

    private PublishOptions() {}

    public static PublishOptions oneToOne() {
        PublishOptions o = new PublishOptions();
        o.maxConsumers = CATEGORY_ONE_TO_ONE;
        return o;
    }

    public static PublishOptions broadcast() {
        PublishOptions o = new PublishOptions();
        o.maxConsumers = CATEGORY_BROADCAST;
        return o;
    }

    public static PublishOptions maxConsumers(int n) {
        PublishOptions o = new PublishOptions();
        o.maxConsumers = Math.max(0, n);
        return o;
    }

    public PublishOptions withDelay(Duration delay) {
        this.deliverAtMs = (delay != null && !delay.isZero() && !delay.isNegative())
                ? System.currentTimeMillis() + delay.toMillis()
                : 0L;
        return this;
    }

    public PublishOptions withDeliverAtMs(long epochMs) {
        this.deliverAtMs = Math.max(0L, epochMs);
        return this;
    }

    public PublishOptions withTier(DeliveryTier tier) {
        this.tier = tier;
        return this;
    }

    public PublishOptions withPriority(int priority) {
        this.priority = Math.max(0, Math.min(7, priority));
        return this;
    }

    public PublishOptions withCrc(boolean enabled) {
        this.crc = enabled;
        return this;
    }

    public PublishOptions withUuid(UuidV7 uuid) {
        this.msgUuid = uuid;
        return this;
    }

    public PublishOptions withOriginClusterId(int clusterId) {
        this.originClusterId = clusterId;
        return this;
    }
}
