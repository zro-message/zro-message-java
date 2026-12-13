package io.zromessage.client;

public enum DeliveryTier {
    POLICY_DEFAULT(0),
    EPHEMERAL(1),
    LOCAL_WAL(2),
    QUORUM(3);

    public final int code;

    DeliveryTier(int code) {
        this.code = code;
    }
}
