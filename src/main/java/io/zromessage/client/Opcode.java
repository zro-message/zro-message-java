package io.zromessage.client;

public enum Opcode {
    PING(0x01),
    PONG(0x02),
    REG_SUBJECT(0x03),
    REG_SUBJECT_ACK(0x04),
    PUB(0x05),
    PUB_BATCH(0x06),
    SUB(0x07),
    UNSUB(0x08),
    DELIVER(0x09),
    ACK(0x0A),
    NACK(0x0B),
    TERM(0x0C),
    CREDIT(0x0D),
    CANCEL(0x0E),
    CANCEL_ACK(0x0F),
    CANCEL_NOTIFY(0x10),
    UPDATE(0x11),
    UPDATE_ACK(0x12),
    PUB_ACK(0x13),
    CLUSTER_TOPOLOGY(0x14),
    CLUSTER_TOPOLOGY_ACK(0x15),
    NOT_LEADER(0x16),
    AUTH(0x17),
    AUTH_ACK(0x18),
    ERROR(0x3F);

    public final int code;

    Opcode(int code) {
        this.code = code;
    }

    public static Opcode fromCode(int code) {
        for (Opcode op : values()) {
            if (op.code == code) {
                return op;
            }
        }
        throw new ZroException(String.format("Unknown ZROv1 opcode: 0x%02x", code));
    }
}
