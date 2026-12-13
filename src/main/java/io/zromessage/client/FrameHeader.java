package io.zromessage.client;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * 48-byte cache-line-aligned ZROv1 binary wire frame codec & Jump Consistent Hash helper.
 */
public final class FrameHeader {
    public static final int HEADER_LEN = 48;
    public static final int MAX_FRAME_BODY_LEN = 64 * 1024;
    public static final int BATCH_ENTRY_HEADER_LEN = 32;

    public static final int FLAG_HAS_EXT = 1 << 5;
    public static final int FLAG_CHUNKED = 1 << 6;
    public static final int FLAG_CRC_EN = 1 << 7;

    public static final int EXT_TAG_ORIGIN_CLUSTER = 0x07;
    public static final int ORIGIN_CLUSTER_EXT_LEN = 9;

    public static final int UPDATE_DELIVER_AT = 1 << 0;
    public static final int UPDATE_PAYLOAD = 1 << 1;
    public static final int UPDATE_CATEGORY = 1 << 2;
    public static final int UPDATE_PRIORITY = 1 << 3;
    public static final int UPDATE_IF_UNDELIVERED_ONLY = 1 << 4;

    public final Opcode opcode;
    public final int flags;
    public final int subjectId;
    public final byte[] msgUuid;
    public final long deliverAtMs;
    public final int maxConsumers;
    public final int bodyLen;
    public final int aux;
    public final int crc32c;

    public FrameHeader(
            Opcode opcode,
            int flags,
            int subjectId,
            byte[] msgUuid,
            long deliverAtMs,
            int maxConsumers,
            int bodyLen,
            int aux,
            int crc32c
    ) {
        this.opcode = opcode;
        this.flags = flags;
        this.subjectId = subjectId;
        this.msgUuid = msgUuid != null && msgUuid.length == 16 ? msgUuid : UuidV7.NIL_BYTES;
        this.deliverAtMs = deliverAtMs;
        this.maxConsumers = maxConsumers;
        this.bodyLen = bodyLen;
        this.aux = aux;
        this.crc32c = crc32c;
    }

    public static int makeFlags(DeliveryTier tier, int priority, boolean crc, boolean hasExt) {
        int p = Math.max(0, Math.min(7, priority));
        int f = (tier.code & 0x03) | ((p & 0x07) << 2);
        if (hasExt) f |= FLAG_HAS_EXT;
        if (crc) f |= FLAG_CRC_EN;
        return f;
    }

    public boolean hasExt() {
        return (flags & FLAG_HAS_EXT) != 0;
    }

    public boolean crcEnabled() {
        return (flags & FLAG_CRC_EN) != 0;
    }

    public static int computeCrc32c(byte[] data, int off, int len) {
        CRC32C c = new CRC32C();
        c.update(data, off, len);
        return (int) c.getValue();
    }

    public static byte[] encodeOriginClusterExt(int clusterId) {
        ByteBuffer bb = ByteBuffer.allocate(ORIGIN_CLUSTER_EXT_LEN).order(ByteOrder.LITTLE_ENDIAN);
        bb.putShort((short) 7);
        bb.put((byte) EXT_TAG_ORIGIN_CLUSTER);
        bb.putShort((short) 4);
        bb.putInt(clusterId);
        return bb.array();
    }

    public static Integer parseOriginClusterFromExt(byte[] extRaw) {
        int pos = 0;
        while (pos < extRaw.length) {
            if (pos + 3 > extRaw.length) {
                throw new ZroException("Malformed ZROv1 extended headers");
            }
            int tag = extRaw[pos] & 0xFF;
            int vlen = (extRaw[pos + 1] & 0xFF) | ((extRaw[pos + 2] & 0xFF) << 8);
            pos += 3;
            if (pos + vlen > extRaw.length) {
                throw new ZroException("Truncated ZROv1 extended header value");
            }
            if (tag == EXT_TAG_ORIGIN_CLUSTER) {
                if (vlen != 4) {
                    throw new ZroException("Invalid OriginClusterId TLV length");
                }
                return ByteBuffer.wrap(extRaw, pos, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            }
            pos += vlen;
        }
        return null;
    }

    public byte[] encode(byte[] payload, byte[] extBlock) {
        int extLen = extBlock != null ? extBlock.length : 0;
        int payLen = payload != null ? payload.length : 0;
        int totalBody = extLen + payLen;
        if (totalBody > MAX_FRAME_BODY_LEN) {
            throw new ZroException("Frame body (" + totalBody + ") exceeds 64 KiB limit");
        }
        int effectiveFlags = extLen > 0 ? (flags | FLAG_HAS_EXT) : flags;

        byte[] out = new byte[HEADER_LEN + totalBody];
        ByteBuffer bb = ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN);
        out[0] = 'Z';
        out[1] = 'R';
        out[2] = (byte) (opcode.code & 0x3F);
        out[3] = (byte) (effectiveFlags & 0xFF);
        bb.putInt(4, subjectId);
        System.arraycopy(msgUuid, 0, out, 8, 16);
        bb.putLong(24, Math.max(0L, deliverAtMs));
        bb.putInt(32, maxConsumers);
        bb.putInt(36, totalBody);
        bb.putInt(40, aux);
        bb.putInt(44, 0);

        int pos = HEADER_LEN;
        if (extLen > 0) {
            System.arraycopy(extBlock, 0, out, pos, extLen);
            pos += extLen;
        }
        if (payLen > 0) {
            System.arraycopy(payload, 0, out, pos, payLen);
        }

        if ((effectiveFlags & FLAG_CRC_EN) != 0) {
            CRC32C crc = new CRC32C();
            crc.update(out, 0, 44);
            if (totalBody > 0) {
                crc.update(out, HEADER_LEN, totalBody);
            }
            bb.putInt(44, (int) crc.getValue());
        }
        return out;
    }

    public static FrameHeader decodeHeader(byte[] raw48) {
        if (raw48.length < HEADER_LEN) {
            throw new ZroException("Incomplete ZROv1 header");
        }
        if (raw48[0] != 'Z' || raw48[1] != 'R') {
            throw new ZroException("Invalid ZROv1 magic bytes");
        }
        if (((raw48[2] & 0xFF) >>> 6) != 0) {
            throw new ZroException("Unsupported ZROv1 protocol version");
        }
        Opcode op = Opcode.fromCode(raw48[2] & 0x3F);
        int flags = raw48[3] & 0xFF;
        ByteBuffer bb = ByteBuffer.wrap(raw48).order(ByteOrder.LITTLE_ENDIAN);
        int subjectId = bb.getInt(4);
        byte[] uuid = new byte[16];
        System.arraycopy(raw48, 8, uuid, 0, 16);
        long deliverAtMs = bb.getLong(24);
        int maxConsumers = bb.getInt(32);
        int bodyLen = bb.getInt(36);
        int aux = bb.getInt(40);
        int crc32c = bb.getInt(44);

        if (bodyLen < 0 || bodyLen > MAX_FRAME_BODY_LEN) {
            throw new ZroException("Incoming frame body exceeds 64 KiB limit: " + bodyLen);
        }
        return new FrameHeader(op, flags, subjectId, uuid, deliverAtMs, maxConsumers, bodyLen, aux, crc32c);
    }

    public record TopologyNode(int nodeId, String clientAddr) {}
    public record TopologyPartition(int partitionId, int leaderId, long term) {}
    public record TopologySnapshot(int selfNodeId, int numPartitions, List<TopologyNode> nodes, List<TopologyPartition> partitions) {}

    public static TopologySnapshot decodeTopology(byte[] body) {
        ByteBuffer bb = ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN);
        int selfNodeId = bb.getInt();
        int numPartitions = bb.getShort() & 0xFFFF;
        int nodeCount = bb.getShort() & 0xFFFF;
        List<TopologyNode> nodes = new ArrayList<>(nodeCount);
        for (int i = 0; i < nodeCount; i++) {
            int nid = bb.getInt();
            int alen = bb.getShort() & 0xFFFF;
            byte[] ab = new byte[alen];
            bb.get(ab);
            nodes.add(new TopologyNode(nid, new String(ab, StandardCharsets.UTF_8)));
        }
        int partCount = bb.getShort() & 0xFFFF;
        List<TopologyPartition> parts = new ArrayList<>(partCount);
        for (int i = 0; i < partCount; i++) {
            int pid = bb.getShort() & 0xFFFF;
            int lid = bb.getInt();
            long term = bb.getLong();
            parts.add(new TopologyPartition(pid, lid, term));
        }
        return new TopologySnapshot(selfNodeId, numPartitions, nodes, parts);
    }

    /**
     * Deterministic subject-to-partition mapper (FNV-1a 64-bit + Google Jump Consistent Hash).
     * Matches Rust, Go, and JS SDKs byte-for-byte.
     */
    public static int partitionForSubject(String subject, int numPartitions) {
        if (numPartitions <= 1) return 0;
        byte[] bytes = subject.getBytes(StandardCharsets.UTF_8);
        long hash = 0xcbf29ce484222325L;
        for (byte b : bytes) {
            hash ^= (b & 0xFFL);
            hash *= 0x00000100000001B3L;
        }
        long b = -1L;
        long j = 0L;
        long key = hash;
        while (j < numPartitions) {
            b = j;
            key = key * 2862933555777941757L + 1L;
            j = (long) ((b + 1) * (2147483648.0 / (double) ((key >>> 33) + 1L)));
        }
        return (int) b;
    }
}
