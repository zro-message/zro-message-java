package io.zromessage.client;

import java.security.SecureRandom;
import java.util.Arrays;

/**
 * RFC 9562 monotonic UUIDv7 generator and validator (16-byte big-endian).
 */
public final class UuidV7 {
    public static final byte[] NIL_BYTES = new byte[16];
    private static final SecureRandom RNG = new SecureRandom();
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private static long lastMs = 0L;
    private static int lastSeq = 0;

    private final byte[] bytes;

    private UuidV7(byte[] bytes) {
        if (bytes == null || bytes.length != 16) {
            throw new IllegalArgumentException("UUIDv7 must be exactly 16 bytes");
        }
        this.bytes = bytes;
    }

    public static synchronized UuidV7 now() {
        long ms = System.currentTimeMillis();
        if (ms <= lastMs) {
            lastSeq++;
            if (lastSeq > 0x0FFF) {
                lastMs++;
                lastSeq = 0;
            }
            ms = lastMs;
        } else {
            lastMs = ms;
            lastSeq = RNG.nextInt(0x0400);
        }

        byte[] out = new byte[16];
        out[0] = (byte) ((ms >>> 40) & 0xFF);
        out[1] = (byte) ((ms >>> 32) & 0xFF);
        out[2] = (byte) ((ms >>> 24) & 0xFF);
        out[3] = (byte) ((ms >>> 16) & 0xFF);
        out[4] = (byte) ((ms >>> 8) & 0xFF);
        out[5] = (byte) (ms & 0xFF);

        // Version 7 (0x7) + 12-bit monotonic sequence
        out[6] = (byte) (0x70 | ((lastSeq >>> 8) & 0x0F));
        out[7] = (byte) (lastSeq & 0xFF);

        byte[] tail = new byte[8];
        RNG.nextBytes(tail);
        // Variant RFC 9562 (0b10xxxxxx)
        out[8] = (byte) ((tail[0] & 0x3F) | 0x80);
        System.arraycopy(tail, 1, out, 9, 7);

        return new UuidV7(out);
    }

    public static UuidV7 fromBytes(byte[] bytes) {
        if (bytes == null || bytes.length != 16) {
            throw new IllegalArgumentException("UUIDv7 must be exactly 16 bytes");
        }
        return new UuidV7(Arrays.copyOf(bytes, 16));
    }

    public static UuidV7 fromString(String uuid) {
        if (uuid == null || uuid.length() != 36
                || uuid.charAt(8) != '-' || uuid.charAt(13) != '-'
                || uuid.charAt(18) != '-' || uuid.charAt(23) != '-') {
            throw new IllegalArgumentException("Invalid canonical UUID string: " + uuid);
        }
        String hex = uuid.replace("-", "");
        byte[] out = new byte[16];
        for (int i = 0; i < 16; i++) {
            int hi = Character.digit(hex.charAt(i * 2), 16);
            int lo = Character.digit(hex.charAt(i * 2 + 1), 16);
            if (hi < 0 || lo < 0) {
                throw new IllegalArgumentException("Invalid hex in UUID: " + uuid);
            }
            out[i] = (byte) ((hi << 4) | lo);
        }
        UuidV7 inst = new UuidV7(out);
        if (!inst.isValidV7()) {
            throw new IllegalArgumentException("UUID is not a valid RFC 9562 UUIDv7: " + uuid);
        }
        return inst;
    }

    public boolean isValidV7() {
        int ver = (bytes[6] >>> 4) & 0x0F;
        int variant = (bytes[8] >>> 6) & 0x03;
        return ver == 7 && variant == 2;
    }

    public long timestampMs() {
        return ((bytes[0] & 0xFFL) << 40)
                | ((bytes[1] & 0xFFL) << 32)
                | ((bytes[2] & 0xFFL) << 24)
                | ((bytes[3] & 0xFFL) << 16)
                | ((bytes[4] & 0xFFL) << 8)
                | (bytes[5] & 0xFFL);
    }

    public byte[] bytes() {
        return Arrays.copyOf(bytes, 16);
    }

    byte[] rawBytes() {
        return bytes;
    }

    @Override
    public String toString() {
        char[] c = new char[36];
        int p = 0;
        for (int i = 0; i < 16; i++) {
            if (i == 4 || i == 6 || i == 8 || i == 10) {
                c[p++] = '-';
            }
            int v = bytes[i] & 0xFF;
            c[p++] = HEX[v >>> 4];
            c[p++] = HEX[v & 0x0F];
        }
        return new String(c);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof UuidV7 other && Arrays.equals(this.bytes, other.bytes);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(bytes);
    }
}
