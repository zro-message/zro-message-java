package io.zromessage.client;

import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

class ProtocolTest {
    @Test
    void crc32cMatchesRfc3720Vector() {
        byte[] data = "123456789".getBytes(StandardCharsets.UTF_8);
        assertEquals(0xe3069283, FrameHeader.computeCrc32c(data, 0, data.length));
    }

    @Test
    void uuidV7IsMonotonicValidAndRoundtrips() {
        UuidV7 a = UuidV7.now();
        UuidV7 b = UuidV7.now();
        assertTrue(a.isValidV7());
        assertTrue(b.isValidV7());
        assertTrue(a.timestampMs() > 0);
        assertTrue(b.toString().compareTo(a.toString()) > 0);
        assertEquals(a, UuidV7.fromString(a.toString()));
    }

    @Test
    void frameEncodeDecodeWithCrcAndOriginClusterId() {
        UuidV7 id = UuidV7.now();
        byte[] ext = FrameHeader.encodeOriginClusterExt(11);
        byte[] payload = "hello-java".getBytes(StandardCharsets.UTF_8);
        int flags = FrameHeader.makeFlags(DeliveryTier.LOCAL_WAL, 3, true, true);
        byte[] wire = new FrameHeader(Opcode.PUB, flags, 9, id.rawBytes(), 1700000000000L, 1, 0, 0, 0)
                .encode(payload, ext);

        FrameHeader dec = FrameHeader.decodeHeader(Arrays.copyOfRange(wire, 0, FrameHeader.HEADER_LEN));
        assertEquals(Opcode.PUB, dec.opcode);
        assertEquals(9, dec.subjectId);
        assertTrue(dec.crcEnabled());
        assertTrue(dec.hasExt());

        byte[] body = Arrays.copyOfRange(wire, FrameHeader.HEADER_LEN, wire.length);
        int extLen = (body[0] & 0xFF) | ((body[1] & 0xFF) << 8);
        byte[] extRaw = Arrays.copyOfRange(body, 2, 2 + extLen);
        byte[] decPayload = Arrays.copyOfRange(body, 2 + extLen, body.length);

        assertEquals(11, FrameHeader.parseOriginClusterFromExt(extRaw));
        assertEquals("hello-java", new String(decPayload, StandardCharsets.UTF_8));
    }

    @Test
    void partitionForSubjectIsDeterministic() {
        int p1 = FrameHeader.partitionForSubject("orders.btcusd", 64);
        int p2 = FrameHeader.partitionForSubject("orders.btcusd", 64);
        assertEquals(p1, p2);
        assertTrue(p1 >= 0 && p1 < 64);
    }
}
