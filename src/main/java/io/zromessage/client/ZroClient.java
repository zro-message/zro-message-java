package io.zromessage.client;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32C;

/**
 * Production-grade zero-dependency Java 17+ native ZROv1 client (TCP & TLS 1.3).
 */
public class ZroClient implements AutoCloseable {
    public record PublishAck(UuidV7 uuid, int seq) {}
    public record CancelAck(int status, int alreadyDelivered) {}
    public record UpdateAck(int status, int alreadyDelivered) {}
    public record BatchEntry(byte[] payload, int maxConsumers, long deliverAtMs, UuidV7 uuid) {
        public static BatchEntry of(String payload) {
            return new BatchEntry(payload.getBytes(StandardCharsets.UTF_8), PublishOptions.CATEGORY_BROADCAST, 0L, null);
        }
        public static BatchEntry of(byte[] payload, int maxConsumers) {
            return new BatchEntry(payload, maxConsumers, 0L, null);
        }
    }

    public static final class ClientOptions {
        public Duration connectTimeout = Duration.ofSeconds(5);
        public Duration controlTimeout = Duration.ofSeconds(5);
        public String authToken = null;
        public SSLContext sslContext = null;

        public ClientOptions withConnectTimeout(Duration d) { this.connectTimeout = d; return this; }
        public ClientOptions withControlTimeout(Duration d) { this.controlTimeout = d; return this; }
        public ClientOptions withAuthToken(String token) { this.authToken = token; return this; }
        public ClientOptions withSslContext(SSLContext ctx) { this.sslContext = ctx; return this; }
    }

    private static final class SubTracker {
        final int window;
        int consumedMsgs = 0;
        long consumedBytes = 0L;
        SubTracker(int window) { this.window = window; }
    }

    private final Socket socket;
    private final BufferedInputStream in;
    private final BufferedOutputStream out;
    private final int controlTimeoutMs;
    private final Map<String, Integer> subjectCache = new HashMap<>();
    private final Map<Integer, SubTracker> subTrackers = new HashMap<>();
    private final ArrayDeque<ZroMessage> bufferedDeliveries = new ArrayDeque<>();
    private int nextSubId = 1;
    private boolean closed = false;

    private ZroClient(Socket socket, int controlTimeoutMs) throws IOException {
        this.socket = socket;
        this.controlTimeoutMs = controlTimeoutMs;
        this.in = new BufferedInputStream(socket.getInputStream(), 65536);
        this.out = new BufferedOutputStream(socket.getOutputStream(), 65536);
    }

    public static ZroClient connect(String addr) {
        return connect(addr, new ClientOptions());
    }

    public static ZroClient connect(String addr, ClientOptions opts) {
        int sep = addr.lastIndexOf(':');
        if (sep <= 0) {
            throw new IllegalArgumentException("Expected host:port address, got: " + addr);
        }
        String host = addr.substring(0, sep).replace("[", "").replace("]", "");
        int port = Integer.parseInt(addr.substring(sep + 1));
        int connectMs = (int) Math.max(100, opts.connectTimeout.toMillis());
        int controlMs = (int) Math.max(100, opts.controlTimeout.toMillis());

        try {
            Socket sock;
            if (opts.sslContext != null) {
                SSLSocket ssl = (SSLSocket) opts.sslContext.getSocketFactory().createSocket();
                ssl.connect(new InetSocketAddress(host, port), connectMs);
                ssl.setEnabledProtocols(new String[]{"TLSv1.3", "TLSv1.2"});
                ssl.startHandshake();
                sock = ssl;
            } else {
                sock = new Socket();
                sock.connect(new InetSocketAddress(host, port), connectMs);
            }
            sock.setTcpNoDelay(true);
            sock.setKeepAlive(true);
            sock.setSoTimeout(controlMs);

            ZroClient cli = new ZroClient(sock, controlMs);
            if (opts.authToken != null && !opts.authToken.isEmpty()) {
                cli.authenticate(opts.authToken);
            }
            return cli;
        } catch (IOException e) {
            throw new ZroException("Failed to connect to " + addr, e);
        }
    }

    public synchronized boolean isClosed() {
        return closed || socket.isClosed();
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    public synchronized void authenticate(String token) {
        byte[] frame = new FrameHeader(Opcode.AUTH, 0, 0, UuidV7.NIL_BYTES, 0L, 0, 0, 0, 0)
                .encode(token.getBytes(StandardCharsets.UTF_8), null);
        writeAndFlush(frame);
        DecodedFrame ack = readControlFrame(Opcode.AUTH_ACK);
        if (ack.header.aux != 0) {
            throw new BrokerException(ack.header.aux, "Authentication rejected (code " + ack.header.aux + ")");
        }
    }

    public synchronized double ping() {
        long t0 = System.nanoTime();
        byte[] frame = new FrameHeader(Opcode.PING, 0, 0, UuidV7.NIL_BYTES, 0L, 0, 0, 0, 0)
                .encode(null, null);
        writeAndFlush(frame);
        readControlFrame(Opcode.PONG);
        return (System.nanoTime() - t0) / 1_000_000.0;
    }

    public synchronized int registerSubject(String subject) {
        Integer cached = subjectCache.get(subject);
        if (cached != null) return cached;
        byte[] frame = new FrameHeader(Opcode.REG_SUBJECT, 0, 0, UuidV7.NIL_BYTES, 0L, 0, 0, 0, 0)
                .encode(subject.getBytes(StandardCharsets.UTF_8), null);
        writeAndFlush(frame);
        DecodedFrame ack = readControlFrame(Opcode.REG_SUBJECT_ACK);
        if (subjectCache.size() >= 65536) {
            subjectCache.clear();
        }
        subjectCache.put(subject, ack.header.subjectId);
        return ack.header.subjectId;
    }

    public synchronized UuidV7 publish(String subject, String payload, PublishOptions opts) {
        return publish(subject, payload.getBytes(StandardCharsets.UTF_8), opts);
    }

    public synchronized UuidV7 publish(String subject, byte[] payload, PublishOptions opts) {
        PublishOptions o = opts != null ? opts : PublishOptions.broadcast().withTier(DeliveryTier.EPHEMERAL);
        int sid = registerSubject(subject);
        UuidV7 uuid = o.msgUuid != null ? o.msgUuid : UuidV7.now();
        byte[] ext = o.originClusterId != null ? FrameHeader.encodeOriginClusterExt(o.originClusterId) : null;
        int flags = FrameHeader.makeFlags(o.tier, o.priority, o.crc, ext != null);
        byte[] frame = new FrameHeader(Opcode.PUB, flags, sid, uuid.rawBytes(), o.deliverAtMs, o.maxConsumers, 0, 0, 0)
                .encode(payload, ext);
        writeAndFlush(frame);
        return uuid;
    }

    public synchronized PublishAck publishDurable(String subject, String payload, PublishOptions opts) {
        return publishDurable(subject, payload.getBytes(StandardCharsets.UTF_8), opts);
    }

    public synchronized PublishAck publishDurable(String subject, byte[] payload, PublishOptions opts) {
        PublishOptions o = (opts != null ? opts : PublishOptions.oneToOne()).withTier(DeliveryTier.LOCAL_WAL);
        return publishAcked(subject, payload, o);
    }

    public synchronized PublishAck publishQuorum(String subject, String payload, PublishOptions opts) {
        return publishQuorum(subject, payload.getBytes(StandardCharsets.UTF_8), opts);
    }

    public synchronized PublishAck publishQuorum(String subject, byte[] payload, PublishOptions opts) {
        PublishOptions o = (opts != null ? opts : PublishOptions.oneToOne()).withTier(DeliveryTier.QUORUM);
        return publishAcked(subject, payload, o);
    }

    private PublishAck publishAcked(String subject, byte[] payload, PublishOptions o) {
        UuidV7 uuid = publish(subject, payload, o);
        DecodedFrame ack = readControlFrame(Opcode.PUB_ACK);
        if (!Arrays.equals(ack.header.msgUuid, uuid.rawBytes())) {
            close();
            throw new ZroException("PUB_ACK UUID correlation mismatch");
        }
        return new PublishAck(uuid, ack.header.aux);
    }

    public synchronized List<UuidV7> publishBatch(String subject, List<BatchEntry> entries, DeliveryTier tier, int priority, boolean crc) {
        if (entries == null || entries.isEmpty()) return List.of();
        int sid = registerSubject(subject);
        int flags = FrameHeader.makeFlags(tier, priority, crc, false);

        List<UuidV7> ids = new ArrayList<>(entries.size());
        List<byte[]> encoded = new ArrayList<>(entries.size());
        for (BatchEntry e : entries) {
            UuidV7 id = e.uuid() != null ? e.uuid() : UuidV7.now();
            byte[] p = e.payload() != null ? e.payload() : new byte[0];
            if (FrameHeader.BATCH_ENTRY_HEADER_LEN + p.length > FrameHeader.MAX_FRAME_BODY_LEN) {
                throw new ZroException("Batch entry exceeds 64 KiB frame limit");
            }
            byte[] rec = new byte[FrameHeader.BATCH_ENTRY_HEADER_LEN + p.length];
            ByteBuffer bb = ByteBuffer.wrap(rec).order(ByteOrder.LITTLE_ENDIAN);
            bb.putInt(0, p.length);
            System.arraycopy(id.rawBytes(), 0, rec, 4, 16);
            bb.putLong(20, Math.max(0L, e.deliverAtMs()));
            bb.putInt(28, e.maxConsumers());
            System.arraycopy(p, 0, rec, 32, p.length);
            ids.add(id);
            encoded.add(rec);
        }

        int i = 0;
        while (i < encoded.size()) {
            int start = i;
            int bodyBytes = 0;
            int count = 0;
            while (i < encoded.size() && bodyBytes + encoded.get(i).length <= FrameHeader.MAX_FRAME_BODY_LEN) {
                bodyBytes += encoded.get(i).length;
                count++;
                i++;
            }
            byte[] body = new byte[bodyBytes];
            int pos = 0;
            for (int k = start; k < start + count; k++) {
                byte[] rec = encoded.get(k);
                System.arraycopy(rec, 0, body, pos, rec.length);
                pos += rec.length;
            }
            byte[] frame = new FrameHeader(Opcode.PUB_BATCH, flags, sid, UuidV7.now().rawBytes(), 0L, 0, 0, count, 0)
                    .encode(body, null);
            writeAndFlush(frame);
        }
        return ids;
    }

    public synchronized int subscribe(String pattern, int creditWindow) {
        int subId = nextSubId++;
        int win = Math.max(1, creditWindow);
        byte[] frame = new FrameHeader(Opcode.SUB, 0, 0, UuidV7.NIL_BYTES, 0L, win, 0, subId, 0)
                .encode(pattern.getBytes(StandardCharsets.UTF_8), null);
        writeAndFlush(frame);
        DecodedFrame ack = readControlFrame(Opcode.SUB);
        if (ack.header.aux != subId) {
            close();
            throw new ZroException("SUB ACK mismatch: expected " + subId + ", got " + ack.header.aux);
        }
        subTrackers.put(subId, new SubTracker(win));
        return subId;
    }

    public synchronized void unsubscribe(int subId) {
        subTrackers.remove(subId);
        byte[] frame = new FrameHeader(Opcode.UNSUB, 0, 0, UuidV7.NIL_BYTES, 0L, 0, 0, subId, 0)
                .encode(null, null);
        writeAndFlush(frame);
    }

    public synchronized ZroMessage nextMessage(Duration timeout) {
        if (!bufferedDeliveries.isEmpty()) {
            return bufferedDeliveries.pollFirst();
        }
        int timeoutMs = timeout != null ? (int) Math.max(1, timeout.toMillis()) : controlTimeoutMs;
        try {
            socket.setSoTimeout(timeoutMs);
            while (true) {
                DecodedFrame f = readNextFrame();
                if (f == null) return null;
                if (f.header.opcode == Opcode.DELIVER) {
                    return toMessage(f);
                }
                if (f.header.opcode == Opcode.NOT_LEADER) {
                    throw new NotLeaderException(f.header.aux, new String(f.payload, StandardCharsets.UTF_8));
                }
                if (f.header.opcode == Opcode.ERROR) {
                    throw new BrokerException(f.header.aux);
                }
            }
        } catch (IOException e) {
            close();
            throw new ZroException("Read failed on nextMessage", e);
        } finally {
            try {
                if (!socket.isClosed()) socket.setSoTimeout(controlTimeoutMs);
            } catch (IOException ignored) {
            }
        }
    }

    public synchronized void ack(ZroMessage msg) {
        byte[] frame = new FrameHeader(Opcode.ACK, 0, msg.subjectId(), msg.uuid().rawBytes(), 0L, 0, 0, msg.subId(), 0)
                .encode(null, null);
        writeAndFlush(frame);
    }

    public synchronized void nack(ZroMessage msg, Duration retryDelay) {
        long deliverAtMs = (retryDelay != null && !retryDelay.isZero() && !retryDelay.isNegative())
                ? System.currentTimeMillis() + retryDelay.toMillis()
                : 0L;
        byte[] frame = new FrameHeader(Opcode.NACK, 0, msg.subjectId(), msg.uuid().rawBytes(), deliverAtMs, 0, 0, msg.subId(), 0)
                .encode(null, null);
        writeAndFlush(frame);
    }

    public synchronized void term(ZroMessage msg) {
        byte[] frame = new FrameHeader(Opcode.TERM, 0, msg.subjectId(), msg.uuid().rawBytes(), 0L, 0, 0, msg.subId(), 0)
                .encode(null, null);
        writeAndFlush(frame);
    }

    public synchronized CancelAck cancel(String subject, UuidV7 uuid) {
        int sid = registerSubject(subject);
        byte[] frame = new FrameHeader(Opcode.CANCEL, 0, sid, uuid.rawBytes(), 0L, 0, 0, 0, 0)
                .encode(null, null);
        writeAndFlush(frame);
        DecodedFrame ack = readControlFrame(Opcode.CANCEL_ACK);
        return new CancelAck(ack.header.aux & 0xFF, (ack.header.aux >>> 8) & 0xFFFFFF);
    }

    public synchronized UpdateAck update(String subject, UuidV7 uuid, UpdateOptions opts) {
        int mask = 0;
        if (opts.deliverAtMs != null) mask |= FrameHeader.UPDATE_DELIVER_AT;
        if (opts.payload != null) mask |= FrameHeader.UPDATE_PAYLOAD;
        if (opts.maxConsumers != null) mask |= FrameHeader.UPDATE_CATEGORY;
        if (opts.priority != null) mask |= FrameHeader.UPDATE_PRIORITY;
        if (mask == 0) {
            throw new IllegalArgumentException("UpdateOptions must mutate at least one field");
        }
        if (opts.ifUndeliveredOnly) mask |= FrameHeader.UPDATE_IF_UNDELIVERED_ONLY;

        int sid = registerSubject(subject);
        int flags = FrameHeader.makeFlags(DeliveryTier.POLICY_DEFAULT, opts.priority != null ? opts.priority : 0, opts.crc, false);
        byte[] frame = new FrameHeader(
                Opcode.UPDATE,
                flags,
                sid,
                uuid.rawBytes(),
                opts.deliverAtMs != null ? opts.deliverAtMs : 0L,
                opts.maxConsumers != null ? opts.maxConsumers : 0,
                0,
                mask,
                0
        ).encode(opts.payload, null);
        writeAndFlush(frame);
        DecodedFrame ack = readControlFrame(Opcode.UPDATE_ACK);
        return new UpdateAck(ack.header.aux & 0xFF, (ack.header.aux >>> 8) & 0xFFFFFF);
    }

    public synchronized FrameHeader.TopologySnapshot clusterTopology() {
        byte[] frame = new FrameHeader(Opcode.CLUSTER_TOPOLOGY, 0, 0, UuidV7.NIL_BYTES, 0L, 0, 0, 0, 0)
                .encode(null, null);
        writeAndFlush(frame);
        DecodedFrame ack = readControlFrame(Opcode.CLUSTER_TOPOLOGY_ACK);
        return FrameHeader.decodeTopology(ack.payload);
    }

    private ZroMessage toMessage(DecodedFrame f) {
        accountCredit(f.header.aux, f.payload.length);
        Integer origin = f.extRaw.length > 0 ? FrameHeader.parseOriginClusterFromExt(f.extRaw) : null;
        return new ZroMessage(
                this,
                UuidV7.fromBytes(f.header.msgUuid),
                f.header.subjectId,
                f.header.aux,
                f.header.maxConsumers,
                f.header.deliverAtMs,
                origin,
                f.payload
        );
    }

    private void accountCredit(int subId, int payloadLen) {
        SubTracker tr = subTrackers.get(subId);
        if (tr == null) return;
        tr.consumedMsgs++;
        tr.consumedBytes += payloadLen;
        int threshold = Math.max(1, tr.window / 2);
        if (tr.consumedMsgs >= threshold) {
            int msgs = tr.consumedMsgs;
            long bytes = Math.max(tr.consumedBytes, (long) msgs * 65536L);
            tr.consumedMsgs = 0;
            tr.consumedBytes = 0;
            ByteBuffer bb = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN);
            bb.putInt(msgs);
            bb.putLong(bytes);
            byte[] creditFrame = new FrameHeader(Opcode.CREDIT, 0, 0, UuidV7.NIL_BYTES, 0L, 0, 0, subId, 0)
                    .encode(bb.array(), null);
            writeAndFlush(creditFrame);
        }
    }

    private DecodedFrame readControlFrame(Opcode expected) {
        try {
            socket.setSoTimeout(controlTimeoutMs);
            while (true) {
                DecodedFrame f = readNextFrame();
                if (f == null) {
                    close();
                    throw new ZroException("Timed out waiting for " + expected);
                }
                if (f.header.opcode == expected) return f;
                if (f.header.opcode == Opcode.DELIVER) {
                    bufferedDeliveries.addLast(toMessage(f));
                    continue;
                }
                if (f.header.opcode == Opcode.CANCEL_NOTIFY) continue;
                if (f.header.opcode == Opcode.NOT_LEADER) {
                    throw new NotLeaderException(f.header.aux, new String(f.payload, StandardCharsets.UTF_8));
                }
                if (f.header.opcode == Opcode.ERROR) {
                    throw new BrokerException(f.header.aux);
                }
                close();
                throw new ZroException("Unexpected opcode " + f.header.opcode + " (expected " + expected + ")");
            }
        } catch (IOException e) {
            close();
            throw new ZroException("I/O error waiting for " + expected, e);
        }
    }

    private record DecodedFrame(FrameHeader header, byte[] extRaw, byte[] payload) {}

    private DecodedFrame readNextFrame() throws IOException {
        byte[] raw48 = new byte[FrameHeader.HEADER_LEN];
        try {
            readFully(raw48);
        } catch (SocketTimeoutException e) {
            return null;
        }
        FrameHeader hdr = FrameHeader.decodeHeader(raw48);
        byte[] body = new byte[hdr.bodyLen];
        if (hdr.bodyLen > 0) {
            readFully(body);
        }
        if (hdr.crcEnabled()) {
            CRC32C crc = new CRC32C();
            crc.update(raw48, 0, 44);
            if (hdr.bodyLen > 0) crc.update(body, 0, hdr.bodyLen);
            if ((int) crc.getValue() != hdr.crc32c) {
                close();
                throw new ZroException("CRC32C checksum mismatch on incoming frame");
            }
        }
        byte[] extRaw = new byte[0];
        byte[] payload = body;
        if (hdr.hasExt()) {
            if (body.length < 2) throw new ZroException("Malformed extended headers");
            int extLen = (body[0] & 0xFF) | ((body[1] & 0xFF) << 8);
            if (body.length < 2 + extLen) throw new ZroException("Truncated extended headers");
            extRaw = Arrays.copyOfRange(body, 2, 2 + extLen);
            payload = Arrays.copyOfRange(body, 2 + extLen, body.length);
        }
        return new DecodedFrame(hdr, extRaw, payload);
    }

    private void readFully(byte[] buf) throws IOException {
        int off = 0;
        while (off < buf.length) {
            int n = in.read(buf, off, buf.length - off);
            if (n < 0) throw new EOFException("Connection closed by zromessage broker");
            off += n;
        }
    }

    private void writeAndFlush(byte[] data) {
        if (closed) throw new ZroException("ZroClient is closed");
        try {
            out.write(data);
            out.flush();
        } catch (IOException e) {
            close();
            throw new ZroException("Failed to write frame to zromessage", e);
        }
    }
}
