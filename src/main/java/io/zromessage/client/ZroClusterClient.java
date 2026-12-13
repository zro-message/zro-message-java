package io.zromessage.client;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Thread-safe, partition-aware smart 1-hop Multi-Raft client for Java 17+.
 */
public final class ZroClusterClient implements AutoCloseable {
    private final List<String> seeds;
    private final ZroClient.ClientOptions opts;
    private final Map<String, ZroClient> conns = new HashMap<>();
    private FrameHeader.TopologySnapshot topology;

    private ZroClusterClient(
            List<String> seeds,
            ZroClient.ClientOptions opts,
            String initialAddr,
            ZroClient initialCli,
            FrameHeader.TopologySnapshot topology
    ) {
        this.seeds = List.copyOf(seeds);
        this.opts = opts;
        this.conns.put(initialAddr, initialCli);
        this.topology = topology;
    }

    public static ZroClusterClient connect(List<String> seeds) {
        return connect(seeds, new ZroClient.ClientOptions());
    }

    public static ZroClusterClient connect(List<String> seeds, ZroClient.ClientOptions opts) {
        if (seeds == null || seeds.isEmpty()) {
            throw new IllegalArgumentException("At least one seed address is required");
        }
        RuntimeException last = new ZroException("No seed nodes reachable");
        for (String seed : seeds) {
            try {
                ZroClient cli = ZroClient.connect(seed, opts);
                FrameHeader.TopologySnapshot topo = cli.clusterTopology();
                return new ZroClusterClient(seeds, opts, seed, cli, topo);
            } catch (BrokerException e) {
                if (e.statusCode() == 400 || e.statusCode() == 401 || e.statusCode() == 403) {
                    throw e;
                }
                last = e;
            } catch (RuntimeException e) {
                last = e;
            }
        }
        throw last;
    }

    public synchronized FrameHeader.TopologySnapshot topology() {
        return topology;
    }

    public synchronized FrameHeader.TopologySnapshot refreshTopology() {
        Set<String> addrs = new LinkedHashSet<>();
        for (FrameHeader.TopologyNode n : topology.nodes()) {
            addrs.add(n.clientAddr());
        }
        addrs.addAll(seeds);
        RuntimeException last = new ZroException("Failed to refresh topology");
        for (String addr : addrs) {
            try {
                ZroClient cli = getConn(addr);
                topology = cli.clusterTopology();
                return topology;
            } catch (RuntimeException e) {
                dropConn(addr);
                last = e;
            }
        }
        throw last;
    }

    public ZroClient.PublishAck publishQuorum(String subject, byte[] payload, PublishOptions opts) {
        PublishOptions effective = (opts != null ? opts : PublishOptions.oneToOne());
        if (effective.msgUuid == null) {
            effective.withUuid(UuidV7.now());
        }
        return withLeaderRetry(subject, cli -> cli.publishQuorum(subject, payload, effective));
    }

    public ZroClient.CancelAck cancel(String subject, UuidV7 uuid) {
        return withLeaderRetry(subject, cli -> cli.cancel(subject, uuid));
    }

    public ZroClient.UpdateAck update(String subject, UuidV7 uuid, UpdateOptions opts) {
        return withLeaderRetry(subject, cli -> cli.update(subject, uuid, opts));
    }

    @Override
    public synchronized void close() {
        List<ZroClient> all = new ArrayList<>(conns.values());
        conns.clear();
        for (ZroClient c : all) {
            c.close();
        }
    }

    private synchronized String leaderAddrFor(String subject) {
        int pid = FrameHeader.partitionForSubject(subject, topology.numPartitions());
        for (FrameHeader.TopologyPartition p : topology.partitions()) {
            if (p.partitionId() == pid && p.leaderId() > 0) {
                for (FrameHeader.TopologyNode n : topology.nodes()) {
                    if (n.nodeId() == p.leaderId()) {
                        return n.clientAddr();
                    }
                }
            }
        }
        return topology.nodes().isEmpty() ? seeds.get(0) : topology.nodes().get(0).clientAddr();
    }

    private synchronized ZroClient getConn(String addr) {
        ZroClient existing = conns.get(addr);
        if (existing != null && !existing.isClosed()) return existing;
        ZroClient fresh = ZroClient.connect(addr, opts);
        conns.put(addr, fresh);
        return fresh;
    }

    private synchronized void dropConn(String addr) {
        ZroClient c = conns.remove(addr);
        if (c != null) c.close();
    }

    private <T> T withLeaderRetry(String subject, Function<ZroClient, T> fn) {
        String target = leaderAddrFor(subject);
        RuntimeException last = new ZroException("Quorum operation failed");
        for (int attempt = 0; attempt < 5; attempt++) {
            try {
                ZroClient cli = getConn(target);
                return fn.apply(cli);
            } catch (BrokerException e) {
                int code = e.statusCode();
                if (code == 400 || code == 401 || code == 403 || code == 404 || code == 413 || code == 422 || code == 429) {
                    throw e;
                }
                last = e;
            } catch (NotLeaderException e) {
                if (e.leaderAddr() != null && !e.leaderAddr().isEmpty()) {
                    target = e.leaderAddr();
                    continue;
                }
                last = e;
            } catch (RuntimeException e) {
                dropConn(target);
                last = e;
            }
            try {
                refreshTopology();
                target = leaderAddrFor(subject);
            } catch (RuntimeException ignored) {
            }
            try {
                Thread.sleep(30L * (attempt + 1));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new ZroException("Interrupted during leader retry", ie);
            }
        }
        throw last;
    }
}
