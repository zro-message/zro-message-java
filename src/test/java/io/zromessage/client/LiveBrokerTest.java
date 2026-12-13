package io.zromessage.client;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class LiveBrokerTest {
    @Test
    void liveEndToEndAgainstZrod() {
        String addr = System.getenv("ZRO_TEST_ADDR");
        Assumptions.assumeTrue(addr != null && !addr.isBlank(), "Set ZRO_TEST_ADDR to run live broker E2E test");

        try (ZroClient pub = ZroClient.connect(addr);
             ZroClient sub = ZroClient.connect(addr)) {

            assertTrue(pub.ping() >= 0.0);
            int subId = sub.subscribe("orders.*", 128);

            // 1. Durable publish with OriginClusterId -> receive -> ACK
            var ack = pub.publishDurable(
                    "orders.created",
                    "{\"id\":777}",
                    PublishOptions.oneToOne().withOriginClusterId(5).withCrc(true)
            );
            ZroMessage msg = sub.nextMessage(Duration.ofSeconds(2));
            assertNotNull(msg);
            assertEquals(ack.uuid(), msg.uuid());
            assertEquals("{\"id\":777}", msg.text());
            assertEquals(5, msg.originClusterId());
            msg.ack();

            // 2. Batch publish
            var batchIds = pub.publishBatch(
                    "orders.batch",
                    List.of(ZroClient.BatchEntry.of("jb1"), ZroClient.BatchEntry.of("jb2")),
                    DeliveryTier.EPHEMERAL,
                    0,
                    false
            );
            assertEquals(2, batchIds.size());
            assertEquals("jb1", sub.nextMessage(Duration.ofSeconds(2)).text());
            assertEquals("jb2", sub.nextMessage(Duration.ofSeconds(2)).text());

            // 3. Scheduled delay -> Update -> Cancel by UUIDv7
            var sched = pub.publishDurable(
                    "orders.delayed",
                    "v1",
                    PublishOptions.oneToOne().withDelay(Duration.ofSeconds(10))
            );
            var upd = pub.update("orders.delayed", sched.uuid(),
                    UpdateOptions.create().withPayload("v2").onlyIfUndelivered(true));
            assertEquals(0, upd.status());

            var can = pub.cancel("orders.delayed", sched.uuid());
            assertEquals(0, can.status());

            // 4. Topology query
            var topo = pub.clusterTopology();
            assertFalse(topo.nodes().isEmpty());

            sub.unsubscribe(subId);
        }
    }
}
