# zro-message-java

Official **zero-dependency**, production-grade Java 17+ SDK for [**zromessage**](https://github.com/zro-message/zro-message) (`ZROv1` binary wire protocol).

- **Zero Runtime Dependencies**: Pure JDK 17+ standard library — uses JDK's built-in hardware-accelerated `java.util.zip.CRC32C`, `java.net.Socket` (`TCP_NODELAY`), and `javax.net.ssl.SSLContext` (TLS 1.3).
- **Full `ZROv1` Protocol Parity**: 48-byte framing, client-side monotonic RFC 9562 `UuidV7`, `PUB_BATCH`, `ExtHeader::OriginClusterId` (multi-region anti-loop), `Cancel`, `Update`, scheduled `Duration` / `deliverAtMs`.
- **Smart 1-Hop `ZroClusterClient`**: Partition-aware Jump Consistent Hash routing with automatic `NotLeaderException` redirect & topology refresh for 3-node Multi-Raft Quorum clusters.
- **AutoCloseable & Fluent Builders**: Clean try-with-resources API for Spring Boot, Quarkus, Micronaut, or plain Java services.

---

## Installation

### Maven (via JitPack or Maven Central)

```xml
<repositories>
    <repository>
        <id>jitpack.io</id>
        <url>https://jitpack.io</url>
    </repository>
</repositories>

<dependency>
    <groupId>com.github.zro-message</groupId>
    <artifactId>zro-message-java</artifactId>
    <version>v0.1.0</version>
</dependency>
```

### Gradle (Kotlin DSL)

```kotlin
repositories {
    maven("https://jitpack.io")
}

dependencies {
    implementation("com.github.zro-message:zro-message-java:v0.1.0")
}
```

---

## Quick Start

```java
import io.zromessage.client.*;
import java.time.Duration;

public class Main {
    public static void main(String[] args) {
        try (ZroClient client = ZroClient.connect("127.0.0.1:7222")) {
            System.out.printf("Connected! RTT=%.2f ms%n", client.ping());

            client.subscribe("orders.*", 1024);

            // Durable 1-to-1 publish with hardware CRC32C
            var opts = PublishOptions.oneToOne().withCrc(true);
            var ack = client.publishDurable("orders.created", "{\"orderId\":1001}", opts);
            System.out.println("Published uuid=" + ack.uuid() + " wal_seq=" + ack.seq());

            // Receive and ACK
            ZroMessage msg = client.nextMessage(Duration.ofSeconds(3));
            if (msg != null) {
                System.out.println("Received: " + msg.id() + " -> " + msg.text());
                msg.ack();
            }

            // Schedule a delayed message (+10s), update payload, then cancel by UUIDv7
            var sched = client.publishDurable(
                    "orders.reminder",
                    "v1",
                    PublishOptions.oneToOne().withDelay(Duration.ofSeconds(10))
            );
            client.update("orders.reminder", sched.uuid(),
                    UpdateOptions.create().withPayload("v2-updated").onlyIfUndelivered(true));
            client.cancel("orders.reminder", sched.uuid());
        }
    }
}
```

### Smart 1-Hop Multi-Raft `ZroClusterClient`

```java
try (ZroClusterClient cluster = ZroClusterClient.connect(
        List.of("127.0.0.1:7221", "127.0.0.1:7222", "127.0.0.1:7223"),
        new ZroClient.ClientOptions().withAuthToken("your-secret-token")
)) {
    var ack = cluster.publishQuorum("orders.btcusd", "buy 1.5".getBytes(), PublishOptions.oneToOne());
    System.out.println("Committed uuid=" + ack.uuid() + " raft_idx=" + ack.seq());
}
```

---

## Building & Testing

```bash
mvn test
# Run live E2E tests against a running zrod instance:
ZRO_TEST_ADDR=127.0.0.1:7222 mvn test
```

## License

[Apache-2.0](LICENSE)
