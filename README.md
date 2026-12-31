# tremula-java

Official Java 17+ client library for [Tremula](https://tremula.dev) with **zero runtime dependencies**.

## Features

- **Zero runtime dependencies** — built strictly on the Java 17 standard library (`java.net.Socket`, `javax.net.ssl.*`, `java.nio.channels.SocketChannel`, `java.time.Instant`, `java.util.concurrent.*`).
- **Idiomatic Java 17+ Object Mapping (`TremulaMapper`, `@TremulaField`)** — zero-dependency reflection mapping for Java `record`s, POJOs/JavaBeans, enums, `Optional<T>`, `Instant`, `byte[]`, `List<T>`, `Set<T>` (CBOR Tag 258), and `Map<String, T>` across both standalone and cluster clients.
- **Restricted RFC 8949 CBOR codec** — supports `null`, `Boolean`, 64-bit integers (`Long`), IEEE 754 floats (`Double`, decoding half/single/double), `byte[]`, UTF-8 `String`, `List`, `Map<String, ?>`, `Set` (Tag 258), and `Instant` (Tag 0 RFC 3339 UTC + Tag 1 epoch decode).
- **Multiplexed binary client (`TremulaClient`)** — thread-safe single-connection multiplexing over TCP (`TCP_NODELAY`), TLS (custom `SSLContext` + SNI), and Unix domain sockets (`StandardProtocolFamily.UNIX`).
- **Live push subscriptions (`TremulaSubscription`)** — `BlockingQueue`-backed `AutoCloseable` streams for `watch`, `streamFollow`, and `liveQuery`.
- **Topology-aware cluster client (`TremulaClusterClient`)** — automatic `cluster.topology` discovery and hedged refresh, FNV-1a 64-bit slot routing, 1,500 ms read-your-writes stickiness, per-slot `write_id` idempotent retries across `TRYAGAIN` and node failures, and parallel multi-slot `pipeline`.

## Installation

Add `tremula-client` to your `pom.xml`:

```xml
<dependency>
    <groupId>dev.tremula</groupId>
    <artifactId>tremula-client</artifactId>
    <version>0.1.0</version>
</dependency>
```

## Quick Start (Standalone)

```java
import dev.tremula.Request;
import dev.tremula.SetOptions;
import dev.tremula.TremulaClient;
import dev.tremula.TremulaSubscription;

import java.time.Duration;
import java.util.List;
import java.util.Map;

try (TremulaClient client = TremulaClient.builder()
        .host("127.0.0.1")
        .port(7420)
        // .token("my-secret-token")
        // .tls(true)
        .build()) {

    client.set("sessions.s1.user", Map.of("name", "Ada", "role", "admin"),
            SetOptions.builder().ttlMs(60_000).build());

    Object name = client.get("sessions.s1.user.name"); // "Ada"

    // Pipelined requests (coalesced write, ordered responses)
    List<Object> results = client.pipeline(List.of(
            Request.of("incr", "stats.visits"),
            Request.of("get", "sessions.s1.user.role")
    ));

    // Prepared path handle ("PH")
    byte[] handle = client.preparePath("sessions.s1.user.name");
    Object fastRead = client.get(handle, null);

    // Live watch subscription
    try (TremulaSubscription sub = client.watch("sessions.s1")) {
        client.set("sessions.s1.active", true);
        Object event = sub.receive(Duration.ofSeconds(2));
    }
}
```

## Object Mapping

Store and hydrate Java 17 `record`s or POJOs directly on both `TremulaClient` and `TremulaClusterClient` with zero external dependencies, while still mutating individual nested fields atomically on the server:

```java
import dev.tremula.SetOptions;
import dev.tremula.TremulaField;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

record CartItem(String sku, int qty, double price) {}

record Session(
        @TremulaField("user_id") String userId,
        int views,
        List<CartItem> items,
        Set<String> tags,
        Optional<String> coupon,
        Instant createdAt,
        @TremulaField(ignore = true) String localOnly
) {}

// Store a record (Set<String> is encoded with CBOR Tag 258, Instant with Tag 0)
client.setObject("sessions.s1", new Session(
        "ada", 0, List.of(new CartItem("KB-1", 1, 149.99)),
        Set.of("vip"), Optional.empty(), Instant.now(), "not-stored"),
        SetOptions.builder().ttlMs(60_000).build());

// Atomically mutate a nested field in place on the server
client.incr("sessions.s1.views");

// Partially merge fields without overwriting the rest of the document
client.mergeObject("sessions.s1", java.util.Map.of("coupon", "WELCOME10"));

// Hydrate back into a strongly-typed record (returns null if path is missing)
Session session = client.get("sessions.s1", Session.class);
```

`@TremulaField("wire_name")` renames record components or POJO fields/getters/setters on the wire, and `@TremulaField(ignore = true)` excludes them from both serialization and deserialization. For generic top-level containers, use `TremulaMapper.fromValue(raw, genericType)` directly.

## Cluster Usage

```java
import dev.tremula.SetOptions;
import dev.tremula.TremulaClusterClient;

import java.time.Duration;

try (TremulaClusterClient cluster = TremulaClusterClient.builder()
        .addSeed("127.0.0.1", 7420)
        .addSeed("127.0.0.1", 7421)
        .addSeed("127.0.0.1", 7422)
        // .token("my-secret-token")
        // .tls(true)
        .writeTimeout(Duration.ofSeconds(15))
        .build()) {

    // Automatically routed to the slot primary with per-slot write_id idempotency
    cluster.set("sessions.s1.user", "alice",
            SetOptions.builder().consistency("durable").build());

    // Read-your-writes stickiness routes reads of the same slot to primary for 1,500 ms
    Object user = cluster.get("sessions.s1.user", "eventual");
}
```

## Identities

On behalf of somebody who uses the application, for clusters with gates that decide about access:

```java
IdentifiedClient ada = client.withIdentity(Map.of("user", 17));
ada.get("orders.1"); // throws TremulaClientException with the code DENIED if that isn't for them
```

The identity can be anything that CBOR has, and only the gates know what it means. All requests of the view have it, including pipelines, batches, and subscriptions, and an `identity` option of a single request doesn't change that. A request without one is from the application itself, so `withIdentity(null)` throws. The view uses the connection of its client and can't close it. `TremulaClusterClient` has the same.

## Objects and Plugins

```java
client.callMethod("sales.shoes.reserve", Map.of("quantity", 2)); // code REFUSED if the method returned an error
client.gateCheck("orders");                                      // would the gates accept what is there already?
```

Attaching a gate, or another component, to objects on all nodes, while they are in use:

```java
String order = client.pluginPut(Files.readAllBytes(Path.of("order.wasm")));
client.pluginAttach("orders.*", "order", PluginOptions.builder().component(order).report(true).build()); // only counts what it would refuse
client.pluginAttach("orders.*", "order", PluginOptions.builder().report(false).build()); // throws if it would refuse what is there already
client.pluginRollBack("orders.*", "order");
```

`pluginDetach`, `pluginList`, and `pluginPrune` do the rest. The cluster client doesn't repeat `pluginRollBack` after a lost connection, because doing it twice leads back.

## Development & Testing

```bash
mvn test
```

Live integration tests automatically run against the binary at `TREMULA_BIN` (defaulting to `/Users/stephenbelanger/Code/crystal/tremula/tremula/bin/tremula`) and skip cleanly when no server binary is present.

## License

MIT — see [LICENSE](LICENSE).
