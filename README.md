# Topics

Topics is a Java publish/subscribe library. A server delivers each published payload to local
subscribers and can expose the same topics over TCP, UDP, or HTTP. The implementation uses the JDK
only at runtime; it does not require Spring or third-party production libraries.

## Requirements

- JDK 21 or newer.
- The JDK's built-in `jdk.httpserver` module for the HTTP transport.
- Maven 3.9 or newer to build and test the project.

The published library has no third-party runtime dependencies. JUnit Jupiter 6 is used only by the
test suite. Build and run all tests from the repository root:

```shell
mvn clean verify
```

Add Topics to a Maven project:

```xml
<dependency>
    <groupId>io.github.serskine</groupId>
    <artifactId>topics</artifactId>
    <version>0.1.0</version>
</dependency>
```

## Publishing

The artifact is configured for Maven Central under `io.github.serskine:topics`. Before publishing,
verify the `io.github.serskine` namespace in the Sonatype Central Portal and configure a Central
user token and a GPG signing key locally. Do not commit credentials or private keys.

Add the token to Maven's `settings.xml` under server ID `central`:

```xml
<server>
    <id>central</id>
    <username>YOUR_CENTRAL_TOKEN_USERNAME</username>
    <password>YOUR_CENTRAL_TOKEN_PASSWORD</password>
</server>
```

After preparing a non-snapshot release and configuring GPG, run:

```shell
mvn -Prelease clean deploy
```

The Central publishing plugin is configured not to auto-publish. Review and release the uploaded
deployment in the Central Portal.

## Basic use

The static facade starts a local server with TCP and UDP transports when first used:

```java
Topics.subscribe(String.class, message -> System.out.println(message));
Topics.publish("hello");
```

Alternatively, create and manage a server explicitly:

```java
LocalTopicsServer local = new LocalTopicsServer();
try (HubTopicsServer server = new HubTopicsServer(local, 5555, 5556)) {
    server.start();
    server.subscribe(String.class, System.out::println);
    server.publish("hello");
}
```

## Network discovery

Discovery only finds servers that use the same application ID. IDs are public namespace labels,
not credentials; they prevent accidental cross-application connections but do not authenticate or
encrypt traffic. Use 1-64 letters, digits, dots, underscores, or dashes.

To enable discovery through the static facade, set the discovery port and initialize the facade
with its application ID before calling any other `Topics` method:

```java
System.setProperty("topics.discovery.port", "5557");
Topics.initialize("inventory-prod");
```

The facade picks free TCP and UDP ports by default when discovery is enabled. The optional
`topics.tcp.port` and `topics.udp.port` properties can select specific ports.

For explicit server/client management, pass the same ID to the server and discovery client:

```java
int discoveryPort = 5557;
try (HubTopicsServer server = new HubTopicsServer(
         new LocalTopicsServer(), 0, 0, discoveryPort, "inventory-prod")) {
    server.start();

    DiscoveryClient discovery = new DiscoveryClient(
        "inventory-prod",
        new ServerRegistry(null, Duration.ofSeconds(30)),
        discoveryPort,
        Duration.ofMillis(500),
        List.of(),
        false);
    try (HubTopicsClient client = HubTopicsClient.discover(discovery, Duration.ofSeconds(10))) {
        client.start();
        // Send requests through the discovered TCP and UDP clients.
    }
}
```

The discovery protocol includes the ID in probes, announcements, and goodbye messages. Messages
from other IDs are ignored. The wire format is versioned as `TOPICS2`; older `TOPICS1` discovery
messages are not accepted. Application IDs apply to discovery-based server selection only. A
client created directly with a TCP, UDP, or HTTP address does not perform application-ID checks.

## Payloads and transports

Local-only communication accepts ordinary in-process objects. TCP, UDP, and HTTP payloads must
implement `Serializable`. Network deserialization allows the protocol classes and common JDK
classes by default; pass an allow-list to the transport constructors for application payload types.
Treat data from untrusted networks cautiously: serialization is not an authentication mechanism.

`HubTopicsServer` wraps one delegate with multiple transports. `HubTopicsClient` can fan requests
out to multiple clients; subscriptions registered through multiple transports may deliver duplicate
notifications. The TCP and UDP servers share recent-publish detection to avoid duplicate delivery
when the same request reaches both transports.

See the Javadocs in `topics/src` for constructor and method details.
