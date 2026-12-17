# Topics

Topics is a Java publish/subscribe library. A server delivers each published payload to local
subscribers and can expose the same topics over TCP, UDP, or HTTP. The implementation uses the JDK
only at runtime; it does not require Spring or third-party production libraries.

## Requirements

- JDK 17 or newer.
- The JDK's built-in `jdk.httpserver` module for the HTTP transport.
- JUnit Jupiter 6 to run the test suite. Tests are not needed to use the library.

There is no Maven or Gradle build. Compile the production sources from PowerShell at the repository
root:

```powershell
$sources = Get-ChildItem .\topics\src -Recurse -Filter *.java | ForEach-Object FullName
javac --add-modules jdk.httpserver -d .\out $sources
```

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
