package topics.network.discovery;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import topics.messages.PublishRequest;
import topics.network.hub.HubTopicsClient;
import topics.network.hub.HubTopicsServer;
import topics.network.local.LocalTopicsServer;

import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

public class DiscoveryTest {

    private static int freeUdpPort() throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @Test
    public void testMessageRoundTrip() {
        final byte[] data = DiscoveryMessage.announce("abc-123", 1000, 2000, 3000).encode();
        assertEquals(DiscoveryMessage.announce("abc-123", 1000, 2000, 3000),
            DiscoveryMessage.parse(data, 0, data.length).orElseThrow());
        final byte[] who = DiscoveryMessage.who().encode();
        assertEquals(DiscoveryMessage.Type.WHO, DiscoveryMessage.parse(who, 0, who.length).orElseThrow().type());
    }

    @Test
    public void testInvalidMessagesAreRejected() {
        for (String text : List.of("", "hello", "TOPICS1 ANNOUNCE id 0 2 3", "TOPICS1 ANNOUNCE id x 2 3",
            "TOPICS1 ANNOUNCE bad_id 1 2 3", "TOPICS1 ANNOUNCE id 70000 2 3", "TOPICS1 NOPE")) {
            final byte[] bytes = text.getBytes();
            assertTrue(DiscoveryMessage.parse(bytes, 0, bytes.length).isEmpty(), text);
        }
    }

    @Test
    public void testRegistryExpiresAndRemembers(@TempDir final Path dir) throws Exception {
        final AtomicLong now = new AtomicLong(1000);
        final Path file = dir.resolve("servers.properties");
        final ServerInfo info = new ServerInfo("s1", InetAddress.getLoopbackAddress(), 11, 22, 33);

        final ServerRegistry registry = new ServerRegistry(file, Duration.ofSeconds(10), now::get);
        registry.seen(info);
        assertEquals(List.of(info), registry.live());

        now.addAndGet(10_001);
        assertTrue(registry.live().isEmpty());
        assertEquals(List.of(info), registry.known());

        final ServerRegistry reloaded = new ServerRegistry(file, Duration.ofSeconds(10), now::get);
        assertEquals(List.of(info), reloaded.known());
        assertTrue(reloaded.live().isEmpty());

        registry.remove("s1");
        assertTrue(registry.known().isEmpty());
    }

    @Test
    public void testClientFindsServerWithRandomPortsAndPublishes() throws Exception {
        final int discoveryPort = freeUdpPort();
        final LocalTopicsServer local = new LocalTopicsServer();
        try (HubTopicsServer hub = new HubTopicsServer(local, 0, 0, discoveryPort)) {
            hub.start();
            assertTrue(hub.getTcpPort() > 0);
            assertTrue(hub.getUdpPort() > 0);

            final BlockingQueue<String> received = new LinkedBlockingQueue<>();
            hub.subscribe(String.class, received::add);

            final DiscoveryClient discovery = new DiscoveryClient(
                new ServerRegistry(null, Duration.ofSeconds(30)), discoveryPort, Duration.ofMillis(200),
                List.of(new InetSocketAddress(InetAddress.getLoopbackAddress(), discoveryPort)), false);

            try (HubTopicsClient client = HubTopicsClient.discover(discovery, Duration.ofSeconds(10))) {
                assertFalse(discovery.isRunning());
                client.start();
                client.sendPublishRequest(new PublishRequest<>("found you"));
                assertEquals("found you", received.poll(5, TimeUnit.SECONDS));
                assertNull(received.poll(300, TimeUnit.MILLISECONDS));
            }
        }
    }

    @Test
    public void testDiscoveryTimesOutWithoutServer() throws Exception {
        final DiscoveryClient discovery = new DiscoveryClient(
            new ServerRegistry(null, Duration.ofSeconds(30)), freeUdpPort(), Duration.ofMillis(100), List.of(), false);
        assertThrows(IllegalStateException.class, () -> HubTopicsClient.discover(discovery, Duration.ofMillis(500)));
        assertFalse(discovery.isRunning());
    }
}
