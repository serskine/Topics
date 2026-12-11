package topics.network.udp;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import topics.network.local.LocalTopicsServer;
import topics.messages.*;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class UdpTopicsServerTest {

    private static final long TIMEOUT_SECONDS = 5;

    private LocalTopicsServer local;
    private UdpTopicsServer server;
    private TestTopicsClient client;

    private static class TestTopicsClient extends UdpTopicsClient {
        final BlockingQueue<SubscriptionResponse<?>> subscriptionResponses = new LinkedBlockingQueue<>();
        final BlockingQueue<UnsubscriptionResponse<?>> unsubscriptionResponses = new LinkedBlockingQueue<>();
        final BlockingQueue<PublishResponse<?>> publishResponses = new LinkedBlockingQueue<>();

        TestTopicsClient(InetSocketAddress address) throws Exception {
            super(address);
        }

        @Override
        public <T> void onSubscriptionResponse(SubscriptionResponse<T> response) {
            subscriptionResponses.add(response);
        }

        @Override
        public <T> void onUnsubscriptionResponse(UnsubscriptionResponse<T> response) {
            unsubscriptionResponses.add(response);
        }

        @Override
        public <T> void onPublishResponse(PublishResponse<T> response) {
            publishResponses.add(response);
        }
    }

    @BeforeEach
    public void onSetup() throws Exception {
        local = new LocalTopicsServer();
        local.start();
        server = new UdpTopicsServer(local, 0);
        server.start();
        client = new TestTopicsClient(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getPort()));
        client.start();
    }

    @AfterEach
    public void onTearDown() {
        client.close();
        server.close();
    }

    private static <T> T take(BlockingQueue<T> queue) throws InterruptedException {
        final T value = queue.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNotNull(value, "Timed out waiting for UDP message");
        return value;
    }

    private SubscriptionRequest<String> subscribe(BlockingQueue<String> received) throws InterruptedException {
        final SubscriptionRequest<String> request = new SubscriptionRequest<>(String.class, received::add);
        client.sendSubscriptionRequest(request);
        assertTrue(take(client.subscriptionResponses).isSuccess());
        return request;
    }

    @Test
    public void testClientPublishReachesRemoteSubscriber() throws Exception {
        final BlockingQueue<String> received = new LinkedBlockingQueue<>();
        subscribe(received);

        final PublishRequest<String> publish = new PublishRequest<>("hello");
        client.sendPublishRequest(publish);

        final PublishResponse<?> response = take(client.publishResponses);
        assertTrue(response.isSuccess());
        assertEquals(publish.getId(), response.getId());
        assertEquals("hello", take(received));
    }

    @Test
    public void testServerSideSubscriberReceivesClientPublish() throws Exception {
        final BlockingQueue<String> received = new LinkedBlockingQueue<>();
        assertTrue(local.subscribe(String.class, received::add).isSuccess());

        client.sendPublishRequest(new PublishRequest<>("fromClient"));

        assertTrue(take(client.publishResponses).isSuccess());
        assertEquals("fromClient", take(received));
    }

    @Test
    public void testServerSidePublishReachesClient() throws Exception {
        final BlockingQueue<String> received = new LinkedBlockingQueue<>();
        subscribe(received);

        local.publish("fromServer");

        assertEquals("fromServer", take(received));
    }

    @Test
    public void testOnlyMatchingTopicsAreForwarded() throws Exception {
        final BlockingQueue<String> received = new LinkedBlockingQueue<>();
        subscribe(received);

        client.sendPublishRequest(new PublishRequest<>(42));
        assertTrue(take(client.publishResponses).isSuccess());
        client.sendPublishRequest(new PublishRequest<>("match"));
        assertTrue(take(client.publishResponses).isSuccess());

        assertEquals("match", take(received));
        assertTrue(received.isEmpty());
    }

    @Test
    public void testUnsubscribeStopsNotifications() throws Exception {
        final BlockingQueue<String> received = new LinkedBlockingQueue<>();
        final SubscriptionRequest<String> request = subscribe(received);

        client.sendPublishRequest(new PublishRequest<>("first"));
        assertTrue(take(client.publishResponses).isSuccess());
        assertEquals("first", take(received));

        client.sendUnsubscriptionRequest(new UnsubscriptionRequest<>(request));
        assertTrue(take(client.unsubscriptionResponses).isSuccess());

        client.sendPublishRequest(new PublishRequest<>("second"));
        assertTrue(take(client.publishResponses).isSuccess());
        assertNull(received.poll(500, TimeUnit.MILLISECONDS));
    }

    @Test
    public void testUnsubscribeUnknownSubscriptionFails() throws Exception {
        final SubscriptionRequest<String> neverSent = new SubscriptionRequest<>(String.class, s -> { });

        client.sendUnsubscriptionRequest(new UnsubscriptionRequest<>(neverSent));

        assertFalse(take(client.unsubscriptionResponses).isSuccess());
    }

    @Test
    public void testMultipleClientsEachReceiveNotification() throws Exception {
        final TestTopicsClient other = new TestTopicsClient(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getPort()));
        other.start();
        try {
            final BlockingQueue<String> receivedA = new LinkedBlockingQueue<>();
            final BlockingQueue<String> receivedB = new LinkedBlockingQueue<>();
            subscribe(receivedA);
            other.sendSubscriptionRequest(new SubscriptionRequest<>(String.class, receivedB::add));
            assertTrue(take(other.subscriptionResponses).isSuccess());

            client.sendPublishRequest(new PublishRequest<>("broadcast"));

            assertEquals("broadcast", take(receivedA));
            assertEquals("broadcast", take(receivedB));
        } finally {
            other.close();
        }
    }

    @Test
    public void testNotRunningClientFailsEveryRequest() throws Exception {
        final TestTopicsClient idle = new TestTopicsClient(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), server.getPort()));
        assertFalse(idle.isRunning());

        final SubscriptionRequest<String> request = new SubscriptionRequest<>(String.class, s -> { });
        idle.sendSubscriptionRequest(request);
        idle.sendUnsubscriptionRequest(new UnsubscriptionRequest<>(request));
        idle.sendPublishRequest(new PublishRequest<>("x"));

        assertFalse(take(idle.subscriptionResponses).isSuccess());
        assertFalse(take(idle.unsubscriptionResponses).isSuccess());
        assertFalse(take(idle.publishResponses).isSuccess());
    }

    @Test
    public void testNotRunningServerFailsEveryRequest() {
        final UdpTopicsServer idle = new UdpTopicsServer(local, 0);
        assertFalse(idle.isRunning());

        final SubscriptionRequest<String> request = new SubscriptionRequest<>(String.class, s -> { });
        assertFalse(idle.subscribe(request).isSuccess());
        assertFalse(idle.unsubscribe(new UnsubscriptionRequest<>(request)).isSuccess());
        assertFalse(idle.publish("x").isSuccess());
    }

    @Test
    public void testStoppedClientFailsRequests() throws Exception {
        client.stop();
        assertFalse(client.isRunning());

        client.sendPublishRequest(new PublishRequest<>("x"));

        assertFalse(take(client.publishResponses).isSuccess());
    }
}
