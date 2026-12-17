package topics.network.local;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import topics.messages.PublishRequest;
import topics.messages.PublishResponse;
import topics.messages.SubscriptionResponse;
import topics.messages.UnsubscriptionRequest;
import topics.network.local.LocalTopicsServer;
import util.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class LocalTopicsServerTest {

    private Map<String, List<String>> received;

    public static final String ID_1 = "ID_1";
    public static final String ID_2 = "ID_2";

    private LocalTopicsServer server;

    @BeforeEach
    public void onSetup() {
        received = new HashMap<>();
        this.server = new LocalTopicsServer();
        this.server.start();
        initMaps();
    }

    @AfterEach
    public void onTearDown() {
        printMaps();
    }

    private void initMaps() {
        received.clear();
        received.putIfAbsent(ID_1, new ArrayList<>());
        received.putIfAbsent(ID_2, new ArrayList<>());
    }

    private void printMaps() {
        final StringBuilder sb = new StringBuilder();
        sb.append("\n======================\n Size x" + received.size() + " entries\n======================\n");
        received.entrySet().forEach(e -> sb.append(String.format(" - %s = %s\n", e.getKey().toString(), e.getValue().toString())));
        Logger.info(sb.toString());
    }

    @Test
    public void testDifferentTopics() {
        final byte theByte = 0x55;
        final short theShort = 0x4444;
        final int theInt = 0x33333333;
        final long theLong = 0x6666666666666666L;
        final float theFloat = 3.14F;
        final double theDouble = 0.1234567879;
        final boolean theBoolean = true;
        final char theChar = 'A';
        final String theString = "theString";


        final Consumer<Integer> consumer1a = (x) -> buildConsumer(ID_1).accept(x);
        final Consumer<Long> consumer1b = (x) -> buildConsumer(ID_1).accept(x);
        final Consumer<Float> consumer2 = (x) -> buildConsumer(ID_2).accept(x);

        assertTrue(server.subscribe(Integer.class, consumer1a).isSuccess());
        assertTrue(server.subscribe(Long.class, consumer1b).isSuccess());
        assertTrue(server.subscribe(Float.class, consumer2).isSuccess());

        server.publish(theByte);
        server.publish(theShort);
        server.publish(theInt);
        server.publish(theLong);
        server.publish(theFloat);
        server.publish(theDouble);
        server.publish(theBoolean);
        server.publish(theChar);
        server.publish(theString);

        assertTrue(received.get(ID_1).contains(Integer.toString(theInt)));
        assertTrue(received.get(ID_1).contains(Long.toString(theLong)));
        assertTrue(received.get(ID_2).contains(Float.toString(theFloat)));

    }

    @Test
    public void testMultipleConsumers() {
        final Consumer<String> consumer1a = x -> buildConsumer(ID_1).accept(x);
        final Consumer<String> consumer1b = x -> buildConsumer(ID_1).accept(x);
        final Consumer<String> consumer2a =x -> buildConsumer(ID_2).accept(x);

        final SubscriptionResponse<String> subscriptionResponse1a = server.subscribe(String.class, consumer1a);
        final SubscriptionResponse<String> subscriptionResponse1b = server.subscribe(String.class, consumer1b);
        final SubscriptionResponse<String> subscriptionResponse2a = server.subscribe(String.class, consumer2a);

        assertTrue(subscriptionResponse1a.isSuccess());
        assertTrue(subscriptionResponse1b.isSuccess());
        assertTrue(subscriptionResponse2a.isSuccess());

        final int numPayloads = 3;
        publishPayloads(3);

        assertEquals(numPayloads * 2, received.get(ID_1).size());
        assertEquals(numPayloads, received.get(ID_2).size());

        initMaps();

        final UnsubscriptionRequest unsubscriptionRequest = new UnsubscriptionRequest(subscriptionResponse1a);
        server.unsubscribe(unsubscriptionRequest);

        publishPayloads(numPayloads);

        assertEquals(numPayloads, received.get(ID_1).size());
        assertEquals(numPayloads, received.get(ID_2).size());

    }

    @Test
    public void testThrowingSubscriberDoesNotPreventDeliveryOrDuplicateDetection() {
        final AtomicInteger delivered = new AtomicInteger();
        server.subscribe(String.class, value -> {
            throw new IllegalStateException("subscriber failed");
        });
        server.subscribe(String.class, value -> delivered.incrementAndGet());

        final PublishRequest<String> request = new PublishRequest<>("payload", 42L);
        final PublishResponse<String> response = server.publish(request);

        assertFalse(response.isSuccess());
        assertEquals(1, response.getErrorMessages().size());
        assertEquals(1, delivered.get());

        server.publish(request);
        assertEquals(1, delivered.get());
    }

    @Test
    public void testConcurrentSubscriptionChangesAndPublishes() throws Exception {
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        final CountDownLatch start = new CountDownLatch(1);
        try {
            final var subscriptionChanges = executor.submit(() -> {
                start.await();
                for (int i = 0; i < 500; i++) {
                    final SubscriptionResponse<String> subscription =
                        server.subscribe(String.class, ignored -> { });
                    assertTrue(subscription.isSuccess());
                    assertTrue(server.unsubscribe(new UnsubscriptionRequest(subscription)).isSuccess());
                }
                return null;
            });
            final var publications = executor.submit(() -> {
                start.await();
                for (int i = 0; i < 500; i++) {
                    server.publish("payload-" + i);
                }
                return null;
            });
            start.countDown();
            subscriptionChanges.get(10, TimeUnit.SECONDS);
            publications.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private void publishPayloads(final int numPayloads) {
        for(int i=0; i<numPayloads; i++) {
            server.publish(payload(i));
        }
    }

    private Consumer<Object> buildConsumer(final String id) {
        return x -> received.get(id).addLast(x.toString());
    }

    private String payload(final int idx) {
        return "Payload_" + idx;
    }


}
