package topics.network;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import topics.Topics;
import util.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TopicsTest {

    @BeforeEach
    public void onSetup() {

    }

    @AfterEach
    public void onTearDown() {

    }

    private class TestClass {
        public final List<String> log = new ArrayList<>();
        public final String name;

        public TestClass(final String name, Class<?>... topics) {
            this.name = name;

            for(int i=0; i<topics.length; i++) {
                final Class<?> topic = topics[i];
                final int idx = i;
                Topics.subscribe(topic, r -> {
                        log(String.format(
                                "[%d](%s)<%s> => {%s}",
                                idx,
                                topic.getSimpleName(),
                                r.getClass().getSimpleName(),
                                Objects.toString(r)
                        ));
                    }
                );
            }
        }

        private void log(final String message) {
            log.addLast(String.format("[%s]: %s", name, message));
        }

        String describe() {
            final StringBuilder sb = new StringBuilder();
            sb.append(String.format("\n***\n*** %s (x%d)\n***\n", name, log.size()));
            for(int i=0; i<log.size(); i++) {
                sb.append(" - [").append(i).append("]: ").append(log.get(i)).append("\n");
            }
            return sb.toString();
        }
    }

    @Test
    public void testMultipleTopicsOnDifferentPorts() {
        Topics.initialize("topics-test");
        TestClass client1 = new TestClass("Client 1", Integer.class, String.class, Float.class);
        TestClass client2 = new TestClass("Client 2", Integer.class, String.class, Boolean.class);
        TestClass client3 = new TestClass("Client 3", Number.class);
        TestClass client4 = new TestClass("Client 4", Object.class);

        Topics.publish(1);
        Topics.publish(2);
        Topics.publish("Hello World");
        Topics.publish(3.14F);
        Topics.publish(true);
        Topics.publish(false);

        Logger.info(client1.describe());
        assertEquals(4, client1.log.size());
        assertTopicCount(0, Byte.class, client1.log);
        assertTopicCount(0, Short.class, client1.log);
        assertTopicCount(2, Integer.class, client1.log);
        assertTopicCount(0, Long.class, client1.log);
        assertTopicCount(1, Float.class, client1.log);
        assertTopicCount(0, Double.class, client1.log);
        assertTopicCount(1, String.class, client1.log);
        assertTopicCount(0, Boolean.class, client1.log);
        assertTopicCount(0, Character.class, client1.log);

        Logger.info(client2.describe());
        assertEquals(5, client2.log.size());
        assertTopicCount(0, Byte.class, client2.log);
        assertTopicCount(0, Short.class, client2.log);
        assertTopicCount(2, Integer.class, client2.log);
        assertTopicCount(0, Long.class, client2.log);
        assertTopicCount(0, Float.class, client2.log);
        assertTopicCount(0, Double.class, client2.log);
        assertTopicCount(1, String.class, client2.log);
        assertTopicCount(2, Boolean.class, client2.log);
        assertTopicCount(0, Character.class, client2.log);

        Logger.info(client3.describe());
        assertEquals(3, client3.log.size());
        assertTopicCount(0, Byte.class, client3.log);
        assertTopicCount(0, Short.class, client3.log);
        assertTopicCount(0, Integer.class, client3.log);
        assertTopicCount(0, Long.class, client3.log);
        assertTopicCount(0, Float.class, client3.log);
        assertTopicCount(0, Double.class, client3.log);
        assertTopicCount(0, String.class, client3.log);
        assertTopicCount(0, Boolean.class, client3.log);
        assertTopicCount(0, Character.class, client3.log);
        assertTopicCount(3, Number.class, client3.log);

        Logger.info(client4.describe());
        assertEquals(6, client4.log.size());
        assertTopicCount(6, Object.class, client4.log);
    }

    @Test
    public void testTopicMessageFormatsErrorList() {
        final topics.messages.TopicMessage<String> message = new topics.messages.TopicMessage<>(String.class, 1L);
        message.addException(new IllegalArgumentException("bad payload"));
        assertTrue(message.getAllErrorsAsString().startsWith("ERROR[0]: bad payload"));
    }

    private static <T> void assertTopicCount(final int count, final Class<T> cls, final List<String> observed) {
        assertEquals(count, observed.stream()
                .filter(str -> str.contains("(" + cls.getSimpleName() + ")"))
                .toList()
                .size());
    }

    private static <T> void assertClassCount(final int count, final Class<T> cls, final List<String> observed) {
        assertEquals(count, observed.stream()
                .filter(str -> str.contains("<" + cls.getSimpleName() + ">"))
                .toList()
                .size());
    }

    private static void assertValueCount(final int count, final String value, final List<String> observed) {
        assertEquals(count, observed.stream()
                .filter(str -> str.contains("{" + value + "}"))
                .toList()
                .size());
    }
}
