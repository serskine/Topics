package topics.messages;

import util.KeyGen;

import java.util.function.Consumer;

/** Request to receive payloads of a particular class through a consumer. */
public class SubscriptionRequest<T> extends TopicRequest<T> {
    private Consumer<T> consumer;

    /** Creates a subscription with a generated request ID. */
    public SubscriptionRequest(Class<T> topicClass, Consumer<T> consumer) {
        this(topicClass, KeyGen.generate(), consumer);
    }

    /** Creates a subscription with an explicit request ID. */
    public SubscriptionRequest(Class<T> topicClass, Long requestId, Consumer<T> consumer) {
        super(topicClass, requestId);
        this.consumer = consumer;
    }

    /** Returns the consumer invoked for matching payloads. */
    public Consumer<T> getConsumer() {
        return consumer;
    }
}
