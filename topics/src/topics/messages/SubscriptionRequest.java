package topics.messages;

import util.KeyGen;

import java.util.function.Consumer;

public class SubscriptionRequest<T> extends TopicRequest<T> {
    private Consumer<T> consumer;

    public SubscriptionRequest(Class<T> topicClass, Consumer<T> consumer) {
        this(topicClass, KeyGen.generate(), consumer);
    }

    public SubscriptionRequest(Class<T> topicClass, Long requestId, Consumer<T> consumer) {
        super(topicClass, requestId);
        this.consumer = consumer;
    }

    public Consumer<T> getConsumer() {
        return consumer;
    }
}
