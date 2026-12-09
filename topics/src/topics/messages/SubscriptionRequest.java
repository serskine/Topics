package topics.messages;

import java.util.function.Consumer;

public class SubscriptionRequest<T> extends TopicRequest<T> {
    private Consumer<T> consumer;

    public SubscriptionRequest(Class<T> topicClass, Consumer<T> consumer) {
        super(topicClass);
        this.consumer = consumer;
    }

    public Consumer<T> getConsumer() {
        return consumer;
    }
}
