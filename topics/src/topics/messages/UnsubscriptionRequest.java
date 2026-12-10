package topics.messages;

import java.util.function.Consumer;

public class UnsubscriptionRequest<T> extends TopicRequest<T> {
    private final SubscriptionRequest<T> origonalRequest;

    public UnsubscriptionRequest(SubscriptionRequest<T> origonalRequest) {
        super(origonalRequest.getTopicClass(), origonalRequest.getId());
        this.origonalRequest = origonalRequest;
    }

    public UnsubscriptionRequest(SubscriptionResponse<T> subscriptionResponse) {
        this(subscriptionResponse.getSubscriptionRequest());
    }

    public Consumer<T> getConsumer() {
        return origonalRequest.getConsumer();
    }
}
