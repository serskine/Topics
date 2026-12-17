package topics.messages;

import java.util.function.Consumer;

/** Request to cancel an existing subscription while preserving its request ID. */
public class UnsubscriptionRequest<T> extends TopicRequest<T> {
    private final SubscriptionRequest<T> origonalRequest;

    /** Creates an unsubscription request from the original subscription. */
    public UnsubscriptionRequest(SubscriptionRequest<T> origonalRequest) {
        super(origonalRequest.getTopicClass(), origonalRequest.getId());
        this.origonalRequest = origonalRequest;
    }

    /** Creates an unsubscription request from a subscription response. */
    public UnsubscriptionRequest(SubscriptionResponse<T> subscriptionResponse) {
        this(subscriptionResponse.getSubscriptionRequest());
    }

    /** Returns the consumer associated with the original subscription. */
    public Consumer<T> getConsumer() {
        return origonalRequest.getConsumer();
    }
}
