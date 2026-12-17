package topics.messages;

/** Response to a subscription request. */
public class SubscriptionResponse<T> extends TopicResponse<T> {
    /** Creates a response linked to the given subscription request. */
    public SubscriptionResponse(SubscriptionRequest<T> request) {
        super(request);
    }

    /** Returns the subscription request this response answers. */
    public SubscriptionRequest<T> getSubscriptionRequest() {
        return (SubscriptionRequest<T>) getRequest();
    }
}
