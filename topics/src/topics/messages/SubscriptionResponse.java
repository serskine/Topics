package topics.messages;

public class SubscriptionResponse<T> extends TopicResponse<T> {
    public SubscriptionResponse(SubscriptionRequest<T> request) {
        super(request);
    }

    public SubscriptionRequest<T> getSubscriptionRequest() {
        return (SubscriptionRequest<T>) getRequest();
    }
}
