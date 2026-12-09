package topics.messages;

public class UnsubscriptionResponse<T> extends TopicResponse<T> {
    public UnsubscriptionResponse(TopicRequest<T> request) {
        super(request);
    }
}
