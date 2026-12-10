package topics.messages;

public class TopicResponse<T> extends TopicMessage<T> {

    private final TopicRequest<T> request;

    public TopicResponse(TopicRequest<T> request) {
        super(request.getTopicClass(), request.getId());
        this.request = request;
    }

    public TopicRequest<T> getRequest() {
        return request;
    }
}
