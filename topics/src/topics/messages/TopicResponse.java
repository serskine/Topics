package topics.messages;

public class TopicResponse<T> extends TopicMessage<T> {

    private final TopicRequest<T> request;

    public TopicResponse(TopicRequest<T> request) {
        super(request.getTopicClass());
        this.request = request;
    }

    public TopicRequest<T> getRequest() {
        return request;
    }
}
