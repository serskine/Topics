package topics.messages;

/** Base type for a response linked to the request it answers. */
public class TopicResponse<T> extends TopicMessage<T> {

    private final TopicRequest<T> request;

    /** Creates a response associated with the supplied request. */
    public TopicResponse(TopicRequest<T> request) {
        super(request.getTopicClass(), request.getId());
        this.request = request;
    }

    /** Returns the request this response answers. */
    public TopicRequest<T> getRequest() {
        return request;
    }
}
