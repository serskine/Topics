package topics.messages;

/** Base type for a client request associated with a topic class and request ID. */
public class TopicRequest<Request> extends TopicMessage<Request> {
    /** Creates a request with the given topic class and request identifier. */
    public TopicRequest(Class<Request> topicClass, Long requestId) {
        super(topicClass, requestId);
    }
}
