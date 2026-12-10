package topics.messages;

public class TopicRequest<Request> extends TopicMessage<Request> {
    public TopicRequest(Class<Request> topicClass, Long requestId) {
        super(topicClass, requestId);
    }
}
