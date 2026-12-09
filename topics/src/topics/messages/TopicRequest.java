package topics.messages;

public class TopicRequest<Request> extends TopicMessage<Request> {
    public TopicRequest(Class<Request> topicClass) {
        super(topicClass);
    }
}
