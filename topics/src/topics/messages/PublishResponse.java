package topics.messages;

public class PublishResponse<Payload> extends TopicResponse<Payload> {
    public PublishResponse(PublishRequest<Payload> request) {
        super((TopicRequest<Payload>) request);
    }
}
