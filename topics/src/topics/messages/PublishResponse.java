package topics.messages;

/** Response to a publication request. */
public class PublishResponse<Payload> extends TopicResponse<Payload> {
    /** Creates a response linked to the given publication request. */
    public PublishResponse(PublishRequest<Payload> request) {
        super((TopicRequest<Payload>) request);
    }
}
