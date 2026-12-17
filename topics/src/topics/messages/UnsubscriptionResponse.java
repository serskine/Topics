package topics.messages;

/** Response to an unsubscription request. */
public class UnsubscriptionResponse<T> extends TopicResponse<T> {
    /** Creates a response linked to the request that was processed. */
    public UnsubscriptionResponse(TopicRequest<T> request) {
        super(request);
    }
}
