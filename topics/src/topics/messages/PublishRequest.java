package topics.messages;

import util.KeyGen;

/** Request to publish a payload to subscribers of its class. */
public class PublishRequest<Payload> extends TopicRequest<Class<? extends Payload>> {

    private final Payload payload;

    /** Creates a publication request with a generated request ID. */
    public PublishRequest(final Payload payload) {
        this(payload, KeyGen.generate());
    }

    /** Creates a publication request with an explicit request ID. */
    public PublishRequest(final Payload payload, final Long requestId) {
        super((Class<Class<? extends Payload>>) payload.getClass(), requestId);
        this.payload = payload;
    }

    /** Returns the payload to publish. */
    public Payload getPayload() {
        return payload;
    }
}
