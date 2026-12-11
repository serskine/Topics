package topics.messages;

import util.KeyGen;

import java.util.Objects;

public class PublishRequest<Payload> extends TopicRequest<Class<? extends Payload>> {

    private final Payload payload;

    public PublishRequest(final Payload payload) {
        this(payload, KeyGen.generate());
    }

    public PublishRequest(final Payload payload, final Long requestId) {
        super((Class<Class<? extends Payload>>) payload.getClass(), requestId);
        this.payload = payload;
    }

    public Payload getPayload() {
        return payload;
    }
}
