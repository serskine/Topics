package topics.messages;

import java.util.Objects;

public class PublishRequest<Payload> extends TopicRequest<Class<? extends Payload>> {

    private final Payload payload;

    public PublishRequest(final Payload payload) {
        super((Class<Class<? extends Payload>>) payload.getClass());
        this.payload = payload;
    }

    public Payload getPayload() {
        return payload;
    }
}
