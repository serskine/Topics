package topics;

import topics.messages.*;

import java.util.function.Consumer;

public interface TopicsServerProtocol {
    <T> SubscriptionResponse<T> subscribe(final SubscriptionRequest<T> request);
    <T> UnsubscriptionResponse<T> unsubscribe(final UnsubscriptionRequest<T> request);
    <T> PublishResponse<T> publish(final PublishRequest<T> request);

    default <T> SubscriptionResponse<T> subscribe(final Class<T> cls, Consumer<T> consumer) {
        return subscribe(new SubscriptionRequest<>(cls, consumer));
    }

    default <T> PublishResponse<T> publish(final T payload) {
        return publish(new PublishRequest<>(payload));
    }
}
