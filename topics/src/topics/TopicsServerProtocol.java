package topics;

import topics.messages.*;
import topics.network.TopicsProtocol;

import java.util.function.Consumer;

public interface TopicsServerProtocol extends TopicsProtocol {
    <T> SubscriptionResponse<T> subscribe(final SubscriptionRequest<T> request);
    <T> UnsubscriptionResponse<T> unsubscribe(final UnsubscriptionRequest<T> request);
    <T> PublishResponse<T> publish(final PublishRequest<T> request);

    default <T> SubscriptionResponse<T> subscribe(final Class<T> cls, Consumer<T> consumer) {
        return subscribe(new SubscriptionRequest<>(cls, consumer));
    }

    default <T> PublishResponse<T> publish(final T payload) {
        return publish(new PublishRequest<>(payload));
    }

    default <T> void onSubscriptionRequest(SubscriptionRequest<T> request) {
        final SubscriptionResponse<T> response = subscribe(request);
        sendSubscriptionResponse(response);
    }

    default <T> void onUnsubscriptionRequest(UnsubscriptionRequest<T> request) {
        final UnsubscriptionResponse<T> response = unsubscribe(request);
        sendUnsubscriptionResponse(response);
    }

    default <T> void onPublishRequest(PublishRequest<T> request) {
        final PublishResponse<T> response = publish(request);
        sendPublishResponse(response);
    }

    <T> void sendSubscriptionResponse(SubscriptionResponse<T> response);
    <T> void sendUnsubscriptionResponse(UnsubscriptionResponse<T> response);
    <T> void sendPublishResponse(PublishResponse<T> response);
}
