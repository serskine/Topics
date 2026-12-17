package topics;

import topics.messages.*;
import topics.network.TopicsProtocol;

import java.util.function.Consumer;

/** Server-side operations for subscriptions, publications, and request responses. */
public interface TopicsServerProtocol extends TopicsProtocol {
    /** Adds the request's consumer to the matching topic. */
    <T> SubscriptionResponse<T> subscribe(final SubscriptionRequest<T> request);

    /** Removes the subscription identified by the request. */
    <T> UnsubscriptionResponse<T> unsubscribe(final UnsubscriptionRequest<T> request);

    /** Delivers the request's payload to matching subscribers. */
    <T> PublishResponse<T> publish(final PublishRequest<T> request);

    /** Creates and submits a subscription for a payload class and consumer. */
    default <T> SubscriptionResponse<T> subscribe(final Class<T> cls, Consumer<T> consumer) {
        return subscribe(new SubscriptionRequest<>(cls, consumer));
    }

    /** Creates and submits a publication request for a payload. */
    default <T> PublishResponse<T> publish(final T payload) {
        return publish(new PublishRequest<>(payload));
    }

    /** Processes an inbound subscription request and sends its response. */
    default <T> void onSubscriptionRequest(SubscriptionRequest<T> request) {
        final SubscriptionResponse<T> response = subscribe(request);
        sendSubscriptionResponse(response);
    }

    /** Processes an inbound unsubscription request and sends its response. */
    default <T> void onUnsubscriptionRequest(UnsubscriptionRequest<T> request) {
        final UnsubscriptionResponse<T> response = unsubscribe(request);
        sendUnsubscriptionResponse(response);
    }

    /** Processes an inbound publication request and sends its response. */
    default <T> void onPublishRequest(PublishRequest<T> request) {
        final PublishResponse<T> response = publish(request);
        sendPublishResponse(response);
    }

    /** Sends a subscription response to the requesting client. */
    <T> void sendSubscriptionResponse(SubscriptionResponse<T> response);

    /** Sends an unsubscription response to the requesting client. */
    <T> void sendUnsubscriptionResponse(UnsubscriptionResponse<T> response);

    /** Sends a publication response to the requesting client. */
    <T> void sendPublishResponse(PublishResponse<T> response);
}
