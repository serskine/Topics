package topics;

import topics.messages.*;
import topics.network.TopicsProtocol;

/** Client-side transport operations for sending topic requests and receiving their responses. */
public interface TopicsClientProtocol extends TopicsProtocol {
    /** Sends a subscription request to the server. */
    <T> void sendSubscriptionRequest(SubscriptionRequest<T> request);

    /** Sends a request to cancel a subscription. */
    <T> void sendUnsubscriptionRequest(UnsubscriptionRequest<T> request);

    /** Sends a message publication request. */
    <T> void sendPublishRequest(PublishRequest<T> request);

    /** Handles the response to a subscription request. */
    <T> void onSubscriptionResponse(SubscriptionResponse<T> response);

    /** Handles the response to an unsubscription request. */
    <T> void onUnsubscriptionResponse(UnsubscriptionResponse<T> response);

    /** Handles the response to a publish request. */
    <T> void onPublishResponse(PublishResponse<T> response);
}
