package topics;

import topics.messages.*;
import topics.network.TopicsProtocol;

public interface TopicsClientProtocol extends TopicsProtocol {
    <T> void sendSubscriptionRequest(SubscriptionRequest<T> request);
    <T> void sendUnsubscriptionRequest(UnsubscriptionRequest<T> request);
    <T> void sendPublishRequest(PublishRequest<T> request);

    <T> void onSubscriptionResponse(SubscriptionResponse<T> response);
    <T> void onUnsubscriptionResponse(UnsubscriptionResponse<T> response);
    <T> void onPublishResponse(PublishResponse<T> response);
}
