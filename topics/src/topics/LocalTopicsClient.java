package topics;

import topics.messages.*;

import java.util.HashMap;
import java.util.Map;

public abstract class LocalTopicsClient implements TopicsClientProtocol {

    private static TopicsServerProtocol LOCAL_SERVER = new LocalTopicsServer();

    @Override
    public <T> void sendSubscriptionRequest(SubscriptionRequest<T> request) {
        final SubscriptionResponse<?> subscriptionResponse = LOCAL_SERVER.subscribe(request);
        onSubscriptionResponse(subscriptionResponse);
    }

    @Override
    public <T> void sendUnsubscriptionRequest(UnsubscriptionRequest<T> request) {
        final UnsubscriptionResponse<?> unsubscriptionResponse = LOCAL_SERVER.unsubscribe(request);
        onUnsubscriptionResponse(unsubscriptionResponse);
    }

    @Override
    public <T> void sendPublishRequest(PublishRequest<T> request) {
        final PublishResponse<?> publishResponse = LOCAL_SERVER.publish(request);
        onPublishResponse(publishResponse);
    }

}
