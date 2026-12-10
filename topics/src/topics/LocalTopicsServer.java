package topics;

import topics.messages.*;
import util.Logger;

import java.util.*;
import java.util.function.Consumer;

@SuppressWarnings({"ALL", "rawtypes"})
class LocalTopicsServer implements TopicsServerProtocol {

    protected final Map<Class<?>, List<SubscriptionRequest<?>>> subscriptions = new HashMap<>();

    @Override
    public UnsubscriptionResponse unsubscribe(final UnsubscriptionRequest request) {
        final UnsubscriptionResponse unsubscriptionResponse = new UnsubscriptionResponse(request);
        try {
            final List<SubscriptionRequest<?>> subscribers = subscriptions.getOrDefault(request.getTopicClass(), new ArrayList<>());
            final boolean wasRemoved = subscribers.remove(request);
            if (!wasRemoved) {
                throw new IllegalStateException("Failed to unsubscribe. wasRemoved = false");
            }
        } catch (Exception e) {
            final String message = String.format("Failed to unsubscribe:\n%s" + request.toString(), e.getMessage());
            Logger.warn(message, e);
            unsubscriptionResponse.addException(e);
        }
        return unsubscriptionResponse;
    }

    @Override
    public <T> PublishResponse publish(final PublishRequest<T> request) {
        final PublishResponse publishResponse = new PublishResponse(request);
        try {
            subscriptions.forEach((topicClass, subscribers) -> {
                if (!subscribers.isEmpty() && topicClass.isAssignableFrom(request.getTopicClass())) {
                    notify(request.getPayload(), subscribers);
                }
            });
        } catch (Exception e) {
            Logger.warn(e.getMessage(), e);
            publishResponse.addException(e);
        }
        return publishResponse;
    }

    protected <T> void notify(final T payload, final List<SubscriptionRequest<?>> subscribers) {
        for(SubscriptionRequest request : subscribers) {
            notifyIndividual(payload, request);
        }
    }

    protected <T> void notifyIndividual(final T payload, final SubscriptionRequest<T> request) {
        request.getConsumer().accept(payload);
    }

    @Override
    public <T> SubscriptionResponse<T> subscribe(SubscriptionRequest<T> request) {
        final SubscriptionResponse subscriptionResponse = new SubscriptionResponse(request);
        try {
            subscriptions.putIfAbsent(request.getTopicClass(), new ArrayList<>());
            subscriptions.get(request.getTopicClass()).addLast(request);
        } catch (Exception e) {
            Logger.warn(e.getMessage(), e);
            subscriptionResponse.addException(e);
        }
        return subscriptionResponse;
    }

    @Override
    public <T> void sendSubscriptionResponse(SubscriptionResponse<T> response) {

    }

    @Override
    public <T> void sendUnsubscriptionResponse(UnsubscriptionResponse<T> response) {

    }

    @Override
    public <T> void sendPublishResponse(PublishResponse<T> response) {

    }
}
