package topics;

import topics.messages.*;
import util.Logger;

import java.util.*;
import java.util.function.Consumer;

@SuppressWarnings({"ALL", "rawtypes"})
class LocalTopicsServer implements TopicsServerProtocol {

    protected final Map<Class<?>, List<Consumer<Object>>> subscriptions = new HashMap<>();

    public SubscriptionResponse subscribe(final SubscriptionRequest request) {

        final SubscriptionResponse subscriptionResponse = new SubscriptionResponse(request);
        try {
            subscriptions.putIfAbsent(request.getTopicClass(), new ArrayList<>());
            subscriptions.get(request.getTopicClass()).addLast(request.getConsumer());
        } catch (Exception e) {
            Logger.warn(e.getMessage(), e);
            subscriptionResponse.addException(e);
        }
        return subscriptionResponse;
    }

    public UnsubscriptionResponse unsubscribe(final UnsubscriptionRequest request) {
        final UnsubscriptionResponse unsubscriptionResponse = new UnsubscriptionResponse(request);
        try {
            final List<Consumer<Object>> subscribers = subscriptions.getOrDefault(request.getTopicClass(), new ArrayList<>());
            final boolean wasRemoved = subscribers.remove(request.getConsumer());
            if (!wasRemoved) {
                throw new IllegalStateException("Failed to remove the consumer. wasRemoved = false");
            }
        } catch (Exception e) {
            final String message = String.format("Failed to unsubscribe:\n%s" + request.toString(), e.getMessage());
            Logger.warn(message, e);
            unsubscriptionResponse.addException(e);
        }
        return unsubscriptionResponse;
    }

    public PublishResponse publish(final PublishRequest request) {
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

    protected void notify(final Object payload, final List<Consumer<Object>> subscribers) {
        for(Consumer<Object> subscriber : subscribers) {
            subscriber.accept(payload);
        }
    }

}
