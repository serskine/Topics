package topics.network.local;

import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import util.Logger;
import util.RecentIds;

import java.util.*;

@SuppressWarnings({"ALL", "rawtypes"})
public class LocalTopicsServer implements TopicsServerProtocol {

    protected final Map<Class<?>, List<SubscriptionRequest<?>>> subscriptions = new HashMap<>();

    private static final int RECENT_PUBLISH_IDS = 10_000;

    private final RecentIds recentPublishIds = new RecentIds(RECENT_PUBLISH_IDS);

    private volatile boolean running;

    @Override
    public void start() {
        running = true;
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public UnsubscriptionResponse unsubscribe(final UnsubscriptionRequest request) {
        if (!running) {
            return TopicsProtocol.notRunning(request);
        }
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
        if (!running) {
            return TopicsProtocol.notRunning(request);
        }
        final PublishResponse publishResponse = new PublishResponse(request);
        if (!recentPublishIds.add(request.getId())) {
            // Already delivered (e.g. the same publish arrived over TCP and UDP): ignore it.
            return publishResponse;
        }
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
        if (!running) {
            return TopicsProtocol.notRunning(request);
        }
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
