package topics.network.local;

import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import util.Logger;
import util.RecentIds;

import java.util.*;

/** In-memory topic server that delivers messages to subscribers on the current process. */
@SuppressWarnings({"ALL", "rawtypes"})
public class LocalTopicsServer implements TopicsServerProtocol {

    protected final Map<Class<?>, List<SubscriptionRequest<?>>> subscriptions = new HashMap<>();

    private static final int RECENT_PUBLISH_IDS = 10_000;

    private final RecentIds recentPublishIds = new RecentIds(RECENT_PUBLISH_IDS);

    private volatile boolean running;

    /** Enables request processing. */
    @Override
    public void start() {
        running = true;
    }

    /** Disables request processing without discarding subscriptions. */
    @Override
    public void stop() {
        running = false;
    }

    /** Returns whether requests are currently accepted. */
    @Override
    public boolean isRunning() {
        return running;
    }

    /** Removes the matching subscription and reports whether the operation succeeded. */
    @Override
    public UnsubscriptionResponse unsubscribe(final UnsubscriptionRequest request) {
        if (!running) {
            return TopicsProtocol.notRunning(request);
        }
        final UnsubscriptionResponse unsubscriptionResponse = new UnsubscriptionResponse(request);
        try {
            final boolean wasRemoved;
            synchronized (subscriptions) {
                final List<SubscriptionRequest<?>> subscribers =
                    subscriptions.getOrDefault(request.getTopicClass(), new ArrayList<>());
                wasRemoved = subscribers.remove(request);
            }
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

    /** Delivers a payload once to each compatible subscriber, ignoring recent duplicate IDs. */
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
        final List<SubscriptionRequest<?>> matchingSubscribers = new ArrayList<>();
        synchronized (subscriptions) {
            subscriptions.forEach((topicClass, subscribers) -> {
                if (!subscribers.isEmpty() && topicClass.isAssignableFrom(request.getTopicClass())) {
                    matchingSubscribers.addAll(subscribers);
                }
            });
        }
        for (SubscriptionRequest<?> subscriber : matchingSubscribers) {
            try {
                notify(request.getPayload(), Collections.singletonList(subscriber));
            } catch (Exception e) {
                Logger.warn("Subscriber failed while handling " + request + ": " + e.getMessage(), e);
                publishResponse.addException(e);
            }
        }
        return publishResponse;
    }

    /** Delivers one payload to every subscriber in the supplied list. */
    protected <T> void notify(final T payload, final List<SubscriptionRequest<?>> subscribers) {
        for(SubscriptionRequest request : subscribers) {
            notifyIndividual(payload, request);
        }
    }

    /** Invokes one subscription's consumer with the published payload. */
    protected <T> void notifyIndividual(final T payload, final SubscriptionRequest<T> request) {
        request.getConsumer().accept(payload);
    }

    /** Adds the request's consumer to the matching topic. */
    @Override
    public <T> SubscriptionResponse<T> subscribe(SubscriptionRequest<T> request) {
        if (!running) {
            return TopicsProtocol.notRunning(request);
        }
        final SubscriptionResponse subscriptionResponse = new SubscriptionResponse(request);
        try {
            synchronized (subscriptions) {
                subscriptions.computeIfAbsent(request.getTopicClass(), topicClass -> new ArrayList<>())
                    .addLast(request);
            }
        } catch (Exception e) {
            Logger.warn(e.getMessage(), e);
            subscriptionResponse.addException(e);
        }
        return subscriptionResponse;
    }

    /** No-op because local requests receive responses synchronously. */
    @Override
    public <T> void sendSubscriptionResponse(SubscriptionResponse<T> response) {

    }

    /** No-op because local requests receive responses synchronously. */
    @Override
    public <T> void sendUnsubscriptionResponse(UnsubscriptionResponse<T> response) {

    }

    /** No-op because local requests receive responses synchronously. */
    @Override
    public <T> void sendPublishResponse(PublishResponse<T> response) {

    }
}
