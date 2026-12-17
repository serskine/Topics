package topics.network.local;

import topics.TopicsClientProtocol;
import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;

import java.util.Objects;

/** In-process client. Starting or stopping it does not affect its server. */
public abstract class LocalTopicsClient implements TopicsClientProtocol {

    private final TopicsServerProtocol server;
    private volatile boolean running;

    /** Creates a client that forwards requests to the supplied server. */
    protected LocalTopicsClient(final TopicsServerProtocol server) {
        this.server = Objects.requireNonNull(server, "server");
    }

    /** Marks this client as able to send requests. */
    @Override
    public void start() {
        running = true;
    }

    /** Marks this client as unable to send requests. */
    @Override
    public void stop() {
        running = false;
    }

    /** Returns whether this client is active. */
    @Override
    public boolean isRunning() {
        return running;
    }

    /** Forwards a subscription or returns a stopped-protocol failure. */
    @Override
    public <T> void sendSubscriptionRequest(SubscriptionRequest<T> request) {
        onSubscriptionResponse(running ? server.subscribe(request) : TopicsProtocol.notRunning(request));
    }

    /** Forwards an unsubscription or returns a stopped-protocol failure. */
    @Override
    public <T> void sendUnsubscriptionRequest(UnsubscriptionRequest<T> request) {
        onUnsubscriptionResponse(running ? server.unsubscribe(request) : TopicsProtocol.notRunning(request));
    }

    /** Forwards a publication or returns a stopped-protocol failure. */
    @Override
    public <T> void sendPublishRequest(PublishRequest<T> request) {
        onPublishResponse(running ? server.publish(request) : TopicsProtocol.notRunning(request));
    }
}
