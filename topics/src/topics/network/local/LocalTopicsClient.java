package topics.network.local;

import topics.TopicsClientProtocol;
import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;

import java.util.Objects;

/**
 * In-process client. Starting or stopping the client does not start or stop the server it talks to.
 */
public abstract class LocalTopicsClient implements TopicsClientProtocol {

    private final TopicsServerProtocol server;
    private volatile boolean running;

    protected LocalTopicsClient(final TopicsServerProtocol server) {
        this.server = Objects.requireNonNull(server, "server");
    }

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
    public <T> void sendSubscriptionRequest(SubscriptionRequest<T> request) {
        onSubscriptionResponse(running ? server.subscribe(request) : TopicsProtocol.notRunning(request));
    }

    @Override
    public <T> void sendUnsubscriptionRequest(UnsubscriptionRequest<T> request) {
        onUnsubscriptionResponse(running ? server.unsubscribe(request) : TopicsProtocol.notRunning(request));
    }

    @Override
    public <T> void sendPublishRequest(PublishRequest<T> request) {
        onPublishResponse(running ? server.publish(request) : TopicsProtocol.notRunning(request));
    }
}
