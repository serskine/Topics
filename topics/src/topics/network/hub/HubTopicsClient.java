package topics.network.hub;

import topics.TopicsClientProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import topics.network.discovery.DiscoveryClient;
import topics.network.discovery.ServerInfo;
import topics.network.tcp.TcpTopicsClient;
import topics.network.udp.UdpTopicsClient;
import util.Logger;

import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;

/**
 * Fans every request out to all of its clients (for example a local, a TCP and a UDP client).
 * A subscription made on several clients delivers once per client, so a payload may reach the
 * same consumer more than once. Responses arrive on each underlying client's own
 * {@code on*Response} methods; the hub's versions only log failures.
 */
public class HubTopicsClient implements TopicsClientProtocol {
    private final List<TopicsClientProtocol> allClientProtocols;

    private enum Action {
        SUBSCRIBE("subscribe"),
        UNSUBSCRIBE("unsubscribe"),
        PUBLISH("publish");

        public final String description;

        Action(final String description) {
            this.description = description;
        }

    }

    public HubTopicsClient(final TopicsClientProtocol... allClientProtocols) {
        this.allClientProtocols = List.of(allClientProtocols);
    }

    /**
     * Looks for a server on the discovery channel and returns a (not yet started) client that
     * talks to it over TCP and UDP. Discovery is stopped before returning.
     *
     * @throws IllegalStateException if no server is heard from within {@code timeout}
     */
    public static HubTopicsClient discover(final DiscoveryClient discovery, final Duration timeout) {
        discovery.start();
        try {
            final ServerInfo server = discovery.awaitServer(timeout)
                .orElseThrow(() -> new IllegalStateException("No topics server found within " + timeout));
            return new HubTopicsClient(
                new TcpTopicsClient(server.tcpAddress()),
                new UdpTopicsClient(server.udpAddress())
            );
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while looking for a topics server", e);
        } finally {
            discovery.stop();
        }
    }

    /** Starts every client. If one fails, everything started so far is stopped. */
    @Override
    public synchronized void start() {
        try {
            for (TopicsClientProtocol client : allClientProtocols) {
                client.start();
            }
        } catch (RuntimeException e) {
            stop();
            throw e;
        }
    }

    /** Stops every client, even if one of them fails to stop. */
    @Override
    public synchronized void stop() {
        for (TopicsClientProtocol client : allClientProtocols) {
            try {
                client.stop();
            } catch (RuntimeException e) {
                Logger.warn("Failed to stop " + client.getClass().getSimpleName() + ": " + e.getMessage(), e);
            }
        }
    }

    @Override
    public synchronized boolean isRunning() {
        return allClientProtocols.stream().allMatch(TopicsProtocol::isRunning);
    }

    @Override
    public <T> void sendSubscriptionRequest(final SubscriptionRequest<T> request) {
        if (!isRunning()) {
            onSubscriptionResponse(TopicsProtocol.notRunning(request));
            return;
        }
        forEach(Action.SUBSCRIBE, client -> client.sendSubscriptionRequest(request));
    }

    @Override
    public <T> void sendUnsubscriptionRequest(final UnsubscriptionRequest<T> request) {
        if (!isRunning()) {
            onUnsubscriptionResponse(TopicsProtocol.notRunning(request));
            return;
        }
        forEach(Action.UNSUBSCRIBE, client -> client.sendUnsubscriptionRequest(request));
    }

    @Override
    public <T> void sendPublishRequest(final PublishRequest<T> request) {
        if (!isRunning()) {
            onPublishResponse(TopicsProtocol.notRunning(request));
            return;
        }
        forEach(Action.PUBLISH, client -> client.sendPublishRequest(request));
    }

    @Override
    public <T> void onSubscriptionResponse(final SubscriptionResponse<T> response) {
        logFailure(Action.SUBSCRIBE, response);
    }

    @Override
    public <T> void onUnsubscriptionResponse(final UnsubscriptionResponse<T> response) {
        logFailure(Action.UNSUBSCRIBE, response);
    }

    @Override
    public <T> void onPublishResponse(final PublishResponse<T> response) {
        logFailure(Action.PUBLISH, response);
    }

    // One failing transport must not stop the request from reaching the others.
    private void forEach(final Action action, final Consumer<TopicsClientProtocol> send) {
        for (TopicsClientProtocol client : allClientProtocols) {
            try {
                send.accept(client);
            } catch (RuntimeException e) {
                Logger.warn("Failed to " + action.description + " via " + client.getClass().getSimpleName() + ": " + e.getMessage(), e);
            }
        }
    }

    private void logFailure(final Action action, final TopicMessage<?> response) {
        if (!response.isSuccess()) {
            Logger.warn("Failed to " + action.description + " " + response + ": " + response.getErrorMessages());
        }
    }
}
