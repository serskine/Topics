package topics;

import topics.messages.*;
import topics.network.discovery.DiscoveryMessage;
import topics.network.hub.HubTopicsServer;
import topics.network.local.LocalTopicsServer;
import util.Logger;

import java.util.function.Consumer;

/**
 * Static entry point. Messages go through a {@link HubTopicsServer}, so they are delivered
 * locally and to remote clients over TCP and UDP. The ports can be set with the system properties
 * {@code topics.tcp.port} and {@code topics.udp.port}. If {@code topics.discovery.port} is set,
 * the ports default to random free ones. Call {@link #initialize(String)} with an application ID
 * before using discovery; announcements are limited to clients using that ID. If a port can't be
 * opened, Topics falls back to local-only delivery.
 */
public class Topics {

    private static final int DEFAULT_TCP_PORT = 5555;
    private static final int DEFAULT_UDP_PORT = 5556;

    private static HubTopicsServer server;

    /**
     * Initializes the facade with an application ID before its server is first accessed.
     * Required when {@code topics.discovery.port} is set.
     *
     * @param applicationId namespace used to isolate discovery from other applications
     * @throws IllegalStateException if the facade's server has already been created
     * @throws IllegalArgumentException if the ID is not a valid discovery application ID
     */
    public static synchronized void initialize(final String applicationId) {
        if (server != null) {
            throw new IllegalStateException("Topics has already been initialized");
        }
        server = createServer(DiscoveryMessage.validateApplicationId(applicationId));
    }

    /** Creates and starts the facade's server; discovery requires an explicit application ID. */
    private static HubTopicsServer createServer(final String applicationId) {
        final LocalTopicsServer local = new LocalTopicsServer();
        final Integer discoveryPort = Integer.getInteger("topics.discovery.port");
        if (discoveryPort != null && applicationId == null) {
            throw new IllegalStateException("Call Topics.initialize(applicationId) before enabling discovery");
        }
        // With discovery on, ports default to 0 (any free port) because clients find the server by announcement.
        final int tcpPort = Integer.getInteger("topics.tcp.port", discoveryPort == null ? DEFAULT_TCP_PORT : 0);
        final int udpPort = Integer.getInteger("topics.udp.port", discoveryPort == null ? DEFAULT_UDP_PORT : 0);
        final HubTopicsServer hub = discoveryPort == null
            ? new HubTopicsServer(local, tcpPort, udpPort)
            : new HubTopicsServer(local, tcpPort, udpPort, discoveryPort, applicationId);
        try {
            hub.start();
            return hub;
        } catch (RuntimeException e) {
            Logger.err("Could not start the TCP/UDP servers; delivering locally only.", e);
            final HubTopicsServer localOnly = new HubTopicsServer(local);
            localOnly.start();
            return localOnly;
        }
    }

    /** Returns the running singleton server, creating it on first access if necessary. */
    public static synchronized HubTopicsServer getServer() {
        if (server == null) {
            server = createServer(null);
        }
        return server;
    }

    /** Subscribes to a topic using a fully constructed request. */
    public static <T> SubscriptionResponse<T> subscribe(final SubscriptionRequest<T> request) {
        return getServer().subscribe(request);
    }

    /** Removes a subscription using a fully constructed request. */
    public static <T> UnsubscriptionResponse<T> unsubscribe(final UnsubscriptionRequest<T> request) {
        return getServer().unsubscribe(request);
    }

    /** Publishes a message using a fully constructed request. */
    public static <T> PublishResponse<T> publish(final PublishRequest<T> request) {
        return getServer().publish(request);
    }

    /** Subscribes a consumer to messages whose payload has the given class. */
    public static <T> SubscriptionResponse<T> subscribe(final Class<T> cls, final Consumer<T> consumer) {
        return subscribe(new SubscriptionRequest<>(cls, consumer));
    }

    /** Publishes a payload to subscribers of its class. */
    public static <T> PublishResponse<T> publish(final T payload) {
        return publish(new PublishRequest<>(payload));
    }
}
