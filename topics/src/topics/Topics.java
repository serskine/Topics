package topics;

import topics.messages.*;
import topics.network.hub.HubTopicsServer;
import topics.network.local.LocalTopicsServer;
import util.Logger;

import java.util.function.Consumer;

/**
 * Static entry point. Messages go through a {@link HubTopicsServer}, so they are delivered
 * locally and to remote clients over TCP and UDP. The ports can be set with the system properties
 * {@code topics.tcp.port} and {@code topics.udp.port}. If {@code topics.discovery.port} is set,
 * the ports default to random free ones and are announced on that discovery port. If a port can't be opened, Topics
 * falls back to local-only delivery.
 */
public class Topics {

    private static final int DEFAULT_TCP_PORT = 5555;
    private static final int DEFAULT_UDP_PORT = 5556;

    private static final HubTopicsServer SERVER = createServer();

    private static HubTopicsServer createServer() {
        final LocalTopicsServer local = new LocalTopicsServer();
        final Integer discoveryPort = Integer.getInteger("topics.discovery.port");
        // With discovery on, ports default to 0 (any free port) because clients find the server by announcement.
        final int tcpPort = Integer.getInteger("topics.tcp.port", discoveryPort == null ? DEFAULT_TCP_PORT : 0);
        final int udpPort = Integer.getInteger("topics.udp.port", discoveryPort == null ? DEFAULT_UDP_PORT : 0);
        final HubTopicsServer hub = discoveryPort == null
            ? new HubTopicsServer(local, tcpPort, udpPort)
            : new HubTopicsServer(local, tcpPort, udpPort, discoveryPort);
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

    public static HubTopicsServer getServer() {
        return SERVER;
    }

    public static <T> SubscriptionResponse<T> subscribe(SubscriptionRequest<T> request) {
        return getServer().subscribe(request);
    }

    public static <T> UnsubscriptionResponse<T> unsubscribe(UnsubscriptionRequest<T> request) {
        return getServer().unsubscribe(request);
    }

    public static <T> PublishResponse<T> publish(PublishRequest<T> request) {
        return getServer().publish(request);
    }

    public static <T> SubscriptionResponse<T> subscribe(final Class<T> cls, Consumer<T> consumer) {
        return subscribe(new SubscriptionRequest<>(cls, consumer));
    }

    public static <T> PublishResponse<T> publish(final T payload) {
        return publish(new PublishRequest<>(payload));
    }
}
