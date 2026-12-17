package topics.network.hub;

import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import topics.network.local.LocalTopicsServer;
import topics.network.discovery.DiscoveryBroadcaster;
import topics.network.tcp.TcpTopicsServer;
import topics.network.udp.UdpTopicsServer;
import util.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * One topics server reachable locally, over TCP and over UDP. All transports wrap the same
 * delegate, so a payload published through any of them reaches the delegate's subscribers and
 * every remote subscriber, whichever transport they used.
 * {@link #start()} and {@link #stop()} start and stop the delegate and every transport.
 */
public class HubTopicsServer implements TopicsServerProtocol {

    private final TopicsServerProtocol delegate;
    private final List<TopicsServerProtocol> transports;
    // Started after the transports (they need the bound ports) and stopped before them.
    private final List<TopicsProtocol> extras = new ArrayList<>();

    private TcpTopicsServer tcpServer;
    private UdpTopicsServer udpServer;

    /** Creates a hub with local, TCP, and UDP delivery but no network discovery. */
    public HubTopicsServer(final LocalTopicsServer delegateServer, final int tcpPort, final int udpPort) {
        this(
            delegateServer,
            new TcpTopicsServer(delegateServer, tcpPort),
            new UdpTopicsServer(delegateServer, udpPort)
        );
        this.tcpServer = (TcpTopicsServer) transports.get(0);
        this.udpServer = (UdpTopicsServer) transports.get(1);
    }

    /**
     * Like the three-argument constructor, and also announces the actual TCP and UDP ports on the
     * discovery channel so clients in the same application can find this server. Use port 0 for
     * the TCP and UDP ports to have the operating system pick free ones.
     *
     * @param delegateServer local server that handles topic messages
     * @param tcpPort local TCP port, or 0 to choose a free port
     * @param udpPort local UDP port, or 0 to choose a free port
     * @param discoveryPort port used for discovery datagrams
     * @param applicationId namespace clients must use to discover this server
     */
    public HubTopicsServer(final LocalTopicsServer delegateServer, final int tcpPort, final int udpPort,
                           final int discoveryPort, final String applicationId) {
        this(delegateServer, tcpPort, udpPort);
        extras.add(new DiscoveryBroadcaster(applicationId, UUID.randomUUID().toString(), this::getTcpPort,
            this::getUdpPort, discoveryPort, Duration.ofSeconds(5), List.of()));
    }

    /** Returns the TCP port in use, or 0 if this hub has no TCP server. */
    public int getTcpPort() {
        return tcpServer == null ? 0 : tcpServer.getPort();
    }

    /** Returns the UDP port in use, or 0 if this hub has no UDP server. */
    public int getUdpPort() {
        return udpServer == null ? 0 : udpServer.getPort();
    }

    /**
     * Creates a hub around an existing delegate and its transport servers.
     *
     * @param delegate server that handles subscriptions and publications
     * @param transports servers that already wrap {@code delegate}
     */
    public HubTopicsServer(final TopicsServerProtocol delegate, final TopicsServerProtocol... transports) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.transports = List.of(transports);
    }

    /** Starts the delegate, transports, and extras; stops everything started if startup fails. */
    @Override
    public synchronized void start() {
        try {
            delegate.start();
            for (TopicsServerProtocol transport : transports) {
                transport.start();
            }
            for (TopicsProtocol extra : extras) {
                extra.start();
            }
        } catch (RuntimeException e) {
            stop();
            throw e;
        }
    }

    /** Stops every extra and transport, then the delegate, even if one fails to stop. */
    @Override
    public synchronized void stop() {
        final List<TopicsProtocol> all = new ArrayList<>(extras);
        all.addAll(transports);
        all.add(delegate);
        for (TopicsProtocol server : all) {
            try {
                server.stop();
            } catch (RuntimeException e) {
                Logger.warn("Failed to stop " + server.getClass().getSimpleName() + ": " + e.getMessage(), e);
            }
        }
    }

    /** Returns whether the delegate, every transport, and every extra are running. */
    @Override
    public synchronized boolean isRunning() {
        return delegate.isRunning() && transports.stream().allMatch(TopicsProtocol::isRunning)
            && extras.stream().allMatch(TopicsProtocol::isRunning);
    }

    /** Subscribes through the delegate, or returns a failure if this hub is stopped. */
    @Override
    public <T> SubscriptionResponse<T> subscribe(final SubscriptionRequest<T> request) {
        return isRunning() ? delegate.subscribe(request) : TopicsProtocol.notRunning(request);
    }

    /** Unsubscribes through the delegate, or returns a failure if this hub is stopped. */
    @Override
    public <T> UnsubscriptionResponse<T> unsubscribe(final UnsubscriptionRequest<T> request) {
        return isRunning() ? delegate.unsubscribe(request) : TopicsProtocol.notRunning(request);
    }

    /** Publishes through the delegate, or returns a failure if this hub is stopped. */
    @Override
    public <T> PublishResponse<T> publish(final PublishRequest<T> request) {
        return isRunning() ? delegate.publish(request) : TopicsProtocol.notRunning(request);
    }

    /** Forwards a subscription response to the delegate. */
    @Override
    public <T> void sendSubscriptionResponse(final SubscriptionResponse<T> response) {
        delegate.sendSubscriptionResponse(response);
    }

    /** Forwards an unsubscription response to the delegate. */
    @Override
    public <T> void sendUnsubscriptionResponse(final UnsubscriptionResponse<T> response) {
        delegate.sendUnsubscriptionResponse(response);
    }

    /** Forwards a publication response to the delegate. */
    @Override
    public <T> void sendPublishResponse(final PublishResponse<T> response) {
        delegate.sendPublishResponse(response);
    }
}
