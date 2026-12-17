package topics.network.udp;

import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import util.KeyGen;
import util.Logger;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Exposes a {@link TopicsServerProtocol} over UDP. Remote clients subscribe, unsubscribe and
 * publish with {@link UdpTopicsClient}; published payloads are forwarded to every remote
 * subscriber as UDP notifications.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class UdpTopicsServer implements TopicsServerProtocol {

    private record SubscriptionKey(SocketAddress address, long id) {}

    private record Inbound(SocketAddress sender, UdpPacket packet) {}

    private final TopicsServerProtocol delegate;
    private final int port;
    private final UdpCodec codec;
    private final Map<SubscriptionKey, SubscriptionRequest<Object>> subscriptions = new ConcurrentHashMap<>();
    private final ThreadLocal<Inbound> inbound = new ThreadLocal<>();

    private DatagramSocket socket;

    /** Creates a UDP server with the default payload deserialization filter. */
    public UdpTopicsServer(final TopicsServerProtocol delegate, final int port) {
        this(delegate, port, "");
    }

    /**
     * Creates a UDP server with a custom payload deserialization allow-list.
     *
     * @param delegate server that processes requests
     * @param port local UDP port, or 0 to choose a free port
     * @param payloadAllowList extra class patterns that may be deserialized as payloads,
     *                         in {@link java.io.ObjectInputFilter.Config#createFilter} syntax.
     */
    public UdpTopicsServer(final TopicsServerProtocol delegate, final int port, final String payloadAllowList) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.port = port;
        this.codec = new UdpCodec(payloadAllowList);
    }

    /** Binds the UDP socket and starts receiving client datagrams. */
    @Override
    public synchronized void start() {
        if (socket != null) {
            return;
        }
        final DatagramSocket newSocket;
        try {
            newSocket = new DatagramSocket(port);
        } catch (SocketException e) {
            throw new UncheckedIOException("Failed to start UDP server on port " + port, e);
        }
        socket = newSocket;
        final Thread listener = new Thread(() -> listen(newSocket), "NetworkTopicsUdpServer-" + port);
        listener.setDaemon(true);
        listener.start();
        Logger.info("UDP topics server listening on port " + newSocket.getLocalPort());
    }

    /** Returns the bound port, or the configured port before startup. */
    public synchronized int getPort() {
        return socket != null ? socket.getLocalPort() : port;
    }

    /** Returns whether the UDP socket is open. */
    @Override
    public synchronized boolean isRunning() {
        return socket != null;
    }

    /** Closes the socket and removes all remote subscriptions. */
    @Override
    public synchronized void stop() {
        if (socket != null) {
            socket.close();
            socket = null;
        }
        for (SubscriptionRequest<Object> request : subscriptions.values()) {
            delegate.unsubscribe(new UnsubscriptionRequest<>(request));
        }
        subscriptions.clear();
    }

    /** Receives, decodes, and dispatches datagrams until the socket closes. */
    private void listen(final DatagramSocket listening) {
        final byte[] buffer = new byte[UdpCodec.MAX_PACKET_SIZE];
        while (!listening.isClosed()) {
            final DatagramPacket datagram = new DatagramPacket(buffer, buffer.length);
            try {
                listening.receive(datagram);
            } catch (IOException e) {
                if (!listening.isClosed()) {
                    Logger.warn("Failed to receive UDP packet: " + e.getMessage(), e);
                }
                continue;
            }
            try {
                final UdpPacket packet = codec.decode(datagram.getData(), datagram.getOffset(), datagram.getLength());
                handle(new Inbound(datagram.getSocketAddress(), packet));
            } catch (Exception e) {
                Logger.warn("Dropping invalid UDP packet from " + datagram.getSocketAddress() + ": " + e.getMessage());
            }
        }
    }

    /** Dispatches an inbound request while exposing its sender to response callbacks. */
    private void handle(final Inbound message) {
        inbound.set(message);
        try {
            switch (message.packet().type()) {
                case SUBSCRIBE -> handleSubscribe(message);
                case UNSUBSCRIBE -> handleUnsubscribe(message);
                case PUBLISH -> handlePublish(message);
                default -> Logger.warn("Ignoring unexpected " + message.packet().type() + " from " + message.sender());
            }
        } finally {
            inbound.remove();
        }
    }

    /** Resolves a requested topic class and registers its forwarding subscription. */
    private void handleSubscribe(final Inbound message) {
        final UdpPacket packet = message.packet();
        final SubscriptionKey key = new SubscriptionKey(message.sender(), packet.id());
        try {
            final Class<Object> topicClass = (Class<Object>) Class.forName(
                    packet.topicClassName(), false, getClass().getClassLoader());
            final SubscriptionRequest<Object> request = new SubscriptionRequest<>(
                    topicClass, KeyGen.generate(), payload -> forward(message.sender(), packet.id(), payload));
            subscriptions.put(key, request);
            onSubscriptionRequest(request);
        } catch (Exception e) {
            subscriptions.remove(key);
            reply(UdpPacket.Type.SUBSCRIBE_RESPONSE, packet.id(), List.of(String.valueOf(e)));
        }
    }

    /** Cancels the subscription identified by the sender address and request ID. */
    private void handleUnsubscribe(final Inbound message) {
        final long id = message.packet().id();
        final SubscriptionRequest<Object> original = subscriptions.remove(new SubscriptionKey(message.sender(), id));
        if (original == null) {
            reply(UdpPacket.Type.UNSUBSCRIBE_RESPONSE, id, List.of("No such subscription: " + id));
            return;
        }
        onUnsubscriptionRequest(new UnsubscriptionRequest<>(original));
    }

    /** Publishes an inbound serializable payload to the delegate. */
    private void handlePublish(final Inbound message) {
        final Serializable payload = message.packet().payload();
        if (payload == null) {
            reply(UdpPacket.Type.PUBLISH_RESPONSE, message.packet().id(), List.of("Publish request has no payload"));
            return;
        }
        onPublishRequest(new PublishRequest<>(payload, message.packet().id()));
    }

    /** Forwards a serializable notification to one subscribed UDP endpoint. */
    private void forward(final SocketAddress target, final long subscriptionId, final Object payload) {
        if (!(payload instanceof Serializable serializable)) {
            Logger.warn("Not forwarding non-serializable payload " + payload);
            return;
        }
        send(target, UdpPacket.request(UdpPacket.Type.NOTIFY, subscriptionId, null, serializable));
    }

    /** Sends a response for the current inbound request. */
    private void reply(final UdpPacket.Type type, final long id, final List<String> errors) {
        final Inbound current = inbound.get();
        if (current != null) {
            send(current.sender(), UdpPacket.response(type, id, errors));
        }
    }

    /** Encodes and sends a packet to a remote endpoint when the server is running. */
    private void send(final SocketAddress target, final UdpPacket packet) {
        final DatagramSocket current;
        synchronized (this) {
            current = socket;
        }
        if (current == null) {
            return;
        }
        try {
            final byte[] bytes = codec.encode(packet);
            current.send(new DatagramPacket(bytes, bytes.length, target));
        } catch (IOException e) {
            Logger.warn("Failed to send " + packet.type() + " to " + target + ": " + e.getMessage(), e);
        }
    }

    /** Forwards a subscription request to the delegate while this server is running. */
    @Override
    public <T> SubscriptionResponse<T> subscribe(final SubscriptionRequest<T> request) {
        return isRunning() ? delegate.subscribe(request) : TopicsProtocol.notRunning(request);
    }

    /** Forwards an unsubscription request to the delegate while this server is running. */
    @Override
    public <T> UnsubscriptionResponse<T> unsubscribe(final UnsubscriptionRequest<T> request) {
        return isRunning() ? delegate.unsubscribe(request) : TopicsProtocol.notRunning(request);
    }

    /** Forwards a publication request to the delegate while this server is running. */
    @Override
    public <T> PublishResponse<T> publish(final PublishRequest<T> request) {
        return isRunning() ? delegate.publish(request) : TopicsProtocol.notRunning(request);
    }

    /** Replies to the current sender with the subscription result. */
    @Override
    public <T> void sendSubscriptionResponse(final SubscriptionResponse<T> response) {
        final Inbound current = inbound.get();
        if (current == null) {
            return;
        }
        if (!response.isSuccess()) {
            subscriptions.remove(new SubscriptionKey(current.sender(), current.packet().id()));
        }
        reply(UdpPacket.Type.SUBSCRIBE_RESPONSE, current.packet().id(), response.getErrorMessages());
    }

    /** Replies to the current sender with the unsubscription result. */
    @Override
    public <T> void sendUnsubscriptionResponse(final UnsubscriptionResponse<T> response) {
        final Inbound current = inbound.get();
        if (current != null) {
            reply(UdpPacket.Type.UNSUBSCRIBE_RESPONSE, current.packet().id(), response.getErrorMessages());
        }
    }

    /** Replies to the current sender with the publication result. */
    @Override
    public <T> void sendPublishResponse(final PublishResponse<T> response) {
        final Inbound current = inbound.get();
        if (current != null) {
            reply(UdpPacket.Type.PUBLISH_RESPONSE, current.packet().id(), response.getErrorMessages());
        }
    }
}
