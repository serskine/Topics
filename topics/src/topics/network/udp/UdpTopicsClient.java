package topics.network.udp;

import topics.TopicsClientProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import util.Logger;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Talks to a {@link UdpTopicsServer} over UDP. Payloads must be {@link Serializable}.
 * Responses and subscription notifications arrive on a background thread: responses go to the
 * {@code on*Response} methods (override them to react) and notifications go to the subscribed consumer.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class UdpTopicsClient implements TopicsClientProtocol {

    private final InetSocketAddress server;
    private final UdpCodec codec;
    private final Map<Long, SubscriptionRequest<?>> subscriptions = new ConcurrentHashMap<>();
    private final Map<Long, UnsubscriptionRequest<?>> unsubscriptions = new ConcurrentHashMap<>();
    private final Map<Long, PublishRequest<?>> publishes = new ConcurrentHashMap<>();

    private volatile DatagramSocket socket;

    /** Creates a client for a UDP topics server. */
    public UdpTopicsClient(final InetSocketAddress server) {
        this(server, "");
    }

    /**
     * Creates a client with a custom payload deserialization allow-list.
     *
     * @param server address of the UDP topics server
     * @param payloadAllowList extra class patterns that may be deserialized as payloads,
     *                         in {@link java.io.ObjectInputFilter.Config#createFilter} syntax.
     */
    public UdpTopicsClient(final InetSocketAddress server, final String payloadAllowList) {
        this.server = Objects.requireNonNull(server, "server");
        this.codec = new UdpCodec(payloadAllowList);
    }

    /** Opens the socket. Does nothing if already started. */
    @Override
    public synchronized void start() {
        if (isRunning()) {
            return;
        }
        final DatagramSocket newSocket;
        try {
            newSocket = new DatagramSocket();
        } catch (SocketException e) {
            throw new UncheckedIOException("Failed to open UDP socket", e);
        }
        // A connected socket only accepts datagrams that come from the server.
        try {
            newSocket.connect(server);
        } catch (SocketException e) {
            Logger.err(e.getMessage(), e);
            return;
        }
        socket = newSocket;
        final Thread receiver = new Thread(() -> listen(newSocket), "NetworkTopicsUdpClient-" + server);
        receiver.setDaemon(true);
        receiver.start();
    }

    /** Closes the socket and clears pending requests and subscriptions. */
    @Override
    public synchronized void stop() {
        final DatagramSocket closing = socket;
        socket = null;
        if (closing != null) {
            closing.close();
        }
        subscriptions.clear();
        unsubscriptions.clear();
        publishes.clear();
    }

    /** Returns whether the UDP socket is open. */
    @Override
    public boolean isRunning() {
        final DatagramSocket current = socket;
        return current != null && !current.isClosed();
    }

    /** Sends a subscription request and reports any immediate send failure. */
    @Override
    public <T> void sendSubscriptionRequest(final SubscriptionRequest<T> request) {
        subscriptions.put(request.getId(), request);
        final String error = send(UdpPacket.request(
                UdpPacket.Type.SUBSCRIBE, request.getId(), request.getTopicClass().getName(), null));
        if (error != null) {
            subscriptions.remove(request.getId());
            final SubscriptionResponse<T> response = new SubscriptionResponse<>(request);
            response.getErrorMessages().add(error);
            onSubscriptionResponse(response);
        }
    }

    /** Sends an unsubscription request and reports any immediate send failure. */
    @Override
    public <T> void sendUnsubscriptionRequest(final UnsubscriptionRequest<T> request) {
        unsubscriptions.put(request.getId(), request);
        final String error = send(UdpPacket.request(UdpPacket.Type.UNSUBSCRIBE, request.getId(), null, null));
        if (error != null) {
            unsubscriptions.remove(request.getId());
            final UnsubscriptionResponse<T> response = new UnsubscriptionResponse<>(request);
            response.getErrorMessages().add(error);
            onUnsubscriptionResponse(response);
        }
    }

    /** Sends a publication request and reports any immediate send failure. */
    @Override
    public <T> void sendPublishRequest(final PublishRequest<T> request) {
        publishes.put(request.getId(), request);
        final T payload = request.getPayload();
        final String error = payload instanceof Serializable serializable
                ? send(UdpPacket.request(UdpPacket.Type.PUBLISH, request.getId(), null, serializable))
                : "Payload is not Serializable: " + payload;
        if (error != null) {
            publishes.remove(request.getId());
            final PublishResponse<T> response = new PublishResponse<>(request);
            response.getErrorMessages().add(error);
            onPublishResponse(response);
        }
    }

    /** Handles a subscription response, logging failures by default. */
    @Override
    public <T> void onSubscriptionResponse(final SubscriptionResponse<T> response) {
        logFailure("subscribe", response);
    }

    /** Handles an unsubscription response, logging failures by default. */
    @Override
    public <T> void onUnsubscriptionResponse(final UnsubscriptionResponse<T> response) {
        logFailure("unsubscribe", response);
    }

    /** Handles a publication response, logging failures by default. */
    @Override
    public <T> void onPublishResponse(final PublishResponse<T> response) {
        logFailure("publish", response);
    }

    /** Logs a failed request response. */
    private void logFailure(final String action, final TopicMessage<?> response) {
        if (!response.isSuccess()) {
            Logger.warn("Failed to " + action + " " + response + ": " + response.getErrorMessages());
        }
    }

    /** Sends a packet and returns an error description on failure. */
    private String send(final UdpPacket packet) {
        final DatagramSocket current = socket;
        if (current == null || current.isClosed()) {
            return TopicsProtocol.NOT_RUNNING_MESSAGE;
        }
        try {
            final byte[] bytes = codec.encode(packet);
            current.send(new DatagramPacket(bytes, bytes.length));
            return null;
        } catch (IOException e) {
            return String.valueOf(e);
        }
    }

    /** Receives and dispatches packets until the socket closes. */
    private void listen(final DatagramSocket socket) {
        final byte[] buffer = new byte[UdpCodec.MAX_PACKET_SIZE];
        while (!socket.isClosed()) {
            final DatagramPacket datagram = new DatagramPacket(buffer, buffer.length);
            try {
                socket.receive(datagram);
            } catch (IOException e) {
                if (!socket.isClosed()) {
                    Logger.warn("Failed to receive UDP packet: " + e.getMessage(), e);
                }
                continue;
            }
            try {
                handle(codec.decode(datagram.getData(), datagram.getOffset(), datagram.getLength()));
            } catch (Exception e) {
                Logger.warn("Dropping invalid UDP packet: " + e.getMessage(), e);
            }
        }
    }

    /** Routes a decoded packet to the matching request or subscription. */
    private void handle(final UdpPacket packet) {
        final long id = packet.id();
        switch (packet.type()) {
            case SUBSCRIBE_RESPONSE -> {
                final SubscriptionRequest request = (SubscriptionRequest) subscriptions.get(id);
                if (request == null) {
                    return;
                }
                final SubscriptionResponse response = new SubscriptionResponse(request);
                response.getErrorMessages().addAll(packet.errors());
                if (!response.isSuccess()) {
                    subscriptions.remove(id);
                }
                onSubscriptionResponse(response);
            }
            case UNSUBSCRIBE_RESPONSE -> {
                final UnsubscriptionRequest request = (UnsubscriptionRequest) unsubscriptions.remove(id);
                if (request == null) {
                    return;
                }
                final UnsubscriptionResponse response = new UnsubscriptionResponse(request);
                response.getErrorMessages().addAll(packet.errors());
                if (response.isSuccess()) {
                    subscriptions.remove(id);
                }
                onUnsubscriptionResponse(response);
            }
            case PUBLISH_RESPONSE -> {
                final PublishRequest request = (PublishRequest) publishes.remove(id);
                if (request == null) {
                    return;
                }
                final PublishResponse response = new PublishResponse(request);
                response.getErrorMessages().addAll(packet.errors());
                onPublishResponse(response);
            }
            case NOTIFY -> {
                final SubscriptionRequest request = (SubscriptionRequest) subscriptions.get(id);
                if (request != null) {
                    request.getConsumer().accept(packet.payload());
                }
            }
            default -> Logger.warn("Ignoring unexpected " + packet.type() + " from server");
        }
    }
}
