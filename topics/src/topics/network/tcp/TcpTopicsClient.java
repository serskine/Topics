package topics.network.tcp;

import topics.TopicsClientProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import topics.network.udp.UdpCodec;
import topics.network.udp.UdpPacket;
import util.Logger;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Talks to a {@link TcpTopicsServer} over TCP. Payloads must be {@link Serializable}.
 * Responses and subscription notifications arrive on a background thread: responses go to the
 * {@code on*Response} methods (override them to react) and notifications go to the subscribed consumer.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class TcpTopicsClient implements TopicsClientProtocol {

    private record Link(Socket socket, DataOutputStream out) {}

    private final InetSocketAddress server;
    private final UdpCodec codec;
    private final Map<Long, SubscriptionRequest<?>> subscriptions = new ConcurrentHashMap<>();
    private final Map<Long, UnsubscriptionRequest<?>> unsubscriptions = new ConcurrentHashMap<>();
    private final Map<Long, PublishRequest<?>> publishes = new ConcurrentHashMap<>();

    private volatile Link link;

    public TcpTopicsClient(final InetSocketAddress server) {
        this(server, "");
    }

    /**
     * @param payloadAllowList extra class patterns that may be deserialized as payloads,
     *                         in {@link java.io.ObjectInputFilter.Config#createFilter} syntax.
     */
    public TcpTopicsClient(final InetSocketAddress server, final String payloadAllowList) {
        this.server = Objects.requireNonNull(server, "server");
        this.codec = new UdpCodec(payloadAllowList, TcpTopicsServer.MAX_FRAME_SIZE);
    }

    /** Connects to the server. Does nothing if already connected. */
    @Override
    public synchronized void start() {
        if (isRunning()) {
            return;
        }
        try {
            final Socket socket = new Socket(server.getAddress(), server.getPort());
            final Link newLink = new Link(socket, new DataOutputStream(socket.getOutputStream()));
            link = newLink;
            final Thread receiver = new Thread(() -> listen(newLink), "NetworkTopicsTcpClient-" + server);
            receiver.setDaemon(true);
            receiver.start();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to connect to " + server, e);
        }
    }

    @Override
    public synchronized void stop() {
        final Link closing = link;
        link = null;
        if (closing != null) {
            try {
                closing.socket().close();
            } catch (IOException e) {
                Logger.warn("Failed to close socket: " + e.getMessage(), e);
            }
        }
        subscriptions.clear();
        unsubscriptions.clear();
        publishes.clear();
    }

    @Override
    public boolean isRunning() {
        final Link current = link;
        return current != null && !current.socket().isClosed();
    }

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

    @Override
    public <T> void onSubscriptionResponse(final SubscriptionResponse<T> response) {
        logFailure("subscribe", response);
    }

    @Override
    public <T> void onUnsubscriptionResponse(final UnsubscriptionResponse<T> response) {
        logFailure("unsubscribe", response);
    }

    @Override
    public <T> void onPublishResponse(final PublishResponse<T> response) {
        logFailure("publish", response);
    }

    private void logFailure(final String action, final TopicMessage<?> response) {
        if (!response.isSuccess()) {
            Logger.warn("Failed to " + action + " " + response + ": " + response.getErrorMessages());
        }
    }

    /** @return an error description, or null if the packet was sent. */
    private String send(final UdpPacket packet) {
        final Link current = link;
        if (current == null || current.socket().isClosed()) {
            return TopicsProtocol.NOT_RUNNING_MESSAGE;
        }
        try {
            final byte[] bytes = codec.encode(packet);
            synchronized (current.out()) {
                current.out().writeInt(bytes.length);
                current.out().write(bytes);
                current.out().flush();
            }
            return null;
        } catch (IOException e) {
            return String.valueOf(e);
        }
    }

    private void listen(final Link listening) {
        try (DataInputStream in = new DataInputStream(listening.socket().getInputStream())) {
            while (true) {
                final int length = in.readInt();
                if (length < 0 || length > TcpTopicsServer.MAX_FRAME_SIZE) {
                    throw new IOException("Invalid frame length " + length);
                }
                final byte[] frame = new byte[length];
                in.readFully(frame);
                try {
                    handle(codec.decode(frame, 0, length));
                } catch (Exception e) {
                    Logger.warn("Dropping invalid TCP message: " + e.getMessage(), e);
                }
            }
        } catch (IOException e) {
            if (link == listening) {
                Logger.warn("Connection to server lost: " + e.getMessage());
            }
        } finally {
            try {
                listening.socket().close();
            } catch (IOException ignored) {
            }
        }
    }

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
