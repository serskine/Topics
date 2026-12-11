package topics.network.tcp;

import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import topics.network.udp.UdpCodec;
import topics.network.udp.UdpPacket;
import util.KeyGen;
import util.Logger;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Exposes a {@link TopicsServerProtocol} over TCP. Remote clients subscribe, unsubscribe and
 * publish with {@link TcpTopicsClient}; published payloads are forwarded to every remote
 * subscriber over its connection. Subscriptions end when the connection closes.
 * Messages are length-prefixed frames of {@link UdpCodec}-encoded packets.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class TcpTopicsServer implements TopicsServerProtocol {

    static final int MAX_FRAME_SIZE = 16 * 1024 * 1024;

    private static final class Connection {
        final Socket socket;
        final DataOutputStream out;
        final Map<Long, SubscriptionRequest<Object>> subscriptions = new ConcurrentHashMap<>();

        Connection(Socket socket) throws IOException {
            this.socket = socket;
            this.out = new DataOutputStream(socket.getOutputStream());
        }
    }

    private record Inbound(Connection connection, UdpPacket packet) {}

    private final TopicsServerProtocol delegate;
    private final int port;
    private final UdpCodec codec;
    private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<Inbound> inbound = new ThreadLocal<>();

    private ServerSocket serverSocket;

    public TcpTopicsServer(final TopicsServerProtocol delegate, final int port) {
        this(delegate, port, "");
    }

    /**
     * @param payloadAllowList extra class patterns that may be deserialized as payloads,
     *                         in {@link java.io.ObjectInputFilter.Config#createFilter} syntax.
     */
    public TcpTopicsServer(final TopicsServerProtocol delegate, final int port, final String payloadAllowList) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.port = port;
        this.codec = new UdpCodec(payloadAllowList, MAX_FRAME_SIZE);
    }

    @Override
    public synchronized void start() {
        if (serverSocket != null) {
            return;
        }
        final ServerSocket newSocket;
        try {
            newSocket = new ServerSocket(port);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start TCP server on port " + port, e);
        }
        serverSocket = newSocket;
        final Thread acceptor = new Thread(() -> acceptLoop(newSocket), "NetworkTopicsTcpServer-" + port);
        acceptor.setDaemon(true);
        acceptor.start();
        Logger.info("TCP topics server listening on port " + newSocket.getLocalPort());
    }

    public synchronized int getPort() {
        return serverSocket != null ? serverSocket.getLocalPort() : port;
    }

    @Override
    public synchronized boolean isRunning() {
        return serverSocket != null;
    }

    @Override
    public void stop() {
        final ServerSocket closing;
        synchronized (this) {
            closing = serverSocket;
            serverSocket = null;
        }
        if (closing != null) {
            try {
                closing.close();
            } catch (IOException e) {
                Logger.warn("Failed to close server socket: " + e.getMessage(), e);
            }
        }
        for (Connection connection : connections) {
            closeQuietly(connection.socket);
        }
    }

    private void acceptLoop(final ServerSocket listening) {
        while (!listening.isClosed()) {
            try {
                final Socket socket = listening.accept();
                final Connection connection = new Connection(socket);
                connections.add(connection);
                final Thread reader = new Thread(() -> serve(connection), "NetworkTopicsTcpServer-" + socket.getRemoteSocketAddress());
                reader.setDaemon(true);
                reader.start();
            } catch (IOException e) {
                if (!listening.isClosed()) {
                    Logger.warn("Failed to accept TCP connection: " + e.getMessage(), e);
                }
            }
        }
    }

    private void serve(final Connection connection) {
        try (DataInputStream in = new DataInputStream(connection.socket.getInputStream())) {
            while (true) {
                final int length = in.readInt();
                if (length < 0 || length > MAX_FRAME_SIZE) {
                    throw new IOException("Invalid frame length " + length);
                }
                final byte[] frame = new byte[length];
                in.readFully(frame);
                try {
                    handle(new Inbound(connection, codec.decode(frame, 0, length)));
                } catch (Exception e) {
                    Logger.warn("Dropping invalid TCP message from " + connection.socket.getRemoteSocketAddress() + ": " + e.getMessage());
                }
            }
        } catch (IOException e) {
            // Connection closed or broken; clean up below.
        } finally {
            disconnect(connection);
        }
    }

    private void disconnect(final Connection connection) {
        connections.remove(connection);
        closeQuietly(connection.socket);
        for (SubscriptionRequest<Object> request : connection.subscriptions.values()) {
            delegate.unsubscribe(new UnsubscriptionRequest<>(request));
        }
        connection.subscriptions.clear();
    }

    private static void closeQuietly(final Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    private void handle(final Inbound message) {
        inbound.set(message);
        try {
            switch (message.packet().type()) {
                case SUBSCRIBE -> handleSubscribe(message);
                case UNSUBSCRIBE -> handleUnsubscribe(message);
                case PUBLISH -> handlePublish(message);
                default -> Logger.warn("Ignoring unexpected " + message.packet().type());
            }
        } finally {
            inbound.remove();
        }
    }

    private void handleSubscribe(final Inbound message) {
        final UdpPacket packet = message.packet();
        final Connection connection = message.connection();
        try {
            final Class<Object> topicClass = (Class<Object>) Class.forName(
                    packet.topicClassName(), false, getClass().getClassLoader());
            final SubscriptionRequest<Object> request = new SubscriptionRequest<>(
                    topicClass, KeyGen.generate(), payload -> forward(connection, packet.id(), payload));
            connection.subscriptions.put(packet.id(), request);
            onSubscriptionRequest(request);
        } catch (Exception e) {
            connection.subscriptions.remove(packet.id());
            reply(UdpPacket.Type.SUBSCRIBE_RESPONSE, packet.id(), List.of(String.valueOf(e)));
        }
    }

    private void handleUnsubscribe(final Inbound message) {
        final long id = message.packet().id();
        final SubscriptionRequest<Object> original = message.connection().subscriptions.remove(id);
        if (original == null) {
            reply(UdpPacket.Type.UNSUBSCRIBE_RESPONSE, id, List.of("No such subscription: " + id));
            return;
        }
        onUnsubscriptionRequest(new UnsubscriptionRequest<>(original));
    }

    private void handlePublish(final Inbound message) {
        final Serializable payload = message.packet().payload();
        if (payload == null) {
            reply(UdpPacket.Type.PUBLISH_RESPONSE, message.packet().id(), List.of("Publish request has no payload"));
            return;
        }
        onPublishRequest(new PublishRequest<>(payload, message.packet().id()));
    }

    private void forward(final Connection target, final long subscriptionId, final Object payload) {
        if (!(payload instanceof Serializable serializable)) {
            Logger.warn("Not forwarding non-serializable payload " + payload);
            return;
        }
        send(target, UdpPacket.request(UdpPacket.Type.NOTIFY, subscriptionId, null, serializable));
    }

    private void reply(final UdpPacket.Type type, final long id, final List<String> errors) {
        final Inbound current = inbound.get();
        if (current != null) {
            send(current.connection(), UdpPacket.response(type, id, errors));
        }
    }

    private void send(final Connection target, final UdpPacket packet) {
        try {
            final byte[] bytes = codec.encode(packet);
            synchronized (target.out) {
                target.out.writeInt(bytes.length);
                target.out.write(bytes);
                target.out.flush();
            }
        } catch (IOException e) {
            Logger.warn("Failed to send " + packet.type() + " to " + target.socket.getRemoteSocketAddress() + ": " + e.getMessage(), e);
            closeQuietly(target.socket);
        }
    }

    @Override
    public <T> SubscriptionResponse<T> subscribe(final SubscriptionRequest<T> request) {
        return isRunning() ? delegate.subscribe(request) : TopicsProtocol.notRunning(request);
    }

    @Override
    public <T> UnsubscriptionResponse<T> unsubscribe(final UnsubscriptionRequest<T> request) {
        return isRunning() ? delegate.unsubscribe(request) : TopicsProtocol.notRunning(request);
    }

    @Override
    public <T> PublishResponse<T> publish(final PublishRequest<T> request) {
        return isRunning() ? delegate.publish(request) : TopicsProtocol.notRunning(request);
    }

    @Override
    public <T> void sendSubscriptionResponse(final SubscriptionResponse<T> response) {
        final Inbound current = inbound.get();
        if (current == null) {
            return;
        }
        if (!response.isSuccess()) {
            current.connection().subscriptions.remove(current.packet().id());
        }
        reply(UdpPacket.Type.SUBSCRIBE_RESPONSE, current.packet().id(), response.getErrorMessages());
    }

    @Override
    public <T> void sendUnsubscriptionResponse(final UnsubscriptionResponse<T> response) {
        final Inbound current = inbound.get();
        if (current != null) {
            reply(UdpPacket.Type.UNSUBSCRIBE_RESPONSE, current.packet().id(), response.getErrorMessages());
        }
    }

    @Override
    public <T> void sendPublishResponse(final PublishResponse<T> response) {
        final Inbound current = inbound.get();
        if (current != null) {
            reply(UdpPacket.Type.PUBLISH_RESPONSE, current.packet().id(), response.getErrorMessages());
        }
    }
}
