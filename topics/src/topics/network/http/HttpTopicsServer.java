package topics.network.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import topics.TopicsServerProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import topics.network.udp.UdpCodec;
import topics.network.udp.UdpPacket;
import util.KeyGen;
import util.Logger;

import java.io.*;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.regex.Pattern;

/**
 * Exposes a {@link TopicsServerProtocol} over HTTP. Bodies are {@link UdpCodec}-encoded packets.
 * <ul>
 * <li>{@code POST /subscribe}, {@code /unsubscribe}, {@code /publish}: the response body is the encoded response packet.</li>
 * <li>{@code GET /poll}: long poll. Returns queued notifications as length-prefixed packets, or 204 when there are none.</li>
 * </ul>
 * Clients identify themselves with the {@value #CLIENT_HEADER} header. A client's subscriptions end
 * when it has not polled for {@link #SESSION_TIMEOUT_SECONDS} seconds.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class HttpTopicsServer implements TopicsServerProtocol {

    /** HTTP header used to identify a client's long-poll session. */
    public static final String CLIENT_HEADER = "X-Topics-Client";
    static final int MAX_BODY_SIZE = 16 * 1024 * 1024;
    static final long POLL_TIMEOUT_SECONDS = 25;
    static final long SESSION_TIMEOUT_SECONDS = 90;

    private static final int MAX_SESSIONS = 1000;
    private static final int MAX_QUEUED_NOTIFICATIONS = 10_000;
    private static final int MAX_NOTIFICATIONS_PER_POLL = 100;
    private static final Pattern CLIENT_ID = Pattern.compile("[A-Za-z0-9-]{1,64}");

    private static final class Session {
        final BlockingQueue<UdpPacket> notifications = new LinkedBlockingQueue<>(MAX_QUEUED_NOTIFICATIONS);
        final Map<Long, SubscriptionRequest<Object>> subscriptions = new ConcurrentHashMap<>();
        volatile long lastSeen = System.nanoTime();
    }

    private static final class Inbound {
        final Session session;
        final UdpPacket packet;
        UdpPacket reply;

        /** Creates an inbound request context for one HTTP exchange. */
        Inbound(Session session, UdpPacket packet) {
            this.session = session;
            this.packet = packet;
        }
    }

    private final TopicsServerProtocol delegate;
    private final int port;
    private final UdpCodec codec;
    private final Map<String, Session> sessions = new ConcurrentHashMap<>();
    private final ThreadLocal<Inbound> inbound = new ThreadLocal<>();

    private HttpServer httpServer;
    private ExecutorService executor;
    private ScheduledExecutorService reaper;

    /** Creates an HTTP server using the default payload deserialization filter. */
    public HttpTopicsServer(final TopicsServerProtocol delegate, final int port) {
        this(delegate, port, "");
    }

    /**
     * Creates an HTTP server with a custom payload deserialization allow-list.
     *
     * @param delegate server that processes requests
     * @param port local HTTP port, or 0 to choose a free port
     * @param payloadAllowList extra class patterns that may be deserialized as payloads,
     *                         in {@link java.io.ObjectInputFilter.Config#createFilter} syntax.
     */
    public HttpTopicsServer(final TopicsServerProtocol delegate, final int port, final String payloadAllowList) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.port = port;
        this.codec = new UdpCodec(payloadAllowList, MAX_BODY_SIZE);
    }

    /** Binds the HTTP endpoint, starts request workers, and schedules session cleanup. */
    @Override
    public synchronized void start() {
        if (httpServer != null) {
            return;
        }
        final HttpServer newServer;
        try {
            newServer = HttpServer.create(new InetSocketAddress(port), 0);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start HTTP server on port " + port, e);
        }
        executor = Executors.newCachedThreadPool(runnable -> {
            final Thread thread = new Thread(runnable, "HttpTopicsServer-" + port);
            thread.setDaemon(true);
            return thread;
        });
        newServer.setExecutor(executor);
        newServer.createContext("/subscribe", exchange -> rpc(exchange, UdpPacket.Type.SUBSCRIBE, true));
        newServer.createContext("/unsubscribe", exchange -> rpc(exchange, UdpPacket.Type.UNSUBSCRIBE, true));
        newServer.createContext("/publish", exchange -> rpc(exchange, UdpPacket.Type.PUBLISH, false));
        newServer.createContext("/poll", this::poll);
        newServer.start();
        httpServer = newServer;

        reaper = Executors.newSingleThreadScheduledExecutor(runnable -> {
            final Thread thread = new Thread(runnable, "HttpTopicsServer-reaper");
            thread.setDaemon(true);
            return thread;
        });
        reaper.scheduleWithFixedDelay(this::expireSessions, 10, 10, TimeUnit.SECONDS);
        Logger.info("HTTP topics server listening on port " + newServer.getAddress().getPort());
    }

    /** Returns the bound port, or the configured port before startup. */
    public synchronized int getPort() {
        return httpServer != null ? httpServer.getAddress().getPort() : port;
    }

    /** Returns whether the HTTP endpoint is running. */
    @Override
    public synchronized boolean isRunning() {
        return httpServer != null;
    }

    /** Stops the HTTP endpoint, workers, reaper, and all client sessions. */
    @Override
    public void stop() {
        final HttpServer closing;
        synchronized (this) {
            closing = httpServer;
            httpServer = null;
            if (reaper != null) {
                reaper.shutdownNow();
                reaper = null;
            }
        }
        if (closing == null) {
            return;
        }
        closing.stop(0);
        executor.shutdownNow();
        for (String id : List.copyOf(sessions.keySet())) {
            endSession(id);
        }
    }

    /** Removes sessions that have not polled within the configured timeout. */
    private void expireSessions() {
        final long limit = TimeUnit.SECONDS.toNanos(SESSION_TIMEOUT_SECONDS);
        sessions.forEach((id, session) -> {
            if (System.nanoTime() - session.lastSeen > limit) {
                endSession(id);
            }
        });
    }

    /** Ends a session and cancels all of its subscriptions. */
    private void endSession(final String id) {
        final Session session = sessions.remove(id);
        if (session == null) {
            return;
        }
        for (SubscriptionRequest<Object> request : session.subscriptions.values()) {
            delegate.unsubscribe(new UnsubscriptionRequest<>(request));
        }
        session.subscriptions.clear();
    }

    /** Finds or creates the session named by the request header. */
    private Session session(final HttpExchange exchange) {
        final String id = exchange.getRequestHeaders().getFirst(CLIENT_HEADER);
        if (id == null || !CLIENT_ID.matcher(id).matches()) {
            return null;
        }
        final Session existing = sessions.get(id);
        if (existing != null) {
            existing.lastSeen = System.nanoTime();
            return existing;
        }
        if (sessions.size() >= MAX_SESSIONS) {
            return null;
        }
        return sessions.computeIfAbsent(id, key -> new Session());
    }

    /** Validates and dispatches one subscribe, unsubscribe, or publish request. */
    private void rpc(final HttpExchange exchange, final UdpPacket.Type expected, final boolean needsSession) throws IOException {
        try (exchange) {
            if (!"POST".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, null);
                return;
            }
            final Session session = session(exchange);
            if (needsSession && session == null) {
                respond(exchange, 400, null);
                return;
            }
            final byte[] body = exchange.getRequestBody().readNBytes(MAX_BODY_SIZE + 1);
            if (body.length > MAX_BODY_SIZE) {
                respond(exchange, 413, null);
                return;
            }
            final UdpPacket packet;
            try {
                packet = codec.decode(body, 0, body.length);
            } catch (Exception e) {
                Logger.warn("Dropping invalid HTTP message from " + exchange.getRemoteAddress() + ": " + e.getMessage());
                respond(exchange, 400, null);
                return;
            }
            if (packet.type() != expected) {
                respond(exchange, 400, null);
                return;
            }
            final Inbound message = new Inbound(session, packet);
            inbound.set(message);
            try {
                switch (expected) {
                    case SUBSCRIBE -> handleSubscribe(message);
                    case UNSUBSCRIBE -> handleUnsubscribe(message);
                    default -> handlePublish(message);
                }
            } finally {
                inbound.remove();
            }
            if (message.reply == null) {
                respond(exchange, 500, null);
            } else {
                respond(exchange, 200, codec.encode(message.reply));
            }
        }
    }

    /** Waits for queued notifications and writes a bounded batch to the client. */
    private void poll(final HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!"GET".equals(exchange.getRequestMethod())) {
                respond(exchange, 405, null);
                return;
            }
            final Session session = session(exchange);
            if (session == null) {
                respond(exchange, 400, null);
                return;
            }
            final List<UdpPacket> packets = new ArrayList<>();
            try {
                final UdpPacket first = session.notifications.poll(POLL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (first != null) {
                    packets.add(first);
                    session.notifications.drainTo(packets, MAX_NOTIFICATIONS_PER_POLL - 1);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            session.lastSeen = System.nanoTime();
            if (packets.isEmpty()) {
                respond(exchange, 204, null);
                return;
            }
            final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            final DataOutputStream out = new DataOutputStream(bytes);
            for (UdpPacket packet : packets) {
                final byte[] encoded = codec.encode(packet);
                out.writeInt(encoded.length);
                out.write(encoded);
            }
            respond(exchange, 200, bytes.toByteArray());
        }
    }

    /** Writes an HTTP status and optional binary response body. */
    private static void respond(final HttpExchange exchange, final int status, final byte[] body) throws IOException {
        if (body == null) {
            exchange.sendResponseHeaders(status, -1);
            return;
        }
        exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    /** Resolves a topic class and registers a session-scoped subscription. */
    private void handleSubscribe(final Inbound message) {
        final UdpPacket packet = message.packet;
        final Session session = message.session;
        try {
            final Class<Object> topicClass = (Class<Object>) Class.forName(
                    packet.topicClassName(), false, getClass().getClassLoader());
            final SubscriptionRequest<Object> request = new SubscriptionRequest<>(
                    topicClass, KeyGen.generate(), payload -> forward(session, packet.id(), payload));
            session.subscriptions.put(packet.id(), request);
            onSubscriptionRequest(request);
        } catch (Exception e) {
            session.subscriptions.remove(packet.id());
            reply(UdpPacket.Type.SUBSCRIBE_RESPONSE, packet.id(), List.of(String.valueOf(e)));
        }
    }

    /** Cancels the session subscription identified by the request ID. */
    private void handleUnsubscribe(final Inbound message) {
        final long id = message.packet.id();
        final SubscriptionRequest<Object> original = message.session.subscriptions.remove(id);
        if (original == null) {
            reply(UdpPacket.Type.UNSUBSCRIBE_RESPONSE, id, List.of("No such subscription: " + id));
            return;
        }
        onUnsubscriptionRequest(new UnsubscriptionRequest<>(original));
    }

    /** Publishes an inbound serializable payload to the delegate. */
    private void handlePublish(final Inbound message) {
        final Serializable payload = message.packet.payload();
        if (payload == null) {
            reply(UdpPacket.Type.PUBLISH_RESPONSE, message.packet.id(), List.of("Publish request has no payload"));
            return;
        }
        onPublishRequest(new PublishRequest<>(payload, message.packet.id()));
    }

    /** Queues a serializable notification for a client's next poll. */
    private void forward(final Session target, final long subscriptionId, final Object payload) {
        if (!(payload instanceof Serializable serializable)) {
            Logger.warn("Not forwarding non-serializable payload " + payload);
            return;
        }
        if (!target.notifications.offer(UdpPacket.request(UdpPacket.Type.NOTIFY, subscriptionId, null, serializable))) {
            Logger.warn("Dropping notification for a client that is not polling fast enough");
        }
    }

    /** Stores the encoded response for the current HTTP exchange. */
    private void reply(final UdpPacket.Type type, final long id, final List<String> errors) {
        final Inbound current = inbound.get();
        if (current != null) {
            current.reply = UdpPacket.response(type, id, errors);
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

    /** Completes the current HTTP exchange with the subscription result. */
    @Override
    public <T> void sendSubscriptionResponse(final SubscriptionResponse<T> response) {
        final Inbound current = inbound.get();
        if (current == null) {
            return;
        }
        if (!response.isSuccess()) {
            current.session.subscriptions.remove(current.packet.id());
        }
        reply(UdpPacket.Type.SUBSCRIBE_RESPONSE, current.packet.id(), response.getErrorMessages());
    }

    /** Completes the current HTTP exchange with the unsubscription result. */
    @Override
    public <T> void sendUnsubscriptionResponse(final UnsubscriptionResponse<T> response) {
        final Inbound current = inbound.get();
        if (current != null) {
            reply(UdpPacket.Type.UNSUBSCRIBE_RESPONSE, current.packet.id(), response.getErrorMessages());
        }
    }

    /** Completes the current HTTP exchange with the publication result. */
    @Override
    public <T> void sendPublishResponse(final PublishResponse<T> response) {
        final Inbound current = inbound.get();
        if (current != null) {
            reply(UdpPacket.Type.PUBLISH_RESPONSE, current.packet.id(), response.getErrorMessages());
        }
    }
}
