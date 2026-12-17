package topics.network.http;

import topics.TopicsClientProtocol;
import topics.messages.*;
import topics.network.TopicsProtocol;
import topics.network.udp.UdpCodec;
import topics.network.udp.UdpPacket;
import util.Logger;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Talks to an {@link HttpTopicsServer}. Payloads must be {@link Serializable}. Requests are sent
 * asynchronously and their responses arrive on the {@code on*Response} methods (override them to
 * react). A background thread long-polls the server and hands notifications to the subscribed consumers.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class HttpTopicsClient implements TopicsClientProtocol {

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration POLL_REQUEST_TIMEOUT = Duration.ofSeconds(HttpTopicsServer.POLL_TIMEOUT_SECONDS + 15);
    private static final long RETRY_DELAY_MILLIS = 1000;

    private final URI baseUri;
    private final UdpCodec codec;
    private final Map<Long, SubscriptionRequest<?>> subscriptions = new ConcurrentHashMap<>();
    private final Map<Long, UnsubscriptionRequest<?>> unsubscriptions = new ConcurrentHashMap<>();
    private final Map<Long, PublishRequest<?>> publishes = new ConcurrentHashMap<>();

    private volatile HttpClient http;
    private volatile String clientId;
    private Thread poller;

    /** Creates an HTTP client using the default payload deserialization filter. */
    public HttpTopicsClient(final URI server) {
        this(server, "");
    }

    /**
     * Creates an HTTP client with a custom payload deserialization allow-list.
     *
     * @param server base address of the server, e.g. {@code http://localhost:8080}
     * @param payloadAllowList extra class patterns that may be deserialized as payloads,
     *                         in {@link java.io.ObjectInputFilter.Config#createFilter} syntax.
     */
    public HttpTopicsClient(final URI server, final String payloadAllowList) {
        final String text = Objects.requireNonNull(server, "server").toString();
        this.baseUri = URI.create(text.endsWith("/") ? text.substring(0, text.length() - 1) : text);
        this.codec = new UdpCodec(payloadAllowList, HttpTopicsServer.MAX_BODY_SIZE);
    }

    /** Starts asynchronous requests and the background notification poller. */
    @Override
    public synchronized void start() {
        if (isRunning()) {
            return;
        }
        final String id = UUID.randomUUID().toString();
        final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        clientId = id;
        http = client;
        poller = new Thread(() -> pollLoop(client, id), "HttpTopicsClient-" + baseUri);
        poller.setDaemon(true);
        poller.start();
    }

    /** Stops polling and clears pending requests and subscriptions. */
    @Override
    public synchronized void stop() {
        http = null;
        clientId = null;
        if (poller != null) {
            poller.interrupt();
            poller = null;
        }
        subscriptions.clear();
        unsubscriptions.clear();
        publishes.clear();
    }

    /** Returns whether this client has been started. */
    @Override
    public boolean isRunning() {
        return http != null;
    }

    /** Sends a subscription request asynchronously. */
    @Override
    public <T> void sendSubscriptionRequest(final SubscriptionRequest<T> request) {
        subscriptions.put(request.getId(), request);
        post("/subscribe", UdpPacket.request(
                UdpPacket.Type.SUBSCRIBE, request.getId(), request.getTopicClass().getName(), null), error -> {
            subscriptions.remove(request.getId());
            final SubscriptionResponse<T> response = new SubscriptionResponse<>(request);
            response.getErrorMessages().add(error);
            onSubscriptionResponse(response);
        });
    }

    /** Sends an unsubscription request asynchronously. */
    @Override
    public <T> void sendUnsubscriptionRequest(final UnsubscriptionRequest<T> request) {
        unsubscriptions.put(request.getId(), request);
        post("/unsubscribe", UdpPacket.request(UdpPacket.Type.UNSUBSCRIBE, request.getId(), null, null), error -> {
            unsubscriptions.remove(request.getId());
            final UnsubscriptionResponse<T> response = new UnsubscriptionResponse<>(request);
            response.getErrorMessages().add(error);
            onUnsubscriptionResponse(response);
        });
    }

    /** Sends a publication request asynchronously. */
    @Override
    public <T> void sendPublishRequest(final PublishRequest<T> request) {
        publishes.put(request.getId(), request);
        final T payload = request.getPayload();
        final Consumer<String> onError = error -> {
            publishes.remove(request.getId());
            final PublishResponse<T> response = new PublishResponse<>(request);
            response.getErrorMessages().add(error);
            onPublishResponse(response);
        };
        if (payload instanceof Serializable serializable) {
            post("/publish", UdpPacket.request(UdpPacket.Type.PUBLISH, request.getId(), null, serializable), onError);
        } else {
            onError.accept("Payload is not Serializable: " + payload);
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

    /** Builds a request with the client identity and timeout headers. */
    private HttpRequest.Builder builder(final String path, final String id, final Duration timeout) {
        return HttpRequest.newBuilder(URI.create(baseUri + path))
                .timeout(timeout)
                .header(HttpTopicsServer.CLIENT_HEADER, id);
    }

    /** Sends a packet asynchronously and reports transport or decoding failures. */
    private void post(final String path, final UdpPacket packet, final Consumer<String> onError) {
        final HttpClient client = http;
        final String id = clientId;
        if (client == null || id == null) {
            onError.accept(TopicsProtocol.NOT_RUNNING_MESSAGE);
            return;
        }
        final byte[] body;
        try {
            body = codec.encode(packet);
        } catch (IOException e) {
            onError.accept(String.valueOf(e));
            return;
        }
        final HttpRequest request = builder(path, id, REQUEST_TIMEOUT)
                .header("Content-Type", "application/octet-stream")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray()).whenComplete((response, error) -> {
            if (error != null) {
                onError.accept(String.valueOf(error.getCause() != null ? error.getCause() : error));
            } else if (response.statusCode() != 200) {
                onError.accept("HTTP " + response.statusCode());
            } else {
                try {
                    handle(codec.decode(response.body(), 0, response.body().length));
                } catch (Exception e) {
                    onError.accept("Invalid response: " + e);
                }
            }
        });
    }

    /** Long-polls for notifications until stopped, retrying after I/O failures. */
    private void pollLoop(final HttpClient client, final String id) {
        final HttpRequest request = builder("/poll", id, POLL_REQUEST_TIMEOUT).GET().build();
        boolean failing = false;
        while (http == client) {
            try {
                final HttpResponse<byte[]> response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
                if (response.statusCode() == 200) {
                    failing = false;
                    readNotifications(response.body());
                } else if (response.statusCode() != 204) {
                    throw new IOException("HTTP " + response.statusCode());
                } else {
                    failing = false;
                }
            } catch (InterruptedException e) {
                return;
            } catch (IOException e) {
                if (http != client) {
                    return;
                }
                if (!failing) {
                    Logger.warn("Polling " + baseUri + " failed: " + e.getMessage());
                    failing = true;
                }
                try {
                    Thread.sleep(RETRY_DELAY_MILLIS);
                } catch (InterruptedException interrupted) {
                    return;
                }
            }
        }
    }

    /** Decodes and dispatches length-prefixed notification packets. */
    private void readNotifications(final byte[] body) throws IOException {
        final DataInputStream in = new DataInputStream(new ByteArrayInputStream(body));
        while (in.available() > 0) {
            final int length = in.readInt();
            if (length < 0 || length > in.available()) {
                throw new IOException("Invalid notification length " + length);
            }
            final byte[] frame = new byte[length];
            in.readFully(frame);
            try {
                handle(codec.decode(frame, 0, length));
            } catch (Exception e) {
                Logger.warn("Dropping invalid HTTP notification: " + e.getMessage(), e);
            }
        }
    }

    /** Routes a decoded response or notification to its pending request or consumer. */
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
