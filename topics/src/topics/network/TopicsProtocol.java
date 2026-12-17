package topics.network;

import topics.messages.*;

/**
 * Common lifecycle of every client and server. A protocol is not running when created: until
 * {@link #start()} is called nothing is sent or received and every request gets a failed response.
 */
public interface TopicsProtocol extends AutoCloseable {

    /** Starts the protocol. Does nothing if it is already running. */
    void start();

    /** Stops the protocol. Does nothing if it is not running. */
    void stop();

    /** Returns whether the protocol is currently running. */
    boolean isRunning();

    /** Stops this protocol when it is used as a resource. */
    @Override
    default void close() {
        stop();
    }

    String NOT_RUNNING_MESSAGE = "Topics protocol is not running";

    /** Creates a failed subscription response for a stopped protocol. */
    static <T> SubscriptionResponse<T> notRunning(final SubscriptionRequest<T> request) {
        final SubscriptionResponse<T> response = new SubscriptionResponse<>(request);
        response.addException(new IllegalStateException(NOT_RUNNING_MESSAGE));
        return response;
    }

    /** Creates a failed unsubscription response for a stopped protocol. */
    static <T> UnsubscriptionResponse<T> notRunning(final UnsubscriptionRequest<T> request) {
        final UnsubscriptionResponse<T> response = new UnsubscriptionResponse<>(request);
        response.addException(new IllegalStateException(NOT_RUNNING_MESSAGE));
        return response;
    }

    /** Creates a failed publish response for a stopped protocol. */
    static <T> PublishResponse<T> notRunning(final PublishRequest<T> request) {
        final PublishResponse<T> response = new PublishResponse<>(request);
        response.addException(new IllegalStateException(NOT_RUNNING_MESSAGE));
        return response;
    }
}
