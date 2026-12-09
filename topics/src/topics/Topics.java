package topics;

import topics.messages.*;

import java.util.function.Consumer;

public class Topics {

    private static final LocalTopicsServer SERVER = new LocalTopicsServer();

    public static <T> SubscriptionResponse<T> subscribe(SubscriptionRequest<T> request) {
        return SERVER.subscribe(request);
    }

    public static <T> UnsubscriptionResponse<T> unsubscribe(UnsubscriptionRequest<T> request) {
        return SERVER.unsubscribe(request);
    }

    public static <T> PublishResponse<T> publish(PublishRequest<T> request) {
        return SERVER.publish(request);
    }

    public static <T> SubscriptionResponse<T> subscribe(final Class<T> cls, Consumer<T> consumer) {
        return subscribe(new SubscriptionRequest<>(cls, consumer));
    }

    public static <T> PublishResponse<T> publish(final T payload) {
        return publish(new PublishRequest<>(payload));
    }
}
