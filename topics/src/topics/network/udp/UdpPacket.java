package topics.network.udp;

import java.io.Serializable;
import java.util.List;

/**
 * Wire format shared by {@link UdpTopicsClient} and {@link UdpTopicsServer}.
 * The id is chosen by the client and is echoed back in the matching response or notification.
 *
 * @param type request, response, or notification operation
 * @param id request or subscription identifier
 * @param topicClassName fully qualified topic class name for subscriptions
 * @param payload serialized topic payload, when present
 * @param errors error details attached to a response
 */
public record UdpPacket(Type type, long id, String topicClassName, Serializable payload, List<String> errors)
        implements Serializable {

    /** Operations and responses exchanged by the TCP and UDP transports. */
    public enum Type {
        SUBSCRIBE, UNSUBSCRIBE, PUBLISH,
        SUBSCRIBE_RESPONSE, UNSUBSCRIBE_RESPONSE, PUBLISH_RESPONSE,
        NOTIFY
    }

    /** Creates a request or notification packet without errors. */
    public static UdpPacket request(Type type, long id, String topicClassName, Serializable payload) {
        return new UdpPacket(type, id, topicClassName, payload, List.of());
    }

    /** Creates a response packet with an immutable copy of its errors. */
    public static UdpPacket response(Type type, long id, List<String> errors) {
        return new UdpPacket(type, id, null, null, List.copyOf(errors));
    }
}
