package topics.network.udp;

import java.io.Serializable;
import java.util.List;

/**
 * Wire format shared by {@link UdpTopicsClient} and {@link UdpTopicsServer}.
 * The id is chosen by the client and is echoed back in the matching response or notification.
 */
public record UdpPacket(Type type, long id, String topicClassName, Serializable payload, List<String> errors)
        implements Serializable {

    public enum Type {
        SUBSCRIBE, UNSUBSCRIBE, PUBLISH,
        SUBSCRIBE_RESPONSE, UNSUBSCRIBE_RESPONSE, PUBLISH_RESPONSE,
        NOTIFY
    }

    public static UdpPacket request(Type type, long id, String topicClassName, Serializable payload) {
        return new UdpPacket(type, id, topicClassName, payload, List.of());
    }

    public static UdpPacket response(Type type, long id, List<String> errors) {
        return new UdpPacket(type, id, null, null, List.copyOf(errors));
    }
}
