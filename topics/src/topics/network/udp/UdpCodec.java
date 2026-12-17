package topics.network.udp;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

/**
 * Java serialization of {@link UdpPacket}s, shared by the UDP and TCP clients and servers. Input comes from the network, so deserialization is
 * restricted to an allow-list: only the protocol, java.lang and java.util classes plus the
 * caller-supplied payload patterns (e.g. "com.example.events.*") are accepted.
 */
public final class UdpCodec {

    /** Maximum size of a UDP datagram payload. */
    public static final int MAX_PACKET_SIZE = 65507;

    private final ObjectInputFilter filter;
    private final int maxEncodedSize;

    /** Creates a codec using the UDP datagram size limit. */
    public UdpCodec(String payloadAllowList) {
        this(payloadAllowList, MAX_PACKET_SIZE);
    }

    /** Creates a codec with a caller-selected encoded packet size limit. */
    public UdpCodec(String payloadAllowList, int maxEncodedSize) {
        this.maxEncodedSize = maxEncodedSize;
        final StringBuilder pattern = new StringBuilder("topics.network.udp.*;java.lang.*;java.util.*;");
        if (payloadAllowList != null && !payloadAllowList.isBlank()) {
            pattern.append(payloadAllowList).append(';');
        }
        pattern.append("!*");
        this.filter = ObjectInputFilter.Config.createFilter(pattern.toString());
    }

    /** Serializes a packet and rejects it if it exceeds the configured size limit. */
    public byte[] encode(UdpPacket packet) throws IOException {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(packet);
        }
        if (bytes.size() > maxEncodedSize) {
            throw new IOException("Packet of " + bytes.size() + " bytes exceeds the limit of " + maxEncodedSize);
        }
        return bytes.toByteArray();
    }

    /** Deserializes and validates a packet using the configured class allow-list. */
    public UdpPacket decode(byte[] data, int offset, int length) throws IOException, ClassNotFoundException {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(data, offset, length))) {
            in.setObjectInputFilter(filter);
            final Object object = in.readObject();
            if (!(object instanceof UdpPacket packet)) {
                throw new IOException("Unexpected datagram content: " + object);
            }
            return packet;
        }
    }
}
