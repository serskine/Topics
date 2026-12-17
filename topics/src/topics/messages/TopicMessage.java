package topics.messages;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Base data shared by topic requests and their responses. */
public class TopicMessage<T> implements Serializable {

    private final Class<T> topicClass;
    private final List<String> errorMessages = new ArrayList<>();

    private final Long sessionId;

    /** Creates a message for the given topic class and request/session identifier. */
    public TopicMessage(Class<T> newTopicClass, Long sessionId) {
        this.topicClass = Objects.requireNonNull(newTopicClass, "Topic messages can not have null topic class to subscribe to.");
        this.sessionId = sessionId;
    }

    /** Returns the mutable list of errors associated with this message. */
    public List<String> getErrorMessages() {
        return errorMessages;
    }

    /** Returns whether the message has no recorded errors. */
    public boolean isSuccess() {
        return errorMessages.isEmpty();
    }

    /** Records an exception and its stack trace as an error message. */
    public void addException(Exception e) {
        final StringBuilder sb = new StringBuilder();
        sb.append(e.getMessage()).append("\n");
        for(StackTraceElement stackTraceElement : e.getStackTrace()) {
            sb.append(stackTraceElement.toString()).append("\n");
        }
        errorMessages.addLast(sb.toString());
    }

    /** Returns the class identifying this message's topic. */
    public final Class<T> getTopicClass() {
        return this.topicClass;
    }

    /** Formats all recorded errors with their list positions. */
    public String getAllErrorsAsString() {
        final StringBuilder sb = new StringBuilder();
        for(int i=0; i<getErrorMessages().size(); i++) {
            sb.append(String.format("ERROR[%d]: %s\n", i, getErrorMessages().get(i)));
        }
        return sb.toString();
    }

    /** Returns the request/session identifier shared by related messages. */
    public Long getId() {
        return sessionId;
    }

    /** Compares messages by their request/session identifier. */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof TopicMessage<?> that)) return false;
        return sessionId.equals(that.sessionId);
    }

    /** Returns the hash code of this message's request/session identifier. */
    @Override
    public int hashCode() {
        return sessionId.hashCode();
    }


    /** Returns a compact class, topic, and identifier description. */
    @Override
    public String toString() {
        return String.format("%s[%s:%d]",
            getClass().getSimpleName(),
            getTopicClass().getSimpleName(),
            getId()
        );
    }

}
