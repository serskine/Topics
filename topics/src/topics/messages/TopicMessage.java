package topics.messages;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

public class TopicMessage<T> implements Serializable {

    private final Class<T> topicClass;
    private final List<String> errorMessages = new ArrayList<>();
    private static final AtomicLong ID_GENERATOR = new AtomicLong();

    private final Long id;

    public TopicMessage(Class<T> newTopicClass, Long id) {
        this.topicClass = Objects.requireNonNull(newTopicClass, "Topic messages can not have null topic class to subscribe to.");
        this.id = id;
    }

    public List<String> getErrorMessages() {
        return errorMessages;
    }

    public boolean isSuccess() {
        return errorMessages.isEmpty();
    }

    public void addException(Exception e) {
        final StringBuilder sb = new StringBuilder();
        sb.append(e.getMessage()).append("\n");
        for(StackTraceElement stackTraceElement : e.getStackTrace()) {
            sb.append(stackTraceElement.toString()).append("\n");
        }
        errorMessages.addLast(sb.toString());
    }

    public final Class<T> getTopicClass() {
        return this.topicClass;
    }

    public String getAllErrorsAsString() {
        final StringBuilder sb = new StringBuilder();
        for(int i=0; i<getErrorMessages().size(); i++) {
            sb.append(String.format("ERROR[%d]: %s\n", getErrorMessages().get(i)));
        }
        return sb.toString();
    }

    public Long getId() {
        return id;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof TopicMessage<?> that)) return false;
        return id.equals(that.id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }


    @Override
    public String toString() {
        return String.format("%s[%s:%d]",
            getClass().getSimpleName(),
            getTopicClass().getSimpleName(),
            getId()
        );
    }

}
