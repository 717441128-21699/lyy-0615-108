import java.util.Objects;

public final class Transition {
    private final State from;
    private final Event event;
    private final State to;

    public Transition(State from, Event event, State to) {
        this.from = from;
        this.event = event;
        this.to = to;
    }

    public State getFrom() {
        return from;
    }

    public Event getEvent() {
        return event;
    }

    public State getTo() {
        return to;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Transition that)) return false;
        return from == that.from && event == that.event && to == that.to;
    }

    @Override
    public int hashCode() {
        return Objects.hash(from, event, to);
    }

    @Override
    public String toString() {
        return from + " --[" + event + "]--> " + to;
    }
}
