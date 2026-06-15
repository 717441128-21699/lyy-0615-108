import java.util.Optional;

public class TransitionResult {
    private final boolean success;
    private final State previousState;
    private final State newState;
    private final Event event;
    private final String reason;
    private final Throwable sideEffectError;

    private TransitionResult(boolean success, State previousState, State newState,
                             Event event, String reason, Throwable sideEffectError) {
        this.success = success;
        this.previousState = previousState;
        this.newState = newState;
        this.event = event;
        this.reason = reason;
        this.sideEffectError = sideEffectError;
    }

    public static TransitionResult success(State previous, State newState, Event event) {
        return new TransitionResult(true, previous, newState, event, null, null);
    }

    public static TransitionResult successWithSideEffectError(State previous, State newState,
                                                               Event event, Throwable error) {
        return new TransitionResult(true, previous, newState, event, null, error);
    }

    public static TransitionResult invalid(State current, Event event, String reason) {
        return new TransitionResult(false, current, current, event, reason, null);
    }

    public static TransitionResult conflict(State expected, State actual, Event event) {
        String reason = String.format("状态冲突: 期望 %s, 实际 %s", expected, actual);
        return new TransitionResult(false, actual, actual, event, reason, null);
    }

    public boolean isSuccess() {
        return success;
    }

    public State getPreviousState() {
        return previousState;
    }

    public State getNewState() {
        return newState;
    }

    public Event getEvent() {
        return event;
    }

    public Optional<String> getReason() {
        return Optional.ofNullable(reason);
    }

    public Optional<Throwable> getSideEffectError() {
        return Optional.ofNullable(sideEffectError);
    }

    public boolean hasSideEffectIssue() {
        return sideEffectError != null;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        if (success) {
            sb.append("SUCCESS: ")
              .append(previousState).append(" -> ").append(newState)
              .append(" (via ").append(event).append(")");
            if (hasSideEffectIssue()) {
                sb.append(" [WARNING: 副作用执行失败: ").append(sideEffectError.getMessage()).append("]");
            }
        } else {
            sb.append("FAILED: ")
              .append(event).append(" @ ").append(previousState)
              .append(" - ").append(reason);
        }
        return sb.toString();
    }
}
