import java.time.Instant;

/**
 * 时间线事件节点 -- 挂在 TransactionLog.Entry.attemptTimeline 下
 * 对齐 Python v4 TimelineEvent dataclass
 */
public class TimelineEvent {
    private final TimelineEventType type;
    private final Instant at;
    private final String detail;
    private final Integer attemptNo;

    public TimelineEvent(TimelineEventType type, Instant at, String detail, Integer attemptNo) {
        this.type = type;
        this.at = at;
        this.detail = detail;
        this.attemptNo = attemptNo;
    }

    public TimelineEvent(TimelineEventType type, Instant at, String detail) {
        this(type, at, detail, null);
    }

    public TimelineEventType getType() { return type; }
    public Instant getAt() { return at; }
    public String getDetail() { return detail; }
    public Integer getAttemptNo() { return attemptNo; }

    @Override
    public String toString() {
        String prefix = attemptNo != null
                ? String.format("[尝试#%d] ", attemptNo)
                : "";
        return String.format("[%s] %s%s: %s",
                at.toString().substring(11, 23),
                prefix,
                type.getDescription(),
                detail);
    }
}
