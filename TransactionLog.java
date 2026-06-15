import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 事务日志 -- v4 对齐 Python 核心
 *   - SideEffectStatus 新增 DEAD_LETTER
 *   - Entry 下挂 attemptTimeline(List<TimelineEvent>)，完整记录每次尝试链路
 *   - markDeadLetter / addTimeline / countDeadLetter
 */
public class TransactionLog {

    public enum SideEffectStatus {
        PENDING("待执行"),
        SUCCESS("成功"),
        FAILED("失败"),
        ROLLED_BACK("已回滚"),
        DEAD_LETTER("已死信");

        private final String description;

        SideEffectStatus(String description) {
            this.description = description;
        }

        public String getDescription() {
            return description;
        }
    }

    public static class Entry {
        private final String objectId;
        private final String transactionId;
        private final State fromState;
        private final State toState;
        private final Event event;
        private final Object context;
        private final Instant createdAt;
        private final AtomicReference<SideEffectStatus> sideEffectStatus;
        private final AtomicInteger retryCount;
        private volatile Instant completedAt;
        private volatile String lastError;

        /** v4: 完整尝试时间线 (状态转换 / 开始尝试 / 退避等待 / 执行成功 / 执行失败 / 死信 等节点) */
        private final List<TimelineEvent> attemptTimeline =
                Collections.synchronizedList(new ArrayList<>());

        Entry(String objectId, State from, State to, Event event, Object context) {
            this.objectId = objectId;
            this.transactionId = UUID.randomUUID().toString();
            this.fromState = from;
            this.toState = to;
            this.event = event;
            this.context = context;
            this.createdAt = Instant.now();
            this.sideEffectStatus = new AtomicReference<>(SideEffectStatus.PENDING);
            this.retryCount = new AtomicInteger(0);
            // v4: 初始化即写入一条 TRANSITION 节点
            addTimeline(new TimelineEvent(
                    TimelineEventType.TRANSITION,
                    this.createdAt,
                    String.format("%s -> %s (via %s)",
                            from.getDescription(), to.getDescription(), event.getDescription())
            ));
        }

        // ---------- 读取 ----------
        public String getObjectId() { return objectId; }
        public String getTransactionId() { return transactionId; }
        public State getFromState() { return fromState; }
        public State getToState() { return toState; }
        public Event getEvent() { return event; }
        public Object getContext() { return context; }
        public Instant getCreatedAt() { return createdAt; }
        public SideEffectStatus getSideEffectStatus() { return sideEffectStatus.get(); }
        public int getRetryCount() { return retryCount.get(); }
        public Instant getCompletedAt() { return completedAt; }
        public String getLastError() { return lastError; }
        public List<TimelineEvent> getAttemptTimeline() {
            return Collections.unmodifiableList(attemptTimeline);
        }

        // ---------- 时间线 ----------
        public void addTimeline(TimelineEvent event) {
            if (event != null) attemptTimeline.add(event);
        }

        // ---------- 终态标记 ----------
        void markSuccess() {
            this.sideEffectStatus.set(SideEffectStatus.SUCCESS);
            this.completedAt = Instant.now();
            addTimeline(new TimelineEvent(
                    TimelineEventType.SUCCESS_RESULT,
                    this.completedAt,
                    "副作用执行成功"));
        }

        void markFailed(String error, Integer attemptNo) {
            this.sideEffectStatus.set(SideEffectStatus.FAILED);
            this.lastError = error;
            this.retryCount.incrementAndGet();
            addTimeline(new TimelineEvent(
                    TimelineEventType.FAILED_RESULT,
                    Instant.now(),
                    error,
                    attemptNo));
        }

        /** 兼容旧签名: markFailed(String) 默认 attemptNo = 当前重试次数 */
        void markFailed(String error) {
            markFailed(error, null);
        }

        void markRolledBack(String reason) {
            this.sideEffectStatus.set(SideEffectStatus.ROLLED_BACK);
            this.lastError = reason;
            this.completedAt = Instant.now();
            addTimeline(new TimelineEvent(
                    TimelineEventType.ROLLED_BACK_RESULT,
                    this.completedAt,
                    reason));
        }

        /** v4: 超出最大重试次数后的终态标记 */
        void markDeadLetter(String reason) {
            this.sideEffectStatus.set(SideEffectStatus.DEAD_LETTER);
            this.lastError = reason;
            this.completedAt = Instant.now();
            addTimeline(new TimelineEvent(
                    TimelineEventType.DEAD_LETTER_RESULT,
                    this.completedAt,
                    reason));
        }

        void resetForRetry() {
            this.sideEffectStatus.set(SideEffectStatus.PENDING);
        }
    }

    private final ConcurrentMap<String, Entry> logs = new ConcurrentHashMap<>();

    public Entry createEntry(String objectId, State from, State to, Event event, Object context) {
        Entry entry = new Entry(objectId, from, to, event, context);
        logs.put(entry.getTransactionId(), entry);
        return entry;
    }

    public boolean removeEntry(String transactionId) {
        return logs.remove(transactionId) != null;
    }

    public Entry getEntry(String transactionId) {
        return logs.get(transactionId);
    }

    public ConcurrentMap<String, Entry> getAllLogs() {
        return logs;
    }

    public long countPending() {
        return logs.values().stream()
                .filter(e -> e.getSideEffectStatus() == SideEffectStatus.PENDING)
                .count();
    }

    public long countFailed() {
        return logs.values().stream()
                .filter(e -> e.getSideEffectStatus() == SideEffectStatus.FAILED)
                .count();
    }

    public long countSuccess() {
        return logs.values().stream()
                .filter(e -> e.getSideEffectStatus() == SideEffectStatus.SUCCESS)
                .count();
    }

    public long countRolledBack() {
        return logs.values().stream()
                .filter(e -> e.getSideEffectStatus() == SideEffectStatus.ROLLED_BACK)
                .count();
    }

    /** v4: 超出最大重试次数的条目数 */
    public long countDeadLetter() {
        return logs.values().stream()
                .filter(e -> e.getSideEffectStatus() == SideEffectStatus.DEAD_LETTER)
                .count();
    }

    public int size() {
        return logs.size();
    }
}
