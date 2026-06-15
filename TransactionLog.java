import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class TransactionLog {

    public enum SideEffectStatus {
        PENDING("待执行"),
        SUCCESS("成功"),
        FAILED("失败"),
        ROLLED_BACK("已回滚");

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
        }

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

        void markSuccess() {
            this.sideEffectStatus.set(SideEffectStatus.SUCCESS);
            this.completedAt = Instant.now();
        }

        void markFailed(String error) {
            this.sideEffectStatus.set(SideEffectStatus.FAILED);
            this.lastError = error;
            this.retryCount.incrementAndGet();
        }

        void markRolledBack(String reason) {
            this.sideEffectStatus.set(SideEffectStatus.ROLLED_BACK);
            this.lastError = reason;
            this.completedAt = Instant.now();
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

    public int size() {
        return logs.size();
    }
}
