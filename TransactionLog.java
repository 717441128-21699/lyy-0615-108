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

    // ========== v4.1 运维排障入口 ==========

    public String writeTimelineToFile(java.util.List<String> objectIds, String path)
            throws java.io.IOException {
        java.io.File parent = new java.io.File(path).getAbsoluteFile().getParentFile();
        if (parent != null) parent.mkdirs();
        StringBuilder sb = new StringBuilder();
        for (String oid : objectIds) {
            sb.append(renderTimeline(oid)).append("\n");
        }
        try (java.io.FileWriter w = new java.io.FileWriter(path, java.nio.charset.StandardCharsets.UTF_8)) {
            w.write(sb.toString());
        }
        return path;
    }

    public java.util.Map<String, Object> diagnose(String objectId, State stateSnapshot,
                                                  java.util.Set<Event> availableEvents,
                                                  int recentLogLimit) {
        java.util.List<Entry> entries = new java.util.ArrayList<>();
        for (Entry e : logs.values()) if (objectId.equals(e.getObjectId())) entries.add(e);
        entries.sort((a, b) -> b.getCreatedAt().compareTo(a.getCreatedAt()));
        java.util.List<Entry> recent = entries.subList(0, Math.min(recentLogLimit, entries.size()));

        long pnd = entries.stream().filter(e -> e.getSideEffectStatus() == SideEffectStatus.PENDING
                || e.getSideEffectStatus() == SideEffectStatus.FAILED).count();
        long dl = entries.stream().filter(e -> e.getSideEffectStatus() == SideEffectStatus.DEAD_LETTER).count();

        java.util.Map<String, Object> d = new java.util.LinkedHashMap<>();
        d.put("object_id", objectId);
        d.put("current_state", stateSnapshot != null ? stateSnapshot.getDescription() : "(未知)");
        java.util.List<String> ev = new java.util.ArrayList<>();
        if (availableEvents != null)
            for (Event e : availableEvents) ev.add(e.getDescription());
        java.util.Collections.sort(ev);
        d.put("available_events", ev);
        d.put("log_total", entries.size());
        d.put("pending_or_failed_count", pnd);
        d.put("dead_letter_count", dl);

        java.util.List<java.util.Map<String, Object>> recents = new java.util.ArrayList<>();
        for (Entry e : recent) {
            java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
            m.put("transaction_id", shortId(e.getTransactionId()));
            m.put("event", e.getEvent().getDescription());
            m.put("transition", e.getFromState().getDescription() + "→" + e.getToState().getDescription());
            m.put("status", e.getSideEffectStatus().getDescription());
            m.put("retry_count", e.getRetryCount());
            if (e.getLastError() != null) {
                String err = e.getLastError();
                m.put("last_error", err.length() > 80 ? err.substring(0, 80) : err);
            }
            recents.add(m);
        }
        d.put("recent_logs", recents);

        java.util.Map<String, String> pndReasons = new java.util.LinkedHashMap<>();
        for (Entry e : entries) {
            if (e.getSideEffectStatus() == SideEffectStatus.PENDING
                    || e.getSideEffectStatus() == SideEffectStatus.FAILED) {
                String reason = String.format("%s %s 已重试%d次: %s",
                        e.getEvent().getDescription(),
                        e.getSideEffectStatus().getDescription(),
                        e.getRetryCount(),
                        e.getLastError() != null ? e.getLastError() : "尚未执行");
                if (reason.length() > 100) reason = reason.substring(0, 100);
                pndReasons.put(shortId(e.getTransactionId()), reason);
            }
        }
        if (!pndReasons.isEmpty()) d.put("pending_retry_reason", pndReasons);

        java.util.Map<String, String> dlReasons = new java.util.LinkedHashMap<>();
        for (Entry e : entries) {
            if (e.getSideEffectStatus() == SideEffectStatus.DEAD_LETTER) {
                String reason = String.format("%s 已重试%d次: %s",
                        e.getEvent().getDescription(),
                        e.getRetryCount(),
                        e.getLastError() != null ? e.getLastError() : "达到次数上限");
                if (reason.length() > 100) reason = reason.substring(0, 100);
                dlReasons.put(shortId(e.getTransactionId()), reason);
            }
        }
        if (!dlReasons.isEmpty()) d.put("dead_letter_reason", dlReasons);

        if (entries.isEmpty()) {
            d.put("warning", "对象 " + objectId + " 无任何事务日志（可能未创建或从未触发事件）");
        }
        return d;
    }

    public String renderDiagnosis(String objectId, State stateSnapshot,
                                  java.util.Set<Event> availableEvents,
                                  int recentLogLimit) {
        java.util.Map<String, Object> d = diagnose(objectId, stateSnapshot, availableEvents, recentLogLimit);
        StringBuilder sb = new StringBuilder();
        String line = "═".repeat(54 + objectId.length());
        sb.append("╔").append(line).append("╗\n");
        sb.append("║  ").append("卡单诊断: ").append(objectId).append("  ║\n");
        sb.append("╚").append(line).append("╝\n");
        sb.append("  当前状态:        ").append(d.get("current_state")).append('\n');
        Object ae = d.get("available_events");
        @SuppressWarnings("unchecked")
        java.util.List<String> aev = (java.util.List<String>) ae;
        sb.append("  可用事件:        ").append(aev.isEmpty() ? "(无)" : String.join(", ", aev)).append('\n');
        sb.append("  日志总数:        ").append(d.get("log_total")).append('\n');
        sb.append("  待处理(P/F):     ").append(d.get("pending_or_failed_count")).append('\n');
        sb.append("  死信(DL):        ").append(d.get("dead_letter_count")).append('\n');
        if (d.containsKey("warning")) sb.append("  ⚠  ").append(d.get("warning")).append('\n');
        if (d.containsKey("recent_logs")) {
            sb.append("\n  最近 ").append(((java.util.List<?>) d.get("recent_logs")).size()).append(" 笔日志:\n");
            for (Object o : (java.util.List<?>) d.get("recent_logs")) {
                @SuppressWarnings("unchecked")
                java.util.Map<String, Object> m = (java.util.Map<String, Object>) o;
                sb.append("    · ").append(m.get("transition")).append(" via ").append(m.get("event"))
                        .append(" → ").append(m.get("status")).append(" (重试").append(m.get("retry_count")).append("次)");
                if (m.containsKey("last_error")) sb.append("  err=").append(m.get("last_error"));
                sb.append('\n');
            }
        }
        if (d.containsKey("pending_retry_reason")) {
            sb.append("\n  待重试条目:\n");
            for (java.util.Map.Entry<String, String> e : ((java.util.Map<String, String>) d.get("pending_retry_reason")).entrySet())
                sb.append("    tx=").append(e.getKey()).append(": ").append(e.getValue()).append('\n');
        }
        if (d.containsKey("dead_letter_reason")) {
            sb.append("\n  死信条目:\n");
            for (java.util.Map.Entry<String, String> e : ((java.util.Map<String, String>) d.get("dead_letter_reason")).entrySet())
                sb.append("    tx=").append(e.getKey()).append(": ").append(e.getValue()).append('\n');
        }
        return sb.toString();
    }

    public String renderTimeline(String objectId) {
        StringBuilder sb = new StringBuilder();
        java.util.List<Entry> entries = new java.util.ArrayList<>();
        for (Entry e : logs.values()) if (objectId == null || objectId.equals(e.getObjectId()))
            entries.add(e);
        entries.sort((a, b) -> a.getCreatedAt().compareTo(b.getCreatedAt()));
        if (objectId != null) {
            String bar = "═".repeat(50);
            sb.append("╔").append(bar).append("╗\n")
              .append("║  ").append(objectId).append(" 完整时间线 (").append(entries.size())
              .append(" 笔状态转换)\n╚").append(bar).append("╝\n\n");
        }
        int i = 0;
        for (Entry e : entries) {
            i++;
            sb.append("  ┌─ #").append(i).append(" 事务=").append(shortId(e.getTransactionId()))
                    .append(" 事件=").append(e.getEvent().getDescription()).append('\n');
            sb.append("  │  状态: ").append(e.getFromState().getDescription())
                    .append(" → ").append(e.getToState().getDescription()).append('\n');
            sb.append("  │  终态: ").append(e.getSideEffectStatus().getDescription())
                    .append("  重试次数: ").append(e.getRetryCount()).append('\n');
            if (e.getLastError() != null) {
                String err = e.getLastError();
                sb.append("  │  最后错误: ").append(err.length() > 80 ? err.substring(0, 80) : err).append('\n');
            }
            sb.append("  │\n");
            java.util.List<TimelineEvent> events = new java.util.ArrayList<>(e.getAttemptTimeline());
            events.sort((a, b) -> a.getAt().compareTo(b.getAt()));
            for (int j = 0; j < events.size(); j++) {
                TimelineEvent t = events.get(j);
                String prefix = (j == events.size() - 1) ? "  └─" : "  ├─";
                String ts = t.getAt().toString().substring(11, 23);
                String attempt = t.getAttemptNo() != null ? " [attempt#" + t.getAttemptNo() + "]" : "";
                String detail = t.getDetail() != null ? t.getDetail() : "(无细节)";
                if (detail.length() > 100) detail = detail.substring(0, 100);
                sb.append(prefix).append("[").append(ts).append("] ")
                        .append(t.getType().getDescription()).append(attempt).append(": ").append(detail).append('\n');
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static String shortId(String tx) {
        if (tx == null || tx.length() <= 12) return tx;
        return tx.substring(0, 12) + "…";
    }
}
