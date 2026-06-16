import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Java 状态机管理器 v4.1 -- 对齐 Python StateMachineManager
 *   - 多对象统一管理 + 合并日志视图
 *   - per-event 策略注册、持久化、恢复自动生效
 *   - 恢复调度三元统一队列(PENDING + FAILED + 中断)
 *   - 运维入口：时间线写盘 / 报告导出 / 单对象诊断
 */
public class StateMachineManager {

    public enum Mode { CAS, LOCK_RELAXED, LOCK_STRICT }

    private final List<Transition> transitions;
    private final Mode mode;
    private final Map<String, StateMachine> machines = new ConcurrentHashMap<>();
    private final Map<Event, SideEffectHandler> sideEffectRegistry = new ConcurrentHashMap<>();
    private final Map<Event, RetryPolicy> eventPoliciesRegistry = new EnumMap<>(Event.class);
    private final ReentrantLock managerLock = new ReentrantLock();

    public StateMachineManager(List<Transition> transitions, Mode mode) {
        this.transitions = transitions;
        this.mode = mode != null ? mode : Mode.CAS;
    }

    public StateMachineManager(List<Transition> transitions) {
        this(transitions, Mode.CAS);
    }

    // ========= 注册 =========
    public void registerSideEffect(Event event, SideEffectHandler handler) {
        sideEffectRegistry.put(event, handler);
        for (StateMachine sm : machines.values()) sm.registerSideEffect(event, handler);
    }

    public void setRetryPolicy(Event event, RetryPolicy policy) {
        eventPoliciesRegistry.put(event, policy);
        for (StateMachine sm : machines.values()) sm.setRetryPolicy(event, policy);
    }

    public void setDefaultRetryPolicy(RetryPolicy policy) {
        for (StateMachine sm : machines.values()) sm.setDefaultRetryPolicy(policy);
    }

    // ========= 管理 =========
    public StateMachine getOrCreate(String objectId, State initialState) {
        managerLock.lock();
        try {
            if (machines.containsKey(objectId)) return machines.get(objectId);
            StateMachine sm;
            switch (mode) {
                case LOCK_STRICT:
                    sm = new LockStateMachine(objectId, initialState, transitions,
                            LockStateMachine.ConsistencyMode.STRICT); break;
                case LOCK_RELAXED:
                    sm = new LockStateMachine(objectId, initialState, transitions,
                            LockStateMachine.ConsistencyMode.RELAXED); break;
                default:
                    sm = new CasStateMachine(objectId, initialState, transitions);
            }
            for (Map.Entry<Event, SideEffectHandler> e : sideEffectRegistry.entrySet())
                sm.registerSideEffect(e.getKey(), e.getValue());
            for (Map.Entry<Event, RetryPolicy> e : eventPoliciesRegistry.entrySet())
                sm.setRetryPolicy(e.getKey(), e.getValue());
            machines.put(objectId, sm);
            return sm;
        } finally { managerLock.unlock(); }
    }

    public StateMachine getOrCreate(String objectId) { return getOrCreate(objectId, State.PENDING); }

    public StateMachine get(String objectId) { return machines.get(objectId); }

    public List<StateMachine> allMachines() { return new ArrayList<>(machines.values()); }

    // ========= 日志视图 =========
    public TransactionLog buildUnifiedLog() {
        TransactionLog merged = new TransactionLog();
        for (StateMachine sm : machines.values())
            for (TransactionLog.Entry e : sm.getTransactionLog().getAllLogs().values())
                merged.getAllLogs().put(e.getTransactionId(), e);
        return merged;
    }

    public String renderLogs() {
        StringBuilder sb = new StringBuilder();
        sb.append("全局事务日志 (").append(buildUnifiedLog().size()).append(" 条)\n");
        sb.append(String.format("  SUCCESS=%d  FAILED=%d  PENDING=%d  ROLLED_BACK=%d  DEAD=%d%n",
                buildUnifiedLog().countSuccess(),
                buildUnifiedLog().countFailed(),
                buildUnifiedLog().countPending(),
                buildUnifiedLog().countRolledBack(),
                buildUnifiedLog().countDeadLetter()));
        return sb.toString();
    }

    // ========= 恢复调度 =========
    public RecoveryResult runRecovery() {
        return runRecovery(null, null, true, true, false);
    }

    public RecoveryResult runRecovery(Map<Event, RetryPolicy> overrides,
                                      RetryPolicy fallback,
                                      boolean markDeadLetter,
                                      boolean handlePending,
                                      boolean verbose) {
        RecoveryResult merged = new RecoveryResult();
        for (StateMachine sm : machines.values()) {
            RecoveryResult sub = sm.retryFailedSideEffects(fallback, overrides,
                    markDeadLetter, handlePending);
            merged.merge(sub);
        }
        return merged;
    }

    // ========= 运维入口（对应 Python CLI 四个命令） =========

    /** 时间线写盘: export-timeline */
    public String writeTimelineToFile(List<String> objectIds, String path) throws IOException {
        return buildUnifiedLog().writeTimelineToFile(objectIds, path);
    }

    /** 卡单诊断(结构化 dict): diagnose --json */
    public Map<String, Object> diagnose(String objectId, int recentLimit) {
        StateMachine sm = get(objectId);
        State st = sm != null ? sm.getCurrentState() : null;
        Set<Event> ev = sm != null ? sm.getAvailableEvents() : Collections.emptySet();
        return buildUnifiedLog().diagnose(objectId, st, ev, recentLimit);
    }

    /** 卡单诊断(人类可读): diagnose */
    public String renderDiagnosis(String objectId, int recentLimit) {
        StateMachine sm = get(objectId);
        State st = sm != null ? sm.getCurrentState() : null;
        Set<Event> ev = sm != null ? sm.getAvailableEvents() : Collections.emptySet();
        return buildUnifiedLog().renderDiagnosis(objectId, st, ev, recentLimit);
    }

    /** 报告导出 JSON: report -o out.json */
    public String writeRecoveryReport(RecoveryResult result, String path,
                                      Map<String, Object> extra) throws IOException {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("generated_at", Instant.now().toString());
        payload.put("summary", result.toMap());
        if (extra != null) payload.put("extra", new LinkedHashMap<>(extra));
        java.io.File parent = new java.io.File(path).getAbsoluteFile().getParentFile();
        if (parent != null) parent.mkdirs();
        String json = toPrettyJson(payload);
        try (java.io.FileWriter w = new java.io.FileWriter(path, StandardCharsets.UTF_8)) {
            w.write(json);
        }
        return path;
    }

    // ========= 持久化 / 恢复（最小可用实现） =========

    public String persist(String dirPath) throws IOException {
        Files.createDirectories(Paths.get(dirPath));
        List<Map<String, Object>> machineList = new ArrayList<>();
        List<Map<String, Object>> entryList = new ArrayList<>();
        Set<String> doneSet = new HashSet<>();
        for (Map.Entry<String, StateMachine> me : machines.entrySet()) {
            StateMachine sm = me.getValue();
            String modeVal = (sm instanceof LockStateMachine)
                    ? (((LockStateMachine) sm).getConsistencyMode() == LockStateMachine.ConsistencyMode.STRICT
                        ? "LOCK_STRICT" : "LOCK_RELAXED")
                    : "CAS";
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("object_id", me.getKey());
            m.put("current_state", sm.getCurrentState().name());
            m.put("mode", modeVal);
            machineList.add(m);
            for (TransactionLog.Entry e : sm.getTransactionLog().getAllLogs().values()) {
                Map<String, Object> em = new LinkedHashMap<>();
                em.put("object_id", e.getObjectId());
                em.put("transaction_id", e.getTransactionId());
                em.put("from", e.getFromState().name());
                em.put("to", e.getToState().name());
                em.put("event", e.getEvent().name());
                em.put("status", e.getSideEffectStatus().name());
                em.put("retry_count", e.getRetryCount());
                em.put("last_error", e.getLastError());
                entryList.add(em);
            }
            if (sm instanceof CasStateMachine) doneSet.addAll(((CasStateMachine) sm).getIdempotentDone());
            else if (sm instanceof LockStateMachine) doneSet.addAll(((LockStateMachine) sm).getIdempotentDone());
        }

        Map<String, Object> policies = new LinkedHashMap<>();
        for (Map.Entry<Event, RetryPolicy> pe : eventPoliciesRegistry.entrySet()) {
            RetryPolicy p = pe.getValue();
            Map<String, Object> pd = new LinkedHashMap<>();
            pd.put("max_retries", p.getMaxRetries());
            pd.put("base_backoff_ms", p.getBaseBackoffMs());
            pd.put("max_backoff_ms", p.getMaxBackoffMs());
            pd.put("exponential", p.isExponential());
            pd.put("jitter", p.isJitter());
            policies.put(pe.getKey().name(), pd);
        }
        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("machines", machineList);
        snapshot.put("entries", entryList);
        snapshot.put("idempotent_done", new ArrayList<>(doneSet));
        snapshot.put("event_policies", policies);
        snapshot.put("persisted_at", Instant.now().toString());

        String path = Paths.get(dirPath, "state_machines.json").toString();
        try (java.io.FileWriter w = new java.io.FileWriter(path, StandardCharsets.UTF_8)) {
            w.write(toPrettyJson(snapshot));
        }
        return path;
    }

    // ===== 简单 JSON 序列化 (无第三方依赖) =====
    private static String toPrettyJson(Object obj) {
        StringBuilder sb = new StringBuilder();
        writeJson(sb, obj, 0, true);
        return sb.toString();
    }

    private static void writeJson(StringBuilder sb, Object o, int indent, boolean pretty) {
        String ind = pretty ? "  ".repeat(indent) : "";
        String ind1 = pretty ? "  ".repeat(indent + 1) : "";
        String nl = pretty ? "\n" : "";
        if (o == null) sb.append("null");
        else if (o instanceof Number || o instanceof Boolean) sb.append(o);
        else if (o instanceof CharSequence) sb.append('"').append(esc(o.toString())).append('"');
        else if (o instanceof Map) {
            sb.append('{').append(nl);
            boolean first = true;
            for (Object e : ((Map<?, ?>) o).entrySet()) {
                Map.Entry<?, ?> kv = (Map.Entry<?, ?>) e;
                if (!first) sb.append(',').append(nl);
                first = false;
                sb.append(ind1).append('"').append(esc(String.valueOf(kv.getKey()))).append("\": ");
                writeJson(sb, kv.getValue(), indent + 1, pretty);
            }
            if (!first) sb.append(nl).append(ind);
            sb.append('}');
        } else if (o instanceof Iterable) {
            sb.append('[').append(nl);
            boolean first = true;
            for (Object x : (Iterable<?>) o) {
                if (!first) sb.append(',').append(nl);
                first = false;
                sb.append(ind1);
                writeJson(sb, x, indent + 1, pretty);
            }
            if (!first) sb.append(nl).append(ind);
            sb.append(']');
        } else sb.append('"').append(esc(String.valueOf(o))).append('"');
    }

    private static String esc(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    }
}
