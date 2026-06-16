import java.util.HashMap;
import java.util.Map;

/**
 * 恢复调度统计结果 -- 对齐 Python v4 RecoveryResult
 */
public class RecoveryResult {
    public int takenOver;
    public int success;
    public int deadLetter;
    public int failedAfterRecovery;
    public int stillPending;

    /** 按 objectId 拆分子统计: {objectId -> {"success" / "dead_letter" / "failed"} */
    public final Map<String, Map<String, Integer>> perObject = new HashMap<>();
    /** 按 event.value 拆分子统计: {event -> {"success" / "dead_letter" / "failed" / "calls"}} */
    public final Map<String, Map<String, Integer>> perEvent = new HashMap<>();

    public RecoveryResult merge(RecoveryResult other) {
        if (other == null) return this;
        this.takenOver += other.takenOver;
        this.success += other.success;
        this.deadLetter += other.deadLetter;
        this.failedAfterRecovery += other.failedAfterRecovery;
        this.stillPending += other.stillPending;
        for (Map.Entry<String, Map<String, Integer>> e : other.perObject.entrySet()) {
            this.perObject.computeIfAbsent(e.getKey(), k -> new HashMap<>());
            for (Map.Entry<String, Integer> kv : e.getValue().entrySet()) {
                this.perObject.get(e.getKey()).merge(kv.getKey(), kv.getValue(), Integer::sum);
            }
        }
        for (Map.Entry<String, Map<String, Integer>> e : other.perEvent.entrySet()) {
            this.perEvent.computeIfAbsent(e.getKey(), k -> new HashMap<>());
            for (Map.Entry<String, Integer> kv : e.getValue().entrySet()) {
                this.perEvent.get(e.getKey()).merge(kv.getKey(), kv.getValue(), Integer::sum);
            }
        }
        return this;
    }

    private String padL(String s, int n) {
        StringBuilder sb = new StringBuilder(s);
        while (sb.length() < n) sb.append(' ');
        return sb.toString();
    }

    public String summary() {
        StringBuilder sb = new StringBuilder();
        String sep = "══════════════ 恢复调度统计 ══════════════\n";
        sb.append(sep);
        sb.append("  接管总数:       ").append(takenOver).append('\n');
        sb.append("  重试成功:       ").append(success).append('\n');
        sb.append("  达到死信:       ").append(deadLetter).append('\n');
        sb.append("  本次仍失败:     ").append(failedAfterRecovery).append('\n');
        sb.append("  剩余待执行:     ").append(stillPending).append('\n');
        if (!perObject.isEmpty()) {
            sb.append("\n  按对象拆分:\n");
            for (Map.Entry<String, Map<String, Integer>> e : perObject.entrySet()) {
                Map<String, Integer> d = e.getValue();
                sb.append("    ").append(padL(e.getKey() + ":", 8))
                  .append(" 成功=").append(d.getOrDefault("success", 0))
                  .append(" 死信=").append(d.getOrDefault("dead_letter", 0))
                  .append(" 失败=").append(d.getOrDefault("failed", 0))
                  .append('\n');
            }
        }
        if (!perEvent.isEmpty()) {
            sb.append("\n  按事件拆分:\n");
            for (Map.Entry<String, Map<String, Integer>> e : perEvent.entrySet()) {
                Map<String, Integer> d = e.getValue();
                sb.append("    ").append(padL(e.getKey() + ":", 6))
                  .append(" 成功=").append(d.getOrDefault("success", 0))
                  .append(" 死信=").append(d.getOrDefault("dead_letter", 0))
                  .append(" 失败=").append(d.getOrDefault("failed", 0))
                  .append(" 调用次数=").append(d.getOrDefault("calls", 0))
                  .append('\n');
            }
        }
        sb.append("═════════════════════════════════════════\n");
        return sb.toString();
    }

    // v4.1 结构化导出 (对应 Python RecoveryResult.to_dict/to_json)
    public java.util.Map<String, Object> toMap() {
        java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("taken_over", takenOver);
        m.put("success", success);
        m.put("dead_letter", deadLetter);
        m.put("failed_after_recovery", failedAfterRecovery);
        m.put("still_pending", stillPending);
        m.put("per_object", new java.util.LinkedHashMap<>(perObject));
        m.put("per_event", new java.util.LinkedHashMap<>(perEvent));
        return m;
    }

    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{\n");
        sb.append("  \"taken_over\": ").append(takenOver).append(",\n");
        sb.append("  \"success\": ").append(success).append(",\n");
        sb.append("  \"dead_letter\": ").append(deadLetter).append(",\n");
        sb.append("  \"failed_after_recovery\": ").append(failedAfterRecovery).append(",\n");
        sb.append("  \"still_pending\": ").append(stillPending).append(",\n");
        sb.append("  \"per_object\": ").append(mapToJson(perObject)).append(",\n");
        sb.append("  \"per_event\": ").append(mapToJson(perEvent)).append("\n");
        sb.append("}");
        return sb.toString();
    }

    private static String mapToJson(Map<String, Map<String, Integer>> outer) {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        boolean first = true;
        for (Map.Entry<String, Map<String, Integer>> e : outer.entrySet()) {
            if (!first) sb.append(", ");
            first = false;
            sb.append("\n    \"").append(esc(e.getKey())).append("\": {");
            boolean f2 = true;
            for (Map.Entry<String, Integer> inner : e.getValue().entrySet()) {
                if (!f2) sb.append(", ");
                f2 = false;
                sb.append("\"").append(esc(inner.getKey())).append("\": ")
                  .append(inner.getValue());
            }
            sb.append("}");
        }
        if (!first) sb.append("\n  ");
        sb.append("}");
        return sb.toString();
    }

    private static String esc(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
