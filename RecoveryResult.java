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
}
