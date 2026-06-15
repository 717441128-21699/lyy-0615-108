/**
 * 时间线事件类型 -- 对应 v4 attemptTimeline 下的每一个节点
 * 取值严格对齐 Python TimelineEventType
 */
public enum TimelineEventType {
    TRANSITION("状态转换"),
    RESTORED("恢复接管"),
    START_ATTEMPT("开始尝试"),
    BACKOFF_WAIT("退避等待"),
    SUCCESS_RESULT("执行成功"),
    FAILED_RESULT("执行失败"),
    ROLLED_BACK_RESULT("已回滚"),
    DEAD_LETTER_RESULT("达到死信");

    private final String description;

    TimelineEventType(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }
}
