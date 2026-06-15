/**
 * 重试策略 -- 对齐 Python v4 RetryPolicy
 * 支持：最大重试次数、基础退避、最大退避、指数/线性、jitter
 */
public class RetryPolicy {
    private final int maxRetries;
    private final long baseBackoffMs;
    private final long maxBackoffMs;
    private final boolean exponential;
    private final boolean jitter;

    public RetryPolicy(int maxRetries, long baseBackoffMs, long maxBackoffMs,
                       boolean exponential, boolean jitter) {
        this.maxRetries = Math.max(0, maxRetries);
        this.baseBackoffMs = Math.max(0, baseBackoffMs);
        this.maxBackoffMs = Math.max(this.baseBackoffMs, maxBackoffMs);
        this.exponential = exponential;
        this.jitter = jitter;
    }

    public RetryPolicy(int maxRetries) {
        this(maxRetries, 100L, 10_000L, true, false);
    }

    public static RetryPolicy linear(int maxRetries, long stepMs, long capMs) {
        return new RetryPolicy(maxRetries, stepMs, capMs, false, false);
    }

    public static RetryPolicy exponential(int maxRetries, long baseMs, long capMs) {
        return new RetryPolicy(maxRetries, baseMs, capMs, true, false);
    }

    public int getMaxRetries() { return maxRetries; }
    public long getBaseBackoffMs() { return baseBackoffMs; }
    public long getMaxBackoffMs() { return maxBackoffMs; }
    public boolean isExponential() { return exponential; }
    public boolean isJitter() { return jitter; }

    /**
     * 计算第 attemptNo 次尝试前的退避毫秒数
     *   attemptNo = 2 表示"已经失败 1 次，准备第 2 次尝试"
     * 对齐 Python: backoff_for(attempt) in seconds * 1000
     */
    public long backoffForAttempt(int attemptNo) {
        // attemptNo=1 是首次，不需要退避
        if (attemptNo <= 1) return 0L;
        // attemptNo = retryCount + 1，已经失败 attemptNo-1 次
        int failures = attemptNo - 1;
        long raw;
        if (exponential) {
            raw = baseBackoffMs * (1L << Math.min(failures - 1, 30));
        } else {
            raw = baseBackoffMs * failures;
        }
        long capped = Math.min(raw, maxBackoffMs);
        if (jitter) {
            // Full jitter: 0 ~ capped
            return (long) (Math.random() * (capped + 1));
        }
        return capped;
    }
}
