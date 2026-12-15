package com.distsys.replicatedlog.common;

/**
 * A secondary's replication delay: a uniform random value in [minMs, maxMs] per message; min == max is a
 * fixed delay (design doc, section 11). Valid by construction: 0 &lt;= minMs &lt;= maxMs.
 */
public record DelayRange(long minMs, long maxMs) {

    public DelayRange {
        if (minMs < 0 || maxMs < minMs) {
            throw new IllegalArgumentException("Delay range must satisfy 0 <= min <= max, got: [" + minMs + ", " + maxMs + "]");
        }
    }

    public static DelayRange fixed(long delayMs) {
        return new DelayRange(delayMs, delayMs);
    }

    public boolean isFixed() {
        return minMs == maxMs;
    }

    @Override
    public String toString() {
        return isFixed() ? minMs + "ms" : minMs + ".." + maxMs + "ms";
    }
}
