package com.distsys.replicatedlog.harness;

import java.util.function.Supplier;

/**
 * A call's result plus how long the call itself took, so latency asserts time exactly the call
 * (e.g. {@code appendMsg}) and never an awaitUntil around it.
 */
record Timed<T>(T value, long elapsedMs) {

    static <T> Timed<T> call(Supplier<T> call) {
        long start = System.nanoTime();
        T value = call.get();
        return new Timed<>(value, (System.nanoTime() - start) / 1_000_000);
    }
}
