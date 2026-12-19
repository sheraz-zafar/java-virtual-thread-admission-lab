import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Limits concurrent access to a slow downstream resource, even with virtual threads. */
class AdmissionLab {
    static final class Admission {
        private final Semaphore capacity;
        Admission(int maximum) {
            if (maximum < 1) throw new IllegalArgumentException("maximum must be positive");
            capacity = new Semaphore(maximum, true);
        }

        <T> T call(Duration wait, Callable<T> operation) throws Exception {
            if (wait.isNegative()) throw new IllegalArgumentException("negative wait");
            if (!capacity.tryAcquire(wait.toNanos(), TimeUnit.NANOSECONDS))
                throw new RejectedExecutionException("downstream saturated");
            try {
                return operation.call();
            } finally {
                capacity.release();
            }
        }
    }

    static void check(boolean result, String message) {
        if (!result) throw new AssertionError(message);
    }

    static void await(CountDownLatch latch) throws InterruptedException {
        check(latch.await(5, TimeUnit.SECONDS), "latch timed out");
    }

    public static void main(String[] args) throws Exception {
        var admission = new Admission(2);
        var entered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var inFlight = new AtomicInteger();
        var peak = new AtomicInteger();
        var rejected = new AtomicInteger();
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var holders = new ArrayList<Future<Integer>>();
            for (int i = 0; i < 2; i++) {
                holders.add(workers.submit(() -> admission.call(Duration.ZERO, () -> {
                    peak.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                    entered.countDown();
                    try {
                        await(release);
                        return 1;
                    } finally {
                        inFlight.decrementAndGet();
                    }
                })));
            }
            try {
                await(entered);
                var burst = new ArrayList<Future<?>>();
                for (int i = 0; i < 32; i++) {
                    burst.add(workers.submit(() -> {
                        try {
                            admission.call(Duration.ofMillis(10), () -> {
                                throw new AssertionError("rejected work reached downstream");
                            });
                        } catch (RejectedExecutionException expected) {
                            rejected.incrementAndGet();
                        } catch (Exception unexpected) {
                            throw new AssertionError(unexpected);
                        }
                    }));
                }
                for (var result : burst) result.get(5, TimeUnit.SECONDS);
                check(peak.get() == 2, "capacity was not fully used");
                check(rejected.get() == 32, "burst should be rejected while saturated");
            } finally {
                release.countDown();
            }
            for (var holder : holders) check(holder.get(5, TimeUnit.SECONDS) == 1, "lost success");
        }

        var single = new Admission(1);
        var failure = new IllegalStateException("simulated downstream failure");
        try {
            single.call(Duration.ZERO, () -> { throw failure; });
            throw new AssertionError("failure was swallowed");
        } catch (IllegalStateException actual) {
            check(actual == failure, "failure was replaced");
        }
        check(single.call(Duration.ZERO, () -> 42) == 42, "permit leaked after error");

        var alreadyRan = new AtomicInteger();
        Thread.currentThread().interrupt();
        try {
            single.call(Duration.ZERO, alreadyRan::incrementAndGet);
            throw new AssertionError("interrupt not propagated");
        } catch (InterruptedException expected) {
            check(alreadyRan.get() == 0, "interrupted call reached downstream");
        }
        check(single.call(Duration.ZERO, () -> 43) == 43, "interrupt impaired capacity");

        System.out.printf("peak=%d rejected=%d recovered_after_failure=true interrupt_safe=true%n",
                peak.get(), rejected.get());
    }
}
