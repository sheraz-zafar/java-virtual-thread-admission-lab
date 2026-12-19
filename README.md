# Java Virtual Thread Admission Lab

Virtual threads let a service wait on more requests. They do not increase the number of calls a database, model provider, or upstream API can safely handle. This zero-dependency Java 21 lab puts a timed admission gate in front of a simulated downstream dependency.

Run with JDK 21 or later:

```sh
java AdmissionLab.java
```

Expected output:

```text
peak=2 rejected=32 recovered_after_failure=true interrupt_safe=true
```

Two virtual threads hold the downstream permits. A 32-request burst arrives while both permits are held and gets rejected without reaching the dependency. Latches control ordering so the test does not rely on guessing how long those two calls will take. The remaining checks exercise exception propagation, permit return, and interruption. This is a synthetic correctness demo, not a throughput benchmark.

The admission timeout bounds waiting for a permit, not the operation itself. In production, give the operation its own deadline, bound ingress separately, tune capacity against downstream telemetry, and map saturation to a clear response (e.g., HTTP 503). Don't retry indiscriminately.
