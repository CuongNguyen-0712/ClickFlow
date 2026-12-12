# Failed fresh attempt: delivery errors remain terminal

Run b0b798c857c748d38a4477694941371e failed before Spark started. It acknowledged 97,681/100,000 messages and reported 2,319 asynchronous _UNKNOWN_PARTITION delivery failures. No callback-failed message was re-enqueued. All artifacts are preserved locally at the original e2-b0b798… path.

A Producer-owned enqueue readiness check alone did not establish that every broker had applied fresh topic metadata. The next revision adds an origin-verified two-observation barrier over all advertised brokers before creating the Producer. This is a stronger precondition; the old failure alone does not identify the broker that supplied the earlier metadata regression.

This attempt contributes no rows to the final 24-case matrix. The original failure and worker restoration snapshots remain in the attached JSON; no old result is recast as passed.
