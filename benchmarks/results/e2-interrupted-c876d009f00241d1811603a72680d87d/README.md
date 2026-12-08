# Interrupted E2 attempt: preserved, excluded from final matrix

Run c876d009f00241d1811603a72680d87d completed10 verified cases before p12-w1-r2 failed at synchronous Producer enqueue with local _UNKNOWN_TOPIC(-188). No Spark probe started for the failed case. Original result and run summary are retained here.

AdminClient readiness was insufficient for a newly constructed Producer cache. Fix563dc67 adds Producer-owned readiness and narrowly bounded retry only for a synchronous nonfatal/not-queued unknown-topic rejection; delivery/authentication/fatal errors remain failures.

After the multi-hour interruption the final matrix starts afresh: no accepted rows from this attempt enter its averages. All raw logs, cohort manifests and successful-case results are retained unchanged in the current chat's work/bigdata-e2-original-c876d009f00241d1811603a72680d87d folder. raw-artifact-index.json records every original file digest before relocation.
