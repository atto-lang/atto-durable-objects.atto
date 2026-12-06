# Journal integrity

Normative proposed security gates; not implementation evidence.

Scope dedup by tenant, actor incarnation and command ID; reject same ID with different payload hash. Retain dedup records for declared retry horizon; expired retries fail closed. Authenticate checkpoint manifests, bind actor identity and commit index, limit decompression and replay; never replay external side effects.

Acceptance: executable positive and negative controls, exact-head CI, no unsupported capability reported as pass.
