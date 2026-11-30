# axon-scan-reducer

`Reducer` validates result identities and payloads, rejects failures, deduplicates matching successful deliveries, detects missing and conflicting tasks, and can merge partial collectors. `GroupReducer` merges aggregate states with checked arithmetic, canonical keys and a group limit; `finalize_aggregates` produces Arrow SQL types using an input schema. `concatenate_rows` decodes row streams under an IPC byte limit. A caller must propagate any error and only finalize after all planned tasks are accounted for.
