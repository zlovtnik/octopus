@processor-sync-scan-ingestion @processor-sync-job-planner @processor-sync-backlog-recovery @processor-sync-load-dispatch @processor-sync-load-consumer @processor-sync-result-consumer @processor-sync-outbox-publisher
Feature: Sync processor contracts

  Broker access alone does not authorize PostgreSQL loads or batch outcomes.
  The load consumer requires an exact durable coordinator dispatch, and the
  result consumer requires its recorded durable outcome for the current dispatch.
  Unknown, altered and stale messages are parked without applying effects.
  Successful results complete the matching ingestion event only after its job
  and all batches succeed. Backlog recovery repairs historical batched events
  in bounded, checkpointed pages without changing search documents or vectors.
  Scan ingestion accepts every event stream; typed load configuration controls
  downstream jobs and never serves as an intake allowlist. Raw events and broker
  evidence are durable before offsets commit, including unknown event types.
  An absent broker key remains absent in evidence. Tombstones reach the
  locked consumer's invalid-record handling.
  Proxy loads preserve the first payload for an event ID and durably mark
  conflicting payloads and their correlations. Exact replays preserve any marker
  without incrementing blocked-host rollups or advancing the source revision.

  Scenario Outline: An Octopus sync processor has its declared durable contract
    Given processor "<processor>" belongs to "sync"
    Then the processor is owned by Octopus
    And the processor declares "<input>" as an input

    Examples:
      | processor                | input               |
      | sync-scan-ingestion      | sync.scan.request   |
      | sync-job-planner         | sync_events         |
      | sync-backlog-recovery    | expired sync leases |
      | sync-load-dispatch       | sync_batches        |
      | sync-load-consumer       | sync.oracle.load    |
      | sync-result-consumer     | sync.oracle.result  |
      | sync-outbox-publisher    | outbox_events       |
