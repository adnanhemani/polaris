### Changes

- The OpenLineage ingest endpoints now enforce authorization; previously they authenticated the
  caller but performed no privilege checks. Output datasets require `TABLE_INGEST_LINEAGE` or
  `VIEW_INGEST_LINEAGE`, or `TABLE_INGEST_LINEAGE` on the parent namespace when the output table
  does not exist yet, and input datasets require `TABLE_READ_PROPERTIES` or `VIEW_READ_PROPERTIES`.
  An event that names an existing table or view the caller lacks the required privilege on is
  rejected: the single-event endpoint returns `403 Forbidden`, and the batch endpoint reports the
  event as failed. Datasets naming a table that does not exist are left out of the event, and their
  number is reported in `summary.omitted` for batches and in the `Polaris-Lineage-Omitted` header for
  single events. Principals that sent lineage before this change need these grants to keep
  recording it.
