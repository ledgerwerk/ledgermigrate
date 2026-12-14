# Bug report: reviewed canonical task selection cannot resolve divergent layout-6 bundles

## Summary

A reviewed Taskledger layout-6 attribution map can select the canonical UUID for duplicate task identities, but migration still blocks when the duplicate task bundles differ. There is no supported way to select one bundle for active layout 7 while preserving the other complete source bundle only in the retained layout-6 provenance.

This prevents migration even after the operator has explicitly reviewed and selected the canonical identity. It also leaves no safe path for projects where duplicated task histories diverged across ledger namespaces.

## Affected migration

- Source: `taskledger:layout-6`
- Target: `taskledger:layout-7`
- Relevant implementation: `ledgermigrate/tools/taskledger/migrations/layout6_primary.py`, `layout6_attribution.py`, and `layout6_apply.py`
- Existing regression: `test_reviewed_task_identity_merge_keeps_divergent_bundles_blocked` in `tests/test_taskledger_layout6_plan.py`

## Reproduction

1. Inspect and plan a layout-6 Taskledger project that has duplicate task IDs across namespaces.
2. Generate an attribution template with `ledgermigrate attribution-template`.
3. Fill each `task_identity_groups[].canonical_task_uuid` with the operator-reviewed canonical UUID.
4. Replan with the reviewed map:

   ```bash
   ledgermigrate plan \
     --tool taskledger \
     --project /path/to/project \
     --input-file attribution_map=/tmp/taskledger-attribution.yaml \
     --output /tmp/taskledger-migration.json
   ```

5. Apply is unavailable because the plan still contains `divergent_task_uuid`.

In the observed project, reviewing the nine identity groups and selecting their `main` UUIDs removed 466 `duplicate_event_id` blockers. The plan then had one remaining `divergent_task_uuid` blocker for `task-0006`, listing 40 differing files across its task record, runs, checks, todos, and change records.

For `task-0006`, both candidates have the same legacy ID, slug, and title:

- `main`: `00dc6acf-ac06-75cd-8379-57a4ec73c5f1`, status `cancelled`
- `feature-ledgercore-0-2-compatibility`: `00dc6acf-ac06-7562-989d-7d038abfccc0`, status `done`, with 18 change records and validation evidence

The operator explicitly selected the `main` UUID as canonical and requested that the main record take precedence.

## Actual behavior

The reviewed UUID map resolves event ownership, but task-bundle reconciliation still blocks on any content difference between duplicate task records. The plan does not offer a reviewed decision to use the selected bundle in layout 7 while retaining the non-selected bundle unchanged in the original layout-6 namespace.

The existing test suite explicitly asserts that this case remains blocked, so the current behavior is not just missing coverage. The migration contract needs a safe, explicit resolution for this operator-approved case.

## Expected behavior

Support an explicit, source-fingerprint-bound decision to select one task bundle as canonical for layout 7 and retain every non-selected source bundle byte-for-byte in the layout-6 provenance. Do not merge divergent fields automatically and do not infer a winner.

The migration receipt should record the selected UUID, non-selected UUIDs, source namespaces, bundle fingerprints, and the reviewed decision. If the non-selected bundle cannot be retained as provenance, the plan must continue to block.

## Acceptance criteria

- An unreviewed duplicate identity or divergent bundle remains a blocker.
- The attribution template can record an explicit canonical-bundle decision, not only a UUID alias mapping.
- Replanning with a valid decision and unchanged source fingerprint permits migration when all non-selected bundles remain preserved in layout-6 provenance.
- The layout-7 active task uses the selected canonical bundle, and event references resolve to its UUID.
- Apply creates and verifies the configured backup before mutation, preserves original source bundle bytes, and records the reviewed decision in a durable receipt.
- A stale source fingerprint rejects the reviewed decision or plan.
- The current Taskledger doctor reports a healthy layout-7 project after apply.
- Tests cover the reviewed preservation path while retaining blockers for ambiguity, stale decisions, and unsupported conflicts.
