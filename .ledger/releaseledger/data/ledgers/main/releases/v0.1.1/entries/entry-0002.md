---
schema_version: 2
object_type: release_entry
versioning:
  schema_version: 1
  revision: 1
entry_id: entry-0002
release_version: v0.1.1
kind: added
summary: Added migration of Archledger config v10 and source schema 4 projects to
  the current layout
status: accepted
audience: null
scopes: []
source_refs:
- git:014cddbd9b4d317d83037c538316b277c4f9e0e43b00285953e2ebf43c72e1c6
paths:
- README.md
- benchmarks/archledger.toml
- docs/PORTING.md
- docs/REMOVAL_GATE.md
- ledgermigrate/benchmark/data/archledger.toml
- ledgermigrate/tools/archledger/context.py
- ledgermigrate/tools/archledger/migrations/__init__.py
- ledgermigrate/tools/archledger/migrations/project_layout_v10.py
- ledgermigrate/tools/archledger/provider.py
- skills/ledgermigrate/SKILL.md
- tests/test_archledger_detection.py
- tests/test_archledger_project_layout_apply.py
- tests/test_archledger_project_layout_plan.py
issues: []
prs: []
sources:
- git:014cddbd9b4d317d83037c538316b277c4f9e0e43b00285953e2ebf43c72e1c6
contributors:
- '@holgern'
breaking: false
internal: false
order: 2
---
Legacy source data is retained. Earlier Archledger formats remain unsupported.
