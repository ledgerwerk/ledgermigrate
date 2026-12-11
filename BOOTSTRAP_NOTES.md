# Bootstrap notes

This archive was designed against reconstructed snapshots of Ledgercore,
Taskledger, Releaseledger and Archledger.

Important observed boundaries:

- all three product projects already use VCS-derived dynamic versions with
  `setuptools_scm`;
- Taskledger's current `TASKLEDGER_STORAGE_LAYOUT_VERSION` is 7 and its doctor
  still tells old layouts to run `taskledger migrate apply --backup`;
- Releaseledger current record schema is 2 and config version is 2;
- Archledger current source schema is 4 and rendered canonical config version is
  12;
- both Releaseledger and Archledger current canonical Ledgercore bindings use
  layout version 3;
- the current source migration footprint is large enough to justify extraction:
  about 11.5k migration-focused lines in Taskledger, 7.4k in Releaseledger and
  3.8k in Archledger (approximate counts from the supplied snapshots).

The bootstrap provider graphs are intentionally incomplete. They are a work
queue, not a claim that every historical format has already been modeled.
Historical tag benchmarks must refine the graph before v1.
