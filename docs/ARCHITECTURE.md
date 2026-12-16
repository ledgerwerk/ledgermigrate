# Architecture

## Boundary

`ledgermigrate` is a standalone compatibility product. The three ledger tools
own only their **current** schema and doctor. `ledgermigrate` owns knowledge of
historical formats and the transformations that reach current schemas.

```text
historical project
      |
      v
ledgermigrate provider
  detect -> plan -> backup -> apply steps -> local verify -> receipt
      |
      v
current canonical project
      |
      v
current TOOL doctor
```

The product doctor is outside the migration engine on purpose: migration must
produce data accepted by the current product, not by a copied validator frozen
inside the migration package.

## One wheel, built-in providers

Providers are Python subpackages inside `ledgermigrate/tools/`. There is no
entry-point plugin ecosystem and no second distribution to install.

## Migration graph

A provider exposes exact format IDs and explicit directed steps. Planning finds
a deterministic route from detected source format to the provider's current
format. The plan includes every step and is hashed with its source fingerprint.

A migration implementation should be small and format-specific. Shared
transaction/fingerprint/receipt behavior belongs in the engine.

## Dynamic versioning

The package uses `setuptools_scm` and git tags. `_version.py` is generated, not
maintained. A `0.0.0` fallback exists only so this bootstrap zip installs before
its first git commit.

## Data ownership

## Receipts and lifecycle

Migration and cleanup are separate operations. Releaseledger migration copies durable legacy data into canonical config-2, Ledgercore layout-3, record-schema-2 storage, records conservation and binding evidence, and retains the old source. Failed schema-2 journal inspection and reconciliation use a provider-owned plan and receipt, without rewriting the original journal bytes. Removing retained sources requires a separate content-bound plan, current product doctor success, exact plan-ID confirmation, verified backups, and a prepared/applied cleanup receipt so interrupted cleanup can resume safely.

Provider-local verification is not a substitute for the owning tool's doctor. Historical migration support is not considered release-ready until tagged producers have been benchmarked and validated by the current product.
