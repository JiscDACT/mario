# Legacy specification shapes are upgraded at the parsing boundary, with a warning

This is a narrow exception to [ADR 0001](0001-no-migration-shims-in-2-0.md), which forbids compatibility wrappers in 2.0 without a new ADR.

The standard defines a **measure** as an object (`name` required, `aggregation` defaulting to `sum`) and a **constraint** as `item` plus `allowedValues`. Existing configurations and manifests in downstream projects use bare string measures and `allowed_values`. `dataset_specification_from_dict` (and so `_from_json` and the manifest equivalents) upgrades these shapes, and nowhere else does:

- A string measure becomes `Measure(name)`, taking the default aggregation the standard defines. Nothing is invented.
- `allowedValues` is read as `allowed_values`. Mario writes only `allowed_values` (This follows platform ADR 0005: snake_case is canonical, input is tolerant, output is strict)
- Each upgrade is appended to the specification's `warnings` and raised as a `FutureWarning` (not `DeprecationWarning`, which is hidden by default in applications). The message names each upgraded item.
- `strict=True` raises `ValueError` instead. Mario's own tests run with `FutureWarning` as an error, so the library never depends on the legacy path.
- Output is always the canonical form, so a saved specification does not preserve the legacy shape.

## Considered options

- **Reject legacy shapes outright (ADR 0001 as written):** rejected. Every consumer would have to migrate stored specifications before it could adopt 2.0.
- **Upgrade silently:** rejected. It hides non-conformant input, contrary to [ADR 0002](0002-strict-type-enforcement-by-default.md).
- **Each consumer upgrades for itself:** rejected. Every consumer repeats it, with its own defaults.
- **Upgrade in the `measures` setter, or give `Measure` dict-style access:** rejected. It would carry the old dict shape into the new model.

## Consequences

- The `measures` setter is strict and raises `TypeError` for anything but `Measure`, so the legacy shape cannot enter a specification except through parsing.
- The upgrade applies only to parsing. Data API and Metadata API payloads, which send measure names, are unaffected.
- Accepted throughout 2.x; removed in 3.0, when `strict` behaviour becomes the only behaviour.
- Do not add further legacy shapes without extending this ADR.
- Open: the standard's example aggregation `mean` is rejected by `VALID_AGGREGATIONS` (which has `avg`). Conformance with the standard's aggregations is unverified until that is resolved separately.
