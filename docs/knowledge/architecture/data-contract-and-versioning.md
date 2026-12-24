---
type: Reference
title: Data contract, Harp streams, and the three versions
description: How the library reads sessions via contraqctor/aind-behavior-vr-foraging, the three semver versions it tracks and dispatches on, and where each lands in the parquet and NWB outputs.
resource: src/aind_behavior_vr_foraging_packaging/_provenance.py
tags: [architecture, data-contract, contraqctor, harp, semver, versioning, provenance]
timestamp: 2026-09-17T00:00:00Z
---

Processors never touch raw files directly. They read through a **data
contract** and reason about **three distinct versions**.

# The data contract

A session is loaded as a contraqctor (0.7) `Dataset`, obtained from
`aind_behavior_vr_foraging.data_contract.dataset(path)`, which picks the
contract class for the version recorded in the session's task logic file
(`versions`, a `ContractVersions`). Processors are typed against the union of
those classes (`_base.VrForagingDataset`). The dataset lazily exposes a tree of
streams reached by typed attributes (the snake_case of each stream's name);
`.data` loads a stream on first access:

```
dataset
├── metadata              → session, rig, task (raw config, read verbatim
│                            by SessionMetadataProcessor — see session.md)
└── behavior
    ├── software_events   → active_site, active_patch, block, give_reward,
    │                        patch_state_at_reward, wait_reward_outcome, patch_state, ...
    ├── updater_events    → updater_* (also software events)
    ├── harp_behavior     → pwm_start (choice tone), output_set (water)
    ├── harp_olfactometer → end_valve_state (odor)
    ├── harp_treadmill    → sensor_data (encoder), brake_current_set_point (friction)
    ├── harp_lickometer   → lick_state
    ├── harp_sniff_detector → raw_voltage
    └── operation_control → is_stopped
```

Streams a contract version does not declare are reached by name instead
(`software_events["Block"]`, which raises `KeyError`) in the legacy processors.

Harp registers carry a `message_type` column (`"Write"` / `"Event"` / `"Read"`);
processors filter on it. Payload columns are snake_case, and a bit-mask
register is a single integer `value` column: flags are tested with bitwise
operators (`_helper.bit_is_set`) against the register's flag enum from the
session's `device.yml` (`_helper.register_flags`, via the public
`HarpDevice.device_schema` and `device_module`). Software-event payloads live in a `data` column (dicts, often
`pd.json_normalize`d). All streams are indexed by **harp time in seconds**,
and every processor's output frame carries that index under the name
`"timestamp"` — see [continuous-and-event-streams.md](continuous-and-event-streams.md#the-shared-index-convention)
for why that name and not the raw column names some streams arrive with.

# The three versions

`_provenance.py` defines all three in one frozen pydantic model,
`PackagingProvenance`, and that model is the **only** place the key names are
written down. Add or rename a provenance field by editing that file and nothing
else.

| Field | Source | What it means |
|-------|--------|---------------|
| `packaging_version` | `importlib.metadata.version("aind-behavior-vr-foraging-packaging")` | This library's version. |
| `data_contract_version` | `aind_behavior_vr_foraging.__semver__` | Version of the schema library used to interpret the session. |
| `dataset_version` | the session's task logic file, via `versions.infer_version` (else `dataset.version`, the contract's) | The schema version the data was actually recorded with. |

`PackagingProvenance.build(dataset)` constructs one; the two `*_semver`
properties (`dataset_semver`, `data_contract_semver`) parse the strings for
comparison. Both consumers reach it the same way:

- `AbstractProcessor.provenance` — a `cached_property`, so a processor's
  `compute()` and its version checks share one instance.
- `NwbSession.provenance` — `PackagingProvenance.build(dataset).model_dump()`.

Version dispatch reads through it too: `SiteTableProcessor.__init__` warns (does
not raise) when `dataset_semver != data_contract_semver`, and
`_LEGACY_VERSION_CUTOFF` is compared against `dataset_semver` — see
[session.md](session.md).

## Where the versions land in the outputs

Both outputs of a session carry the same three keys under the same names —
guaranteed, because both serialize the same model — so a consumer can compare
them and the integration suite can assert they agree:

| Output | Location | Written by |
|--------|----------|------------|
| Parquet | `df.attrs`, plus the same keys as top-level parquet schema metadata (readable from DuckDB, Polars, R arrow — no pandas needed) | `AbstractProcessor.compute` stamps the attrs; `AbstractProcessor.write_parquet` (see [processor-abstraction.md](processor-abstraction.md)) promotes them |
| NWB | `nwb.was_generated_by`, appended to the entry `create_base_nwb_file` already wrote | `NwbSession._create_nwb_file` |

Parquet additionally carries a `processor` key naming the class that produced
the table.

Reading them back from nwb:

```python
dict(nwb.was_generated_by[:])  # includes aind-nwb-utils' own entry alongside ours
```

Why they live in `was_generated_by`, and the write-once constraint that comes
with it, is covered in [nwb-packaging.md](nwb-packaging.md).

One gap to know about: these keys are **per-session** `df.attrs`, and
[Phase 2 aggregation](batch.md) does not carry *those* onto the flat
experiment-level tables. `session.parquet` is the one aggregate that keeps its
provenance regardless — `SessionMetadata` carries `dataset_version`,
`data_contract_version` and `packaging_version` as ordinary columns rather than
attrs, so they survive `pd.concat` — but every other aggregated table is not
self-describing; see [batch.md](batch.md) for exactly where provenance is and
is not retained.

## PEP 440 → SemVer

`__init__.py::pep440_to_semver` converts the package's PEP 440 version to a
SemVer-compatible string so `semver.Version.parse` accepts it (e.g.
`1.2.3rc2 → 1.2.3-rc2`, `1.2.3.post1 → 1.2.3+post1`). All version comparisons
in the codebase go through `semver`.

## Legacy cutoff

`pipeline._LEGACY_VERSION_CUTOFF = 0.6.0`. Datasets below it use the
`Legacy*` processors. Concretely, `< 0.6.0` datasets differ in odor
specification format, block-stream availability, `PatchStateAtReward`
presence, and `IsStopped`/velocity streams. The integration suite covers a
`0.3.0` legacy dataset explicitly (see
[testing/integration-tests.md](../testing/integration-tests.md)); test code
also normalizes `schema_version` `< 0.4.0` sessions onto the `0.4.0` loader.

# Why this matters

When a new schema version ships, the decision tree is: does existing parsing
still hold? If yes, bump nothing. If no, either branch inside a processor on
`self.dataset_version`, or (for a clean break) add a `Legacy*` variant and
move the cutoff. Keep the cutoff constant in one place.
