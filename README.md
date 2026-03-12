# DagsterInvariantViolationError: Cannot access partition_key for a non-partitioned run

## Summary

Materializing a **non-partitioned** asset spec inside a `@multi_asset(can_subset=True)` raises `DagsterInvariantViolationError` when:

1. The same multi-asset contains at least one **partitioned** spec
2. The non-partitioned spec depends on an external partitioned asset
3. The external partitioned asset has been materialized at least once

This is the exact pattern produced by `@dbt_assets` with a `DagsterDbtTranslator` that assigns `partitions_def` to some models but not others, where a non-partitioned model references a partitioned source.

## Versions affected

| Version         | Status |
|-----------------|--------|
| 1.12.9 – 1.12.13 | OK |
| **1.12.14**     | **Regression introduced** |
| 1.12.15 – 1.12.19 | Bug present |

## Reproduction

```bash
uv sync && uv run python test_repro.py
```

`test_repro.py` is a self-contained ~90-line script. Only dependency is `dagster`.

### Expected behavior

Materializing `non_partitioned_model` should succeed — it has no partitions_def and the run has no partition key.

### Actual behavior

```
dagster._core.errors.DagsterInvariantViolationError: Cannot access partition_key for a non-partitioned run
```

## Stack trace

```
execute_step.py:460  core_dagster_event_sequence_for_step
    step_context.fetch_external_input_asset_version_info()
system.py:928         fetch_external_input_asset_version_info
    return self._data_version_cache.fetch_external_input_asset_version_info()
data_version_cache.py:92  fetch_external_input_asset_version_info
    self._fetch_input_asset_version_info(all_dep_keys)
data_version_cache.py:112 _fetch_input_asset_version_info
    subset = self._context.asset_partitions_subset_for_input(...)
system.py:1091        asset_partitions_subset_for_input
    partitions_def, self.partition_key_range        <-- raises here
system.py:1017        partition_key_range
    raise DagsterInvariantViolationError("Cannot access partition_key for a non-partitioned run")
```

## Root cause

`StepExecutionContext.entity_partitions_def` (`system.py:968`) iterates **all** specs in the `AssetsDefinition` and returns the first non-None `partitions_def` — regardless of which spec is actually being executed:

```python
@cached_property
def entity_partitions_def(self) -> PartitionsDefinition | None:
    if self.assets_def is not None:
        for spec in self.assets_def.specs:        # <-- iterates ALL specs
            if spec.partitions_def is not None:
                return spec.partitions_def         # <-- returns first match
    return None
```

Downstream, `asset_partitions_subset_for_input` uses this value to decide whether to call `self.partition_key_range`, which raises because the run was launched without partition tags.

The call chain is:

1. `core_dagster_event_sequence_for_step` calls `fetch_external_input_asset_version_info()` for SDA steps
2. `_fetch_input_asset_version_info` checks `has_asset_partitions_for_input(input_name)` — returns `True` because the **upstream** asset is partitioned
3. `asset_partitions_subset_for_input` reads `self.entity_partitions_def` — returns non-None because a **sibling spec** in the same multi-asset is partitioned
4. Since `entity_partitions_def` is not None, it calls `self.partition_key_range`
5. `partition_key_range` checks `self.has_partitions` (based on **run tags**, not asset definitions) — returns `False` — raises

### Why it's intermittent

The error only fires when `_fetch_input_asset_version_info` finds a prior materialization event for the upstream partitioned asset. On a fresh instance with no event history, the code short-circuits at `event is None` and never reaches the buggy path. This makes the bug appear intermittent — it only manifests after the upstream asset has been materialized at least once.

## Minimal reproducing code

```python
import dagster as dg

MONTHLY = dg.MonthlyPartitionsDefinition(start_date="2024-01-01", end_offset=1)

@dg.asset(partitions_def=MONTHLY)
def partitioned_upstream(context: dg.AssetExecutionContext):
    pass

@dg.multi_asset(
    specs=[
        dg.AssetSpec("partitioned_model", partitions_def=MONTHLY),
        dg.AssetSpec("non_partitioned_model", deps=["partitioned_upstream"]),
    ],
    can_subset=True,
)
def my_multi_asset(context: dg.AssetExecutionContext):
    for key in context.selected_asset_keys:
        yield dg.MaterializeResult(asset_key=key)

defs = dg.Definitions(assets=[partitioned_upstream, my_multi_asset])
job = defs.get_implicit_global_asset_job_def()
instance = dg.DagsterInstance.ephemeral()

# Must materialize upstream first so the event log has a record
job.execute_in_process(
    asset_selection=[dg.AssetKey("partitioned_upstream")],
    partition_key="2024-01-01",
    instance=instance,
)

# This raises DagsterInvariantViolationError
job.execute_in_process(
    asset_selection=[dg.AssetKey("non_partitioned_model")],
    instance=instance,
)
```
