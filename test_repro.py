"""
Minimal reproduction of Dagster bug (no dbt required):
  DagsterInvariantViolationError: Cannot access partition_key for a non-partitioned run

Run with: uv run python test_repro.py

Root cause: entity_partitions_def on StepExecutionContext (system.py:968) iterates
ALL specs in an AssetsDefinition and returns the first non-None partitions_def.
When a @multi_asset(can_subset=True) contains both partitioned and non-partitioned
specs, materializing a non-partitioned spec that depends on a partitioned upstream
asset triggers: asset_partitions_subset_for_input -> partition_key_range on a
non-partitioned run.

Conditions required:
  1. A @multi_asset(can_subset=True) has at least one partitioned spec and one
     non-partitioned spec
  2. The non-partitioned spec depends on an external partitioned asset
  3. The external partitioned asset has been materialized at least once
     (so fetch_external_input_asset_version_info finds a prior event)
  4. The non-partitioned spec is materialized without a partition key

This is the exact pattern produced by @dbt_assets with a DagsterDbtTranslator that
assigns partitions_def to some models but not others, where a non-partitioned model
references a partitioned source.
"""

import dagster as dg

MONTHLY = dg.MonthlyPartitionsDefinition(start_date="2024-01-01", end_offset=1)


@dg.asset(partitions_def=MONTHLY)
def partitioned_upstream(context: dg.AssetExecutionContext):
    """External partitioned asset."""
    context.log.info(f"Materializing partition {context.partition_key}")


@dg.multi_asset(
    specs=[
        # Partitioned spec — its mere existence poisons entity_partitions_def
        dg.AssetSpec("partitioned_model", partitions_def=MONTHLY),
        # Non-partitioned spec that depends on the partitioned upstream asset
        dg.AssetSpec("non_partitioned_model", deps=["partitioned_upstream"]),
    ],
    can_subset=True,
)
def my_multi_asset(context: dg.AssetExecutionContext):
    """Multi-asset with mixed partition specs — reproduces the bug."""
    selected = context.selected_asset_keys
    if dg.AssetKey("partitioned_model") in selected:
        yield dg.MaterializeResult(asset_key="partitioned_model")
    if dg.AssetKey("non_partitioned_model") in selected:
        yield dg.MaterializeResult(asset_key="non_partitioned_model")


defs = dg.Definitions(assets=[partitioned_upstream, my_multi_asset])


def main():
    job = defs.get_implicit_global_asset_job_def()

    # Shared instance so step 2 can see step 1's materialization event
    instance = dg.DagsterInstance.ephemeral()

    # Step 1: materialize the partitioned upstream asset
    print("=== Step 1: Materialize partitioned_upstream (partition 2024-01-01) ===")
    result1 = job.execute_in_process(
        asset_selection=[dg.AssetKey("partitioned_upstream")],
        partition_key="2024-01-01",
        instance=instance,
    )
    assert result1.success, "Step 1 failed unexpectedly"
    print("OK\n")

    # Step 2: materialize the non-partitioned spec → triggers the bug
    print("=== Step 2: Materialize non_partitioned_model (no partition key) ===")
    try:
        result2 = job.execute_in_process(
            asset_selection=[dg.AssetKey("non_partitioned_model")],
            instance=instance,
        )
        print(f"No error — run success: {result2.success}")
        print("Bug did NOT reproduce (may be fixed in this Dagster version)")
    except dg.DagsterInvariantViolationError as e:
        print(f"\nBUG REPRODUCED!")
        print(f"  {type(e).__name__}: {e}")
        print(
            "\nThe error occurs in fetch_external_input_asset_version_info because:"
        )
        print(
            "  - entity_partitions_def scans ALL specs and finds the partitioned one"
        )
        print("  - asset_partitions_subset_for_input calls partition_key_range")
        print("  - partition_key_range raises because the run has no partition tags")


if __name__ == "__main__":
    main()
