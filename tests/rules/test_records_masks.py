# (c) Crown Copyright GCHQ \n
"""Contract tests for the per-record masks every rule produces (see tests/data/records_masks.yaml).

Both _get_records_passed_mask_pandas and _get_records_evaluated_mask_pandas must return a strict
numpy bool Series (no pd.NA / None / NaN), with the same values regardless of the column dtype.
"""

import pandas as pd

from gchq_data_quality.config import RuleAdapter
from gchq_data_quality.rules.base import BaseRule


def build_rule_from_yaml(rule_inputs: dict) -> BaseRule:
    """Turn the `rule:` block from records_masks.yaml into the matching rule instance."""

    return RuleAdapter.validate_python(rule_inputs)


def prepare_dataframe(rule: BaseRule, df: pd.DataFrame) -> pd.DataFrame:
    """Same preparation steps _evaluate_in_pandas runs before it builds the masks
    (subset + copy, coercion, na_values, filter).

    If _prepare_in_pandas is extracted into BaseRule (as on the audit branch), replace this with
    rule._prepare_in_pandas(df) so the test can't drift from the real pipeline."""

    columns_used = rule._get_columns_used_pandas()
    df = rule._copy_and_subset_dataframe(df, columns_used)
    df = rule._handle_dataframe_coercion(df)
    df = rule._handle_na_values_pandas(df, columns_used, rule.na_values)
    return rule._filter_dataframe(df)


def assert_strict_bool_mask(
    mask: pd.Series, expected: list[bool], mask_name: str
) -> None:
    """Checks the dtype first: comparing a 'boolean' mask containing pd.NA against a list raises
    an ambiguous truth value TypeError, which would hide the real problem."""

    assert (
        mask.dtype == bool
    ), f"{mask_name} mask should be numpy bool, got dtype={mask.dtype}"
    assert mask.tolist() == expected, f"{mask_name} mask values differ"


def test_records_masks(records_masks_case: dict) -> None:
    inputs = records_masks_case["inputs"]
    expected = records_masks_case["expected"]

    rule = build_rule_from_yaml(inputs["rule"])
    # df_dtypes has already been applied to inputs["df"] by load_yaml_test_data in conftest.py
    prepared_df = prepare_dataframe(rule, inputs["df"])

    assert_strict_bool_mask(
        rule._get_records_evaluated_mask_pandas(prepared_df),
        expected["records_evaluated_mask"],
        "evaluated",
    )
    assert_strict_bool_mask(
        rule._get_records_passed_mask_pandas(prepared_df),
        expected["records_passed_mask"],
        "passed",
    )
