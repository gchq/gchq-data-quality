# (c) Crown Copyright GCHQ \n
"""
Utility functions for pandas-based data quality rule logic.

This module provides helpers for null/NA value handling, evaluating expressions and
column discovery.

Note:
    These utilities are generally called from within rule classes (e.g., Rule.evaluate(df)).
    End users should not call them directly.
"""

import re
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

from gchq_data_quality.errors import DQFunctionError


def adjust_records_passed(records_passed: int, records_evaluated: int) -> int | None:
    """Adjusted records_passed to be None if records_evaluated is 0. This is by definition.

    Args:
        records_passed (int): Records that pass from a separate function (always an int)
        records_evaluated (int): Number of records the rule has run against.

    Returns:
        int | None: The new records_passed value
    """

    if records_evaluated == 0:
        return None
    else:
        return records_passed


def calculate_pass_rate(records_passed: int, records_evaluated: int) -> float | None:
    """
    Safely divide the number of passing records by the total checked records.
    Returns None if records_checked is 0.

    Args:
        passing_records: The number of records passing the rule.
        records_checked: The total number of records checked.

    Returns:
        float: The data quality measure, between 0 and 1.
    """
    if records_evaluated > 0:
        return records_passed / records_evaluated
    return None


def ensure_columns_exist_pandas(df: pd.DataFrame, columns: list[str]) -> None:
    """Raise a ValueError if any requested fields are not present in the Pandas DataFrame columns.

    Args:
        df (pd.DataFrame): The input dataframe.
        columns (list[str]): List of column names to ensure presence.

    Raises:
        ValueError: If any requested column is not in the DataFrame.
    """
    missing = [col for col in columns if col not in df.columns]
    if missing:
        raise ValueError(
            f"Field(s) {missing} not found in DataFrame columns: {df.columns.tolist()}"
        )


def replace_na_values_pandas(
    df: pd.DataFrame,
    columns: list[str],
    na_values: str | int | float | list[Any],
) -> pd.DataFrame:
    """Replace specified values with pd.NA for nullable pandas dtypes.

    Args:
        df (pd.DataFrame): Input dataframe.
        columns (list): List of columns in the dataframe to check.
        na_values (str | int | float | list[Any]): Value or list of values to treat as missing.

    Returns:
        pd.DataFrame: A copy of the input dataframe where the specified values are replaced by pd.NA.
    """
    if not isinstance(na_values, list):
        na_values = [na_values]
    # Always treat None and np.nan as NA, no matter what
    na_values = na_values + [None, np.nan]

    df[columns] = df[columns].replace(na_values, pd.NA)
    return df


def get_records_failed_ids(
    df: pd.DataFrame, failed_mask: pd.Series | np.ndarray | list, max_samples: int = 10
) -> list[int | str | datetime]:
    """Return the row indices of invalid records according to a boolean mask of valid records.

    Args:
        df (pd.DataFrame): The dataframe to check.
        failed_mask (pd.Series | np.ndarray | list): Boolean mask, True meaning record failed and can be exported as a sampe.
        max_samples (int): Maximum number of indices to return.

    Returns:
        list[int]: List of row indices for invalid records, up to max_samples.

    Raises:
        ValueError: If length of mask does not match length of dataframe.
        TypeError: If mask is not a recognised type.
    """

    if isinstance(failed_mask, list):
        failed_mask = np.array(failed_mask)

    if isinstance(failed_mask, np.ndarray):
        failed_mask = pd.Series(failed_mask, index=df.index)
    elif isinstance(failed_mask, pd.Series):
        # Ensure the mask has the same index as the DataFrame
        failed_mask = failed_mask.reindex(df.index)

    # Ensure mask is boolean
    failed_mask = failed_mask.astype(bool)

    # Get invalid index positions
    failed_ids = df.index[failed_mask]

    if len(failed_ids) > 0:
        # Return a list of invalid rows
        return list(failed_ids[:max_samples])
    return []


_BOOL_EXPRESSION_HELP = (
    "The expression must return True / False for every row, e.g. `x` > 3, `x` == `y`, `x`.isna(). "
    "For string methods on a column containing nulls, pass na=False, e.g. `col`.str.contains('abc', na=False). "
    "Avoid .astype('bool'): a null stored as NaN becomes True."
)


def _is_object_series_of_bools(series: pd.Series) -> bool:
    """True if an object dtype Series only holds bools or nulls, e.g.
    [True, None, False]"""

    non_null = series.dropna()
    return bool(non_null.map(lambda v: isinstance(v, (bool | np.bool_))).all())


def evaluate_bool_expression(df: pd.DataFrame, expression: str) -> pd.Series:
    """Evaluate a boolean expression on a DataFrame, returning a strict bool Series.

    Nulls in the result (pd.NA from nullable comparisons such as Int64 > 3, or None / NaN from
    string methods on object columns) mean 'unknown' and are returned as False, matching
    numpy NaN comparison semantics. This happens only after the result is validated as boolean,
    so a non-boolean expression (e.g. `x`.mean(), `x` + 1) is still rejected rather than coerced.

    Args:
        df (pd.DataFrame): The input DataFrame.
        expression (str): Boolean expression to evaluate (e.g. '`a` > 3 & `b` == "higher than 3"').

    Returns:
        pd.Series: A pandas Series of numpy bool dtype, aligned to df.index, with no nulls.

    Raises:
        DQFunctionError: If the expression fails to execute, or does not evaluate to a boolean Series.
    """
    try:
        result = df.eval(expression)
    except Exception as e:
        raise DQFunctionError(f"Error evaluating expression '{expression}': {e}") from e

    if not isinstance(result, pd.Series):
        raise DQFunctionError(
            f"Expression '{expression}' does not evaluate to a boolean Series, it returned a single "
            f"value ({result}) rather than one value per row. {_BOOL_EXPRESSION_HELP}"
        )

    if result.dtype == object:
        if not _is_object_series_of_bools(result):
            raise DQFunctionError(
                f"Expression '{expression}' does not evaluate to a boolean Series, it returned non-boolean "
                f"values such as {result.dropna().head(3).tolist()}. {_BOOL_EXPRESSION_HELP}"
            )
    elif not pd.api.types.is_bool_dtype(result.dtype):
        raise DQFunctionError(
            f"Expression '{expression}' does not evaluate to a boolean Series, it returned dtype "
            f"'{result.dtype}'. {_BOOL_EXPRESSION_HELP}"
        )

    # Null = unknown = not True. Safe to cast: every non-null value is already a real bool.
    return pd.Series(result, index=df.index).fillna(False).astype(bool)


def extract_backticked_fields(expression: str) -> list[str]:
    """Extract all substrings wrapped in backticks from an expression.

    Args:
        expression (str): A string possibly containing column references in backticks.

    Returns:
        list[str]: List of columns or field expressions found between backticks.
    """
    return re.findall(r"`([^`]+)`", expression)


def extract_columns_from_expression(
    expression: str, df_columns: list[str] | None = None
) -> list[str]:
    """Extract column names wrapped in backticks from an expression, optionally validating against known columns.

    Args:
        expression (str): The query expression as a string.
        df_columns (list[str] | None): List of column names in the dataframe, or None to skip validation.

    Returns:
        list[str]: List of unique column names found in the expression.

    Raises:
        ValueError: If no columns are found, or if any are missing from df_columns.
    """
    columns = set(extract_backticked_fields(expression))
    if not columns:
        raise ValueError(
            f"No columns found in expression: {expression!r} - are you using backticks (`) around your column names?"
        )

    if df_columns is not None:
        missing = [col for col in columns if col not in df_columns]
        if missing:
            raise ValueError(
                f"Columns {missing} not found in DataFrame columns: {df_columns}"
            )
    return list(columns)
