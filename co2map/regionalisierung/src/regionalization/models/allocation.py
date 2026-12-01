import pandas as pd

def allocate_load_to_regions(load_df: pd.DataFrame, shares_df: pd.DataFrame) -> pd.DataFrame:
    """
    Allocate national load to regions using shares in wide format.

    Parameters
    ----------
    load_df : DataFrame
        National load time series.
        Expected:
        - timestamp as index or column
        - load_mw or value column

    shares_df : DataFrame
        Regional shares in wide format.
        Expected:
        - timestamp as index or column
        - one column per region code, e.g. 01, 02, ..., 16

    Returns
    -------
    DataFrame
        Long format with columns:
        - timestamp
        - code
        - regional_load_mw

    DataFrame
        The shares used, with a timestamp column.
    """
    # standardize load_df
    load = load_df.copy()
    if "timestamp" not in load.columns:
        load = load.reset_index()
        if "index" in load.columns:
            load = load.rename(columns={"index": "timestamp"})
    if "load_mw" not in load.columns:
        if "value" in load.columns:
            load = load.rename(columns={"value": "load_mw"})
        else:
            raise ValueError("load_df must contain either 'load_mw' or 'value'.")
    load["timestamp"] = pd.to_datetime(load["timestamp"])
    load = load[["timestamp", "load_mw"]].sort_values("timestamp")

    # standardize shares_df
    shares = shares_df.copy()
    if "timestamp" not in shares.columns:
        shares = shares.reset_index()
        if "index" in shares.columns:
            shares = shares.rename(columns={"index": "timestamp"})
    shares["timestamp"] = pd.to_datetime(shares["timestamp"])
    shares = shares.sort_values("timestamp")

    # merge load and shares on timestamp
    merged = pd.merge(load, shares, on="timestamp", how="inner")

    # share columns are all columns except timestamp and load_mw
    share_cols = [c for c in merged.columns if c not in ["timestamp", "load_mw"]]

    # multiply each region's share by the national load
    regional_wide = merged[share_cols].multiply(merged["load_mw"], axis=0)

    # bring timestamp back
    regional_wide["timestamp"] = merged["timestamp"].values

    # convert to long format
    regional_long = regional_wide.melt(id_vars="timestamp", var_name="code", value_name="regional_load_mw")

    return regional_long[["timestamp", "code", "regional_load_mw"]], shares


def add_city_states_to_surrounding_states(wide_df: pd.DataFrame) -> pd.DataFrame:
    """
    Add city states (Berlin, Hamburg, Bremen) to their surrounding states
    in a wide DataFrame.

    Expected wide format:
    - timestamp as index or column
    - one column per region code
    - values contain the load time series
    """

    city_to_surrounding = {
        "DE3": "DE4",  # Berlin -> Brandenburg
        "DE6": "DEF",  # Hamburg -> Schleswig-Holstein
        "DE5": "DE9",  # Bremen -> Lower Saxony
    }

    df = wide_df.copy()

    for city_code, surrounding_code in city_to_surrounding.items():
        if city_code not in df.columns:
            continue

        if surrounding_code not in df.columns:
            df[surrounding_code] = 0.0

        df[surrounding_code] = df[surrounding_code].fillna(0) + df[city_code].fillna(0)
        df = df.drop(columns=city_code)

    return df


def change_nuts_codes_to_state_names(wide_df: pd.DataFrame, nuts_codes: dict) -> pd.DataFrame:
    """
    Rename NUTS code columns to state names in a wide dataframe.

    Expected wide format:
    - timestamp as index (recommended)
    - one column per region code

    Parameters
    ----------
    wide_df : DataFrame
        Wide-format dataframe with region codes as columns.
    nuts_codes : dict
        Mapping from NUTS code to state name.

    Returns
    -------
    DataFrame
        Wide-format dataframe with state names as columns.
    """
    updated_wide_df = wide_df.copy()

    # Rename only matching columns
    updated_wide_df = updated_wide_df.rename(columns=nuts_codes)

    return updated_wide_df