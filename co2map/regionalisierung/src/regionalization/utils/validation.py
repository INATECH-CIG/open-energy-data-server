import pandas as pd
from pathlib import Path

def check_regional_sum_matches_national(regional_df: pd.DataFrame, national_df: pd.DataFrame, atol: float = 1e-6) -> bool:
    """
    Check if the sum of regional loads matches the national load within a specified tolerance.

    Parameters
    ----------
    regional_df : pd.DataFrame
        DataFrame containing regional loads with columns:
        - timestamp
        - code (region code)
        - regional_load_mw

    national_df : pd.DataFrame
        DataFrame containing national loads with columns:
        - timestamp
        - load_mw

    atol : float, default 1e-6
        Absolute tolerance for comparison.
    
    Returns
    -------
    bool
        True if the maximum absolute difference between the sum of regional loads and the national load is less than the specified tolerance, False otherwise.
    """

    # Compute the sum of regional loads for each timestamp
    regional_sum = regional_df.groupby("timestamp")["regional_load_mw"].sum().sort_index()

    # Standardize the national load DataFrame
    national = national_df.copy()
    if "timestamp" in national.columns:
        national = national.set_index("timestamp")["load_mw"].sort_index()
    else:
        # assume index is timestamp
        national = national["load_mw"].sort_index()

    # align indices
    regional_sum, national = regional_sum.align(national, join="inner")

    # check if the maximum absolute difference is within the specified tolerance
    res = (regional_sum - national).abs().max() < atol

    return res



def read_AG_Energiebilanzen(path, sheet_name=10, skiprows=0, usecols="B:AL", nrows=40, header=3):
    """
    Read a specific sheet from an Excel file.

    Parameters
    ----------
    path : str or Path
        Path to the xlsx file.

    sheet_name : str or int, default 1
        Sheet name or sheet index.
        1 = second sheet.

    skiprows, usecols, nrows, header :
        Passed directly to pandas.read_excel.

    Returns
    -------
    pd.DataFrame
    """ 

    # Read the Excel file using openpyxl engine
    df = pd.read_excel(Path(path), sheet_name=sheet_name, skiprows=skiprows, usecols=usecols, nrows=nrows, header=header, engine="openpyxl")
    # Clean column names by stripping whitespace
    df.columns = [str(c).strip() for c in df.columns]

    return df




def aggregate_model_sector_totals(state_dfs, sector_cols, values_are_energy=True, interval_hours=1.0):
    """
    Aggregate annual Germany-wide sector totals from a list of state dataframes.

    Parameters
    ----------
    state_dfs : list[pd.DataFrame]
        One dataframe per federal state.

    sector_cols : dict
        Mapping like:
        {
            "households": "households",
            "industry": "industry",
            "agriculture": "agriculture"
        }
        The values are the column names in each dataframe.

    values_are_energy : bool, default True
        If True, values are already energy per interval and can be summed directly.
        If False, values are power and are converted using interval_hours.

    interval_hours : float, default 1.0
        Used only if values_are_energy=False.

    Returns
    -------
    pd.DataFrame
        Columns:
        - sector
        - model_annual_load
    """

    # iterate over each sector and sum the values across all state dataframes
    records = []
    for sector_name, col in sector_cols.items():
        total = 0.0
        # iterate over each state dataframe
        for df in state_dfs:
            if col not in df.columns:
                raise ValueError(f"Column '{col}' is missing in one of the state dataframes.")
            # Convert values to numeric and drop NaN values
            vals = pd.to_numeric(df[col], errors="coerce").dropna()
            # Sum the values, converting to energy if necessary
            if values_are_energy:
                total += vals.sum()
            else:
                total += vals.sum() * interval_hours
        # Append the result for this sector
        records.append({
            "sector": sector_name,
            "model_annual_load": total
        })

    return pd.DataFrame(records)



def validate_total_load(state_dfs, path, sector_cols=None, official_sector_map=None, year_col="2024", values_are_energy=True, interval_hours=1.0, official_unit_factor=1.0):
    """
    Compare modeled Germany-wide sector totals against official AG Energiebilanzen values.

    Parameters
    ----------
    state_dfs : list[pd.DataFrame]
        List with one dataframe per federal state.

    path : str or Path
        Path to the AG Energiebilanzen Excel file.

    sector_cols : dict, optional
        Mapping from model sector names to dataframe column names.
        Default assumes columns named:
        - households
        - industry
        - agriculture

    official_sector_map : dict, optional
        Mapping from model sector names to official labels in the AG table.

    year_col : str, default "2024"
        Year column in the official table.

    values_are_energy : bool, default True
        If True, model values are already energy and can be summed directly.

    interval_hours : float, default 1.0
        Used only if values_are_energy=False.

    official_unit_factor : float, default 1.0
        Multiply official values by this factor to convert them into the same unit
        as the model values.
        Example:
        - if official values are in PJ and model values are in kWh,
          use 277777777.7778

    Returns
    -------
    pd.DataFrame
        Comparison table with model and official totals, shares, and errors.
    """

    # Define default sector columns if not provided
    if sector_cols is None:
        sector_cols = {
                    "households": "households_part",
                    "industry": "industry_part",
                    "agriculture": "agriculture_part",
                }

    # Define default official sector mapping if not provided
    if official_sector_map is None:
        official_sector_map = {
            "households": ["Private Haushalte", "Verkehr"],
            "industry": ["Gewerbe, Handel, Dienstl."],
            "agriculture": ["Bergbau, Verarb. Gewerbe"],
        }

    # Aggregate model results
    model_df = aggregate_model_sector_totals(state_dfs=state_dfs, sector_cols=sector_cols, values_are_energy=values_are_energy, interval_hours=interval_hours)

    # Read official AG Energiebilanzen values
    true_total = read_AG_Energiebilanzen(path)
    # Keep only the relevant columns
    true_total = true_total[["Energieträger", year_col]].copy()

    # # Map official labels to model sector names
    # reverse_map = {v: k for k, v in official_sector_map.items()}

    # Umkehrmapping: offizielles Label -> Modellsektor
    label_to_sector = {
        label: sector
        for sector, labels in official_sector_map.items()
        for label in labels
    }


    true_total = true_total[true_total["Energieträger"].isin(label_to_sector)].copy()
    true_total["sector"] = true_total["Energieträger"].map(label_to_sector)

    # Convert official values to numeric and apply unit factor
    true_total["official_annual_load"] = pd.to_numeric(true_total[year_col], errors="coerce") * official_unit_factor
    true_total = true_total.dropna(subset=["official_annual_load"])

    # Group by sector to ensure one row per sector
    true_total = true_total.groupby("sector", as_index=False)["official_annual_load"].sum()

    # Merge model and official totals for comparison
    comparison = model_df.merge(true_total, on="sector", how="inner")

    # Calculate absolute and relative errors, as well as shares
    comparison["abs_error"] = comparison["model_annual_load"] - comparison["official_annual_load"]
    comparison["rel_error"] = comparison["abs_error"] / comparison["official_annual_load"]
    comparison["model_share"] = comparison["model_annual_load"] / comparison["model_annual_load"].sum()
    comparison["official_share"] = comparison["official_annual_load"] / comparison["official_annual_load"].sum()
    comparison["share_error"] = comparison["model_share"] - comparison["official_share"]

    return comparison