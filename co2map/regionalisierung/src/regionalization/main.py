"""
Regionalization of the German electricity demand to the federal states.

Builds one synthetic load profile per federal state from the BDEW standard load
profiles (households H25, commerce G25, agriculture L25), weighted with
regional statistics (Destatis GENESIS etc., see configs/config.yaml), and
derives the hourly share of each state in the national demand from it. These
shares are the demand regionalization factors the CO2-Map uses
(cosema_inputs.demand_reg_factors).

The factors only depend on the calendar (month, day type, state-specific
public holidays) and the weights, not on the actual national load, so they are
computed on a constant placeholder load covering the whole year.
"""
from pathlib import Path

import pandas as pd

import helpers.config as config
import data.genesis as genesis
import data.load_profiles as load_profiles
import models.shares as shares
import models.allocation as allocation
import utils.validation as validation

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = PROJECT_ROOT / "configs" / "config.yaml"
DATA_CONFIG_PATH = PROJECT_ROOT / "configs" / "data.yaml"

REGION = "nuts1"


def placeholder_load(year: int, load_mw: float = 100.0) -> pd.DataFrame:
    """
    Constant national load for a full year in 15-minute resolution.

    The value cancels out when the regional loads are normalized to shares,
    only the timestamp grid matters. 15 minutes to match the BDEW profiles: an
    hourly grid would only sample one of each hour's four intervals.
    """
    timestamps = pd.date_range(start=f"{year}-01-01 00:00", end=f"{year}-12-31 23:45", freq="15min")
    load_df = pd.DataFrame({"load_mw": load_mw}, index=timestamps)
    load_df.index.name = "timestamp"
    return load_df


def compute_demand_reg_factors(year: int, inputs_dir: Path) -> pd.DataFrame:
    """
    Compute the hourly demand regionalization factors for one year.

    Steps:
    1. Read the regional weights for households, agriculture and industry.
    2. Read the BDEW standard load profiles and build a calendar per state.
    3. Combine calendars and profiles into weighted sector profiles per state.
    4. Calibrate the sector weights so that the sector shares match the
       official AG Energiebilanzen values, then rebuild the state profiles.
    5. Compute the hourly share of each state and allocate the national load.
    6. Aggregate to hourly values, add the city states to their surrounding
       states and normalize to shares.

    Parameters
    ----------
    year : int
        Year to compute the factors for.

    inputs_dir : Path
        Folder with the input files named in configs/config.yaml.

    Returns
    -------
    DataFrame
        Column "datetime" (UTC, hourly) and one column per state (13 states,
        city states included in their surrounding states), each row sums to 1.
    """
    data_household, data_agriculture, data_industry, files = config.load_config(CONFIG_PATH)
    STATE_CODES = config.load_state_codes(DATA_CONFIG_PATH)
    NUTS1_TO_STATE = config.nuts1_to_state_map(DATA_CONFIG_PATH)
    MONTH_MAP = config.load_month_map(DATA_CONFIG_PATH)
    NUTS_CODES = config.load_code_mapping(DATA_CONFIG_PATH)

    inputs_dir = Path(inputs_dir)
    TIMESERIES_PATH = inputs_dir / files["timeseries_file"]
    HOUSEHOLD_FILE = inputs_dir / files["household_file"][data_household]
    AGRICULTURE_FILE = inputs_dir / files["agriculture_file"][data_agriculture]
    INDUSTRY_FILE = inputs_dir / files["industry_file"][data_industry]
    NUTS_SHAPE_FILE = inputs_dir / files["NUTS_shape_file"]
    FACTORS_FILE = inputs_dir / files["factors_file"]

    load_df = placeholder_load(year)
    timestamps = pd.to_datetime(load_df.index)

    # Read population data
    households_df = genesis.household_weights(data_household, HOUSEHOLD_FILE, region=REGION, nuts_mapping=NUTS_CODES, path_nuts_regions=NUTS_SHAPE_FILE)
    agriculture_df = genesis.agriculture_weights(data_agriculture, AGRICULTURE_FILE, region=REGION, nuts_mapping=NUTS_CODES)
    # Harmonize households and agriculture data to ensure they have the same regions
    if data_household == 'population':
        households_df, agriculture_df, selected_codes = genesis.selection_of_nuts_region(households_df, agriculture_df)
    else:
        households_df, agriculture_df, selected_codes = genesis.harmonize_two_tables(households_df, agriculture_df)
    # Read industry data
    industry_df = genesis.industry_weights(data_industry, INDUSTRY_FILE, region=REGION, nuts_mapping=NUTS_CODES, codes=selected_codes, path_nuts_regions=NUTS_SHAPE_FILE)
    # Merge weights into a single dataframe
    weights_df = genesis.weights(households_df, agriculture_df, industry_df)

    # Read load profiles
    haushalt, gewerbe, landwirtschaft = load_profiles.read_selected_profiles(path=TIMESERIES_PATH)

    # Build state calendar dataframe
    calendar_df = load_profiles.build_all_state_calendar_df(timestamps=timestamps, state_codes=STATE_CODES, state_holiday_map=NUTS1_TO_STATE, month_map=MONTH_MAP)

    # Combine state calendar with load profiles
    combined_haushalt_df = load_profiles.combine_state_calendar_with_profile(state_calendar_df=calendar_df, profile_df=haushalt, month_map=MONTH_MAP, profile_name="haushalt")
    combined_gewerbe_df = load_profiles.combine_state_calendar_with_profile(state_calendar_df=calendar_df, profile_df=gewerbe, month_map=MONTH_MAP)
    combined_landwirtschaft_df = load_profiles.combine_state_calendar_with_profile(state_calendar_df=calendar_df, profile_df=landwirtschaft, month_map=MONTH_MAP)

    # Compute state profiles
    state_profiles_df, state_profiles_total_df = shares.build_all_state_profiles(weights_df, combined_haushalt_df, combined_gewerbe_df, combined_landwirtschaft_df)

    # Compare the modelled sector totals with the official AG Energiebilanzen data
    comparison_df = validation.validate_total_load(state_dfs=state_profiles_total_df, path=FACTORS_FILE)

    # Compute factors for each sector based on the shares
    sector_factors_dict = shares.compute_sector_factors_from_shares(comparison_df)
    print(f"[{year}] Sector calibration factors: {sector_factors_dict}")

    # Compute state profiles with the calibrated sector weights
    state_profiles_df, state_profiles_total_df = shares.build_all_state_profiles(weights_df, combined_haushalt_df, combined_gewerbe_df, combined_landwirtschaft_df, factors=sector_factors_dict)

    # Compute composite shares for each region
    composite_shares_df = shares.compute_hourly_regional_shares(state_profiles_df)

    # Allocate load to regions
    regional_load_df, shares_df = allocation.allocate_load_to_regions(load_df, composite_shares_df)

    # Validate
    is_valid = validation.check_regional_sum_matches_national(regional_load_df, load_df)
    if not is_valid:
        raise ValueError("Validation failed: regional loads do not sum to national load.")

    # Wide format, one column per state
    co_2_map_df = regional_load_df.copy()
    co_2_map_df["timestamp"] = pd.to_datetime(co_2_map_df["timestamp"])
    co_2_map_df_wide = co_2_map_df.pivot_table(
        index="timestamp",
        columns="code",
        values="regional_load_mw",
        aggfunc="mean"
    ).sort_index()
    # Aggregate regional load to hourly resolution
    co_2_map_df_wide = co_2_map_df_wide.resample('h').mean().reset_index()
    co_2_map_df_wide = co_2_map_df_wide.rename_axis(None, axis=1)

    # Add city states to surrounding states (the CO2-Map models 13 regions)
    co_2_map_df_wide = allocation.add_city_states_to_surrounding_states(co_2_map_df_wide)

    # Change NUTS codes to state abbreviations
    co_2_map_df_wide = allocation.change_nuts_codes_to_state_names(co_2_map_df_wide, NUTS1_TO_STATE)

    # Normalize the regional loads to shares
    region_cols = [c for c in co_2_map_df_wide.columns if c != "timestamp"]
    demand_reg_factors_df = co_2_map_df_wide.copy()
    demand_reg_factors_df[region_cols] = demand_reg_factors_df[region_cols].div(
        demand_reg_factors_df[region_cols].sum(axis=1), axis=0
    )
    # The (naive) timestamps are written as UTC in a "datetime" column, as
    # expected by the upload
    demand_reg_factors_df["timestamp"] = pd.to_datetime(demand_reg_factors_df["timestamp"], utc=True)
    demand_reg_factors_df = demand_reg_factors_df.rename(columns={"timestamp": "datetime"})

    return demand_reg_factors_df
