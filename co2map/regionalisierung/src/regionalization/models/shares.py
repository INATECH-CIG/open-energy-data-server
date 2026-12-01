import pandas as pd
def build_total_profile(households_profile, industry_profile, agriculture_profile, households_weight, industry_weight, agriculture_weight, value_col="x"):
    """
    Build a total load profile from three standard sector profiles.

    Parameters
    ----------
    households_profile, industry_profile, agriculture_profile :
        pd.Series or pd.DataFrame
        Time series of the standard profiles.
        If DataFrame, it should contain either:
        - a 'timestamp' column and one value column, or
        - a 'value' column.

    households_weight, industry_weight, agriculture_weight :
        float
        Sector weights / scaling factors.

    normalize_weights : bool, default False
        If True, the weights are normalized to sum to 1.
        If False, the weights are used as given.

    Returns
    -------
    pd.DataFrame
        Columns:
        - households_part
        - industry_part
        - agriculture_part
        - total_profile
    """

    def _to_series(obj, name, value_col="x"):
        '''
        Convert a pd.Series or pd.DataFrame to a standardized pd.Series.
        
        Parameters
        ----------
        obj : pd.Series or pd.DataFrame
            The input object to convert.
        name : str
            Name for the resulting Series.
        value_col : str, default "x"
            Column name to extract from DataFrame if obj is a DataFrame.
            
        Returns
        -------
        pd.Series
            The converted Series.
        '''
        if isinstance(obj, pd.Series):
            s = obj.copy()

        elif isinstance(obj, pd.DataFrame):
            df = obj.copy()

            if "timestamp" not in df.columns:
                raise ValueError("DataFrame must contain a 'timestamp' column.")
            if value_col not in df.columns:
                raise ValueError(f"DataFrame must contain a '{value_col}' column.")

            df["timestamp"] = pd.to_datetime(df["timestamp"])
            s = df.set_index("timestamp")[value_col].copy()

        else:
            raise TypeError("Input must be a pandas Series or DataFrame.")

        s = pd.to_numeric(s, errors="coerce")
        s.name = name
        return s.sort_index()

    # Convert all three profiles to standardized Series
    hh = _to_series(households_profile, "households")
    ind = _to_series(industry_profile, "industry")
    ag = _to_series(agriculture_profile, "agriculture")

    # concatenate the three profiles into a single DataFrame
    profiles = pd.concat([hh, ind, ag], axis=1, join="inner")

    # check for NaN values
    if profiles.isna().any().any():
        raise ValueError("The three profiles do not have identical timestamps or contain missing values.")

    # set the weights
    weights = {
        "households": float(households_weight),
        "industry": float(industry_weight),
        "agriculture": float(agriculture_weight),
    }

    # build the total profile
    result = pd.DataFrame(index=profiles.index)
    result["households_part"] = profiles["households"] #* weights["households"]
    result["industry_part"] = profiles["industry"] #* weights["industry"]
    result["agriculture_part"] = profiles["agriculture"] #* weights["agriculture"]
    result["total_profile"] = result["households_part"] + result["industry_part"] + result["agriculture_part"]

    return result


def build_all_state_profiles(weights_df, households_profile, industry_profile, agriculture_profile, factors=None, state_col="nuts", households_weight_col="households", industry_weight_col="industry", agriculture_weight_col="agriculture" ):
    """
    Build one total profile per region and combine them into a single DataFrame.

    Parameters
    ----------
    weights_df : pd.DataFrame
        Must contain one row per state and the weight columns.

    households_profile, industry_profile, agriculture_profile :
        Standard sector profiles used for all states.
    
    factors : dict, optional
        Optional sector calibration factors, e.g.
        {
            "households": 1.05,
            "industry": 0.98,
            "agriculture": 1.10
        }

        If None, all factors are set to 1.0.

    state_col : str, default "code"
        Column used as output column name.

    Returns
    -------
    pd.DataFrame
        Wide dataframe with timestamps as index and one column per state.
    """
    def _get_factor(factors, sector_name):
            '''
            Get the calibration factor for a given sector.

            Parameters
            ----------
            factors : dict or pd.DataFrame
                Calibration factors for each sector.
            sector_name : str
                Name of the sector.

            Returns
            -------
            float
                The calibration factor for the specified sector.
            '''
            if factors is None:
                return 1.0

            if isinstance(factors, (int, float)):
                return float(factors)

            if isinstance(factors, dict):
                return float(factors.get(sector_name, 1.0))

            if isinstance(factors, pd.DataFrame):
                if "sector" not in factors.columns or "factor" not in factors.columns:
                    raise ValueError("If factors is a DataFrame, it must contain 'sector' and 'factor' columns.")

                vals = factors.loc[factors["sector"] == sector_name, "factor"]
                if vals.empty:
                    return 1.0
                return float(vals.iloc[0])

            raise TypeError("factors must be None, a scalar, a dict, or a DataFrame.")
    
    
    def _to_nuts1(code):
        '''
        Convert a NUTS2 or NUTS3 code to its corresponding NUTS1 code.
        
        Parameters
        ----------
        code : str
            A NUTS2 or NUTS3 code.
            
        Returns
        -------
        str
            The corresponding NUTS1 code.
        '''
        return code[:3]

    def _build_profile(weights_df, households_profile, industry_profile, agriculture_profile, factors=None):
        # Build regional profiles
        regional_profiles = []
        regional_profiles_total_df = []
        for _, row in weights_df.iterrows():
            # filter the code for the current region and build the total profile
            regional_code = str(row[state_col]).strip()
            nuts1_code = _to_nuts1(regional_code)

            # Filter the profiles for the current NUTS1 code
            hh = households_profile[households_profile[state_col].astype(str) == nuts1_code].copy()
            ind = industry_profile[industry_profile[state_col].astype(str) == nuts1_code].copy()
            ag = agriculture_profile[agriculture_profile[state_col].astype(str) == nuts1_code].copy()

            # apply optional calibration factors to the sector weights
            hh_weight = row[households_weight_col] * _get_factor(factors, "households")
            ind_weight = row[industry_weight_col] * _get_factor(factors, "industry")
            ag_weight = row[agriculture_weight_col] * _get_factor(factors, "agriculture")

            # Scale the profiles by their respective weights
            hh["x"] = hh["x"]*hh_weight
            ind["x"] = ind["x"]*ind_weight
            ag["x"] = ag["x"]*ag_weight

            # Build the total profile for the current region
            total_df = build_total_profile(households_profile=hh, industry_profile=ind, agriculture_profile=ag, households_weight=row[households_weight_col], industry_weight=row[industry_weight_col], agriculture_weight=row[agriculture_weight_col])

            # Add the total profile to the list of regional profiles
            regional_series = total_df["total_profile"].copy()
            regional_series.name = regional_code
            regional_profiles.append(regional_series)
            regional_profiles_total_df.append(total_df)

        # Combine all regional profiles into one dataframe
        result = pd.concat(regional_profiles, axis=1)

        return result, regional_profiles_total_df

    return _build_profile(weights_df, households_profile, industry_profile, agriculture_profile, factors)
            

def compute_sector_factors_from_shares(comparison_df, sector_col="sector", model_share_col="model_share", official_share_col="official_share"):
    """
    Compute correction factors from model shares and official shares.
    factor = official_share / model_share

    Parameters
    ----------
    comparison_df : pd.DataFrame
        DataFrame containing model and official shares for each sector.

    sector_col : str, default "sector"
        Column name for the sector identifiers.

    model_share_col : str, default "model_share"
        Column name for the model-computed shares.

    official_share_col : str, default "official_share"
        Column name for the official shares.

    Returns
    -------
    dict
        Dictionary mapping each sector to its computed factor.
    """

    # Make a copy of the input DataFrame to avoid modifying it
    df = comparison_df.copy()

    # Check that the required columns are present
    required = [sector_col, model_share_col, official_share_col]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"comparison_df is missing columns: {missing}")

    # Convert the share columns to numeric, coercing errors to NaN
    df[model_share_col] = pd.to_numeric(df[model_share_col], errors="coerce")
    df[official_share_col] = pd.to_numeric(df[official_share_col], errors="coerce")

    # Check for NaN values in the share columns
    if df[model_share_col].isna().any() or df[official_share_col].isna().any():
        raise ValueError("Model or official shares contain non-numeric entries.")

    # Check for zero model shares to avoid division by zero
    if (df[model_share_col] == 0).any():
        bad = df.loc[df[model_share_col] == 0, sector_col].tolist()
        raise ValueError(f"Model share is zero for sectors: {bad}")

    # Sum up the official shares to check for normalization
    official_sum = df[official_share_col].sum()
    if official_sum == 0:
        raise ValueError("Sum of official shares is zero.")

    # normalize official shares to sum to 1
    df["official_share_norm"] = df[official_share_col] / official_sum

    # compute factors
    df["factor"] = df["official_share_norm"] / df[model_share_col]

    # Create a dictionary mapping sectors to their computed factors
    factor_dict = dict(zip(df[sector_col], df["factor"]))

    return factor_dict



def compute_hourly_regional_shares(state_profiles_df):
    """
    Compute hourly regional shares from a dataframe containing one profile per state.

    Parameters
    ----------
    state_profiles_df : pd.DataFrame
        Wide dataframe with timestamps as index or in a 'timestamp' column,
        and one column per federal state.

    Returns
    -------
    pd.DataFrame
        DataFrame with hourly shares for each state.
        Each row sums to 1.

    """
    # Make a copy of the input DataFrame to avoid modifying it
    df = state_profiles_df.copy()

    # If timestamp is a column, move it to the index
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        df = df.set_index("timestamp")

    # Ensure numeric values
    df = df.apply(pd.to_numeric, errors="coerce")
    if df.isna().any().any():
        raise ValueError("state_profiles_df contains missing or non-numeric values.")

    # Total synthetic Germany profile
    total_profile = df.sum(axis=1)

    if (total_profile <= 0).any():
        bad_times = total_profile[total_profile <= 0]
        raise ValueError(
            f"Total profile is zero or negative for {len(bad_times)} timestamps."
        )

    # Compute hourly shares
    return df.div(total_profile, axis=0)