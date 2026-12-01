import pandas as pd
import holidays
from pathlib import Path


def build_month_and_day_type_series(timestamps, state=None, month_map=None):
    """
    Build month and day type (WT / SA / FT) for a timestamp series.

    Parameters
    ----------
    timestamps : list-like or DatetimeIndex
    state : str or None
        Optional German federal state code for state-specific holidays,
        e.g. "BW", "BY", "NW", etc.

    Returns
    -------
    pd.DataFrame with columns:
    - timestamp
    - month
    - day_type
    """

    # Convert timestamps to pandas DatetimeIndex
    ts = pd.to_datetime(pd.Index(timestamps))
    years = sorted(set(ts.year))

    # German holiday calendar
    holiday_calendar = holidays.country_holidays("DE", years=years, subdiv=state)
    holiday_dates = set(holiday_calendar.keys())

    # Build month and day type series
    rows = []
    for t in ts:
        d = t.date()

        # FT = Sunday or public holiday
        if t.weekday() == 6 or d in holiday_dates:
            day_type = "FT"
        # SA = Saturday
        elif t.weekday() == 5:
            day_type = "SA"
        # WT = all other weekdays
        else:
            day_type = "WT"

        # Map month number to German month name
        rows.append({
            "timestamp": t,
            "month": month_map[t.month],
            "day_type": day_type
        })

    return pd.DataFrame(rows)

def build_all_state_calendar_df(timestamps, state_codes, state_holiday_map, month_map):
    """
    Build a calendar dataframe for all federal states.

    Parameters
    ----------
    timestamps : list-like or DatetimeIndex
        Timestamps for which the calendar should be built.

    state_codes : dict
        Mapping from region name to state code.

    state_holiday_map : dict
        Mapping from state code (e.g. "01") to holiday subdiv code (e.g. "BW").

    Returns
    -------
    pd.DataFrame
        Long dataframe with columns:
        - timestamp
        - code
        - region
        - month
        - day_type
    """

    # Build calendar for each state and concatenate
    frames = []
    for region, code in state_codes.items():
        if code not in state_holiday_map:
            raise ValueError(f"No holiday subdivision mapping found for state code '{code}'")

        # Get the holiday subdivision code for this state
        subdiv = state_holiday_map[code]

        # Build the month and day type series for this state
        cal_df = build_month_and_day_type_series(timestamps=timestamps, state=subdiv, month_map=month_map)

        # Add state code and region name to the dataframe
        cal_df["nuts"] = code
        cal_df["name"] = region

        # Append to the list of frames
        frames.append(cal_df)

    # Concatenate all state calendars into a single dataframe
    result = pd.concat(frames, ignore_index=True)

    return result[["timestamp", "nuts", "name", "month", "day_type"]]


def read_bdew_standard_profile_excel(path, sheet_name):
    """
    Read a BDEW standard load profile Excel sheet.

    Expected layout:
    - 2 meta rows at the top
    - row with months
    - row with day types (WT / SA / FT)
    - interval labels in column B
    - values in the remaining columns
    - values are normalized to 1 Mio kWh

    Parameters
    ----------
    path : str or Path
        Path to the Excel file.

    sheet_name : str
        Name of the sheet to read.

    Returns
    -------
    pd.DataFrame
        Tidy dataframe with columns:
        - interval
        - month
        - day_type
        - kwh
    """

    path = Path(path)

    # The actual header is in rows 3 and 4 (1-based counting)
    # -> header=[2, 3] in pandas (0-based)
    df = pd.read_excel(
        path,
        sheet_name=sheet_name,
        header=[2, 3],
        index_col=1,        # column B contains the interval labels
        engine="openpyxl"
    )

    # Remove completely empty columns, if any
    df = df.dropna(axis=1, how="all")

    # Clean column MultiIndex
    df.columns = pd.MultiIndex.from_tuples([(str(m).strip(), str(d).strip()) for m, d in df.columns], names=["month", "day_type"])
    df.index.name = "interval"

    # Convert wide -> tidy
    tidy = df.stack(["month", "day_type"]).rename("kwh").reset_index()

    # Clean numeric values.
    # openpyxl usually returns floats already; only apply German-format
    # cleaning ("1.234,56") to non-numeric (string) cells, otherwise we would
    # strip the decimal point and inflate values by orders of magnitude.
    if not pd.api.types.is_numeric_dtype(tidy["kwh"]):
        tidy["kwh"] = tidy["kwh"].astype(str).str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    tidy["kwh"] = pd.to_numeric(tidy["kwh"], errors="coerce")

    return tidy[["interval", "month", "day_type", "kwh"]]

def read_selected_profiles(path, sheet_names=("H25", "G25", "L25")):
    """
    Read selected BDEW sheets and return them as separate dataframes.

    Parameters
    ----------
    path : str or Path
        Path to the Excel file containing the BDEW standard load profiles.

    sheet_names : tuple of str
        Names of the sheets to read. Default is ("H25", "G25", "L25").

    Returns
    -------
    tuple
        (h25_df, g25_df, l25_df)
    """
    path = Path(path)

    profiles = {}
    for sheet in sheet_names:
        profiles[sheet] = read_bdew_standard_profile_excel(path, sheet_name=sheet)

    return profiles["H25"], profiles["G25"], profiles["L25"]

def combine_state_calendar_with_profile(state_calendar_df: pd.DataFrame, profile_df: pd.DataFrame, month_map: dict, profile_name: str = None, value_col: str = "kwh", interval_minutes: int = 15) -> pd.DataFrame:
    """
    Combine a federal-state calendar table with a standard load profile table.

    If profile_name == "H25", apply the H25 dynamization formula:
    x = x0 * f(t), where t is the day of year.

    Parameters
    ----------
    state_calendar_df : pd.DataFrame
        Calendar table with columns:
        - timestamp
        - nuts
        - name
        - month
        - day_type

    profile_df : pd.DataFrame
        Standard load profile table with columns:
        - interval
        - month
        - day_type

    month_map : dict
        Mapping from month number to German month name.

    profile_name : str, optional
        Name of the profile, e.g. "H25", "G25", "L25". If "H25", apply the H25 dynamization formula.

    value_col : str, default "kwh"
        Name of the column in profile_df that contains the load values.

    interval_minutes : int, default 15
        Length of the time interval in minutes. Used to compute the end time of the interval.

    Returns
    -------
    pd.DataFrame
        Combined dataframe with columns:
        - timestamp
        - nuts
        - name
        - month
        - day_type
        - interval
        - x0 (raw profile value)
        - t (day of year)
        - x (dynamized profile value, if applicable)
    """

    def _normalize_month_column(s, month_map):
        """
        Convert month information to German month names.
        Works for:
        - datetime values like 2012-01-01 00:00:00
        - month numbers
        - already existing month names

        Parameters
        ----------
        s : pd.Series
            Series containing month information.
        month_map : dict
            Mapping from month number to German month name.

        Returns
        -------
        pd.Series
            Series with German month names.
        """

        # Attempt to convert to datetime; if successful, extract month number and map to German name
        dt = pd.to_datetime(s, errors="coerce")
        # If any values could be parsed as datetime, map them to month names
        if dt.notna().any():
            out = dt.dt.month.map(month_map)
            # fallback for values that could not be parsed as datetime
            out = out.fillna(s.astype(str).str.strip())
            return out.astype(str).str.strip()

        return s.astype(str).str.strip()

    # Standardize the calendar and profile dataframes
    cal = state_calendar_df.copy()
    prof = profile_df.copy()
    # --- standardize calendar table ---
    if "timestamp" not in cal.columns:
        raise ValueError("state_calendar_df must contain a 'timestamp' column.")
    # Ensure timestamp is in datetime format
    cal["timestamp"] = pd.to_datetime(cal["timestamp"])
    # Check if 'interval' column exists; if not, create it based on timestamp and interval_minutes
    if "interval" not in cal.columns:
        end_ts = cal["timestamp"] + pd.Timedelta(minutes=interval_minutes)
        cal["interval"] = (cal["timestamp"].dt.strftime("%H:%M") + "-" + end_ts.dt.strftime("%H:%M"))

    # Check for required columns in the calendar dataframe
    required_cal_cols = ["timestamp", "nuts", "name", "month", "day_type", "interval"]
    missing_cal = [c for c in required_cal_cols if c not in cal.columns]
    if missing_cal:
        raise ValueError(f"state_calendar_df is missing columns: {missing_cal}")

    # Normalize month, day_type, and interval columns in the calendar dataframe
    cal["month"] = _normalize_month_column(cal["month"], month_map)
    cal["day_type"] = cal["day_type"].astype(str).str.strip()
    cal["interval"] = cal["interval"].astype(str).str.strip()

    # Check for required columns in the profile dataframe
    required_prof_cols = ["interval", "month", "day_type", value_col]
    missing_prof = [c for c in required_prof_cols if c not in prof.columns]
    if missing_prof:
        raise ValueError(f"profile_df is missing columns: {missing_prof}")

    # Normalize month, day_type, and interval columns in the profile dataframe
    prof["month"] = _normalize_month_column(prof["month"], month_map)
    prof["day_type"] = prof["day_type"].astype(str).str.strip()
    prof["interval"] = prof["interval"].astype(str).str.strip()

    # Convert profile values to numeric if needed
    if not pd.api.types.is_numeric_dtype(prof[value_col]):
        prof[value_col] = prof[value_col].astype(str).str.replace(",", ".", regex=False)
        prof[value_col] = pd.to_numeric(prof[value_col], errors="coerce")

    # Merge the calendar and profile dataframes on month, day_type, and interval
    merged = cal.merge(prof, on=["month", "day_type", "interval"], how="left")

    # Check for missing profile values after the merge
    if merged[value_col].isna().any():
        missing = merged.loc[merged[value_col].isna(), ["timestamp", "code", "region", "month", "day_type", "interval"]].head(10)
        raise ValueError(f"Profile matching failed for some rows. Example missing rows:\n{missing}")

    # Rename raw profile value
    merged = merged.rename(columns={value_col: "x0"})

    # Apply "haushalt" dynamization if applicable
    merged["t"] = merged["timestamp"].dt.dayofyear
    merged["x"] = merged["x0"]

    # If the profile is "haushalt", apply the H25 dynamization formula
    if profile_name == "haushalt":
        merged["x"] = merged["x0"] * (
            -3.92e-10 * merged["t"] ** 4
            + 3.20e-7 * merged["t"] ** 3
            - 7.02e-5 * merged["t"] ** 2
            + 2.10e-3 * merged["t"]
            + 1.24
        )

    return merged[["timestamp", "nuts", "name", "month", "day_type", "interval", "x0", "t", "x" ]]

