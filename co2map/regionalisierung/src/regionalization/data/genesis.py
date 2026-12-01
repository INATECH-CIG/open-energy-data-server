from pathlib import Path
import pandas as pd
import numpy as np
import geopandas as gpd
from shapely import wkt


def select_hierarchy(df, value_col, level, code_to_nuts=None, code_col="code", atol=5.0):
    """
    Select the appropriate hierarchy level from a table of codes and values.

    Parameters
    ----------
    df : pd.DataFrame
        Input table with at least two columns: code_col and value_col.
    
    value_col : str
        Name of the column containing numeric values.

    level : str
        Desired level to select. Must be either "nuts2" or "nuts3".

    code_to_nuts : dict, optional
        Mapping from codes to NUTS IDs.

    code_col : str, default "code"
        Name of the column containing the codes.

    atol : float, default 5.0
        Absolute tolerance for comparing sums of child values to parent values.

    Returns
    -------
    pd.DataFrame
        Filtered table containing only the selected hierarchy level, with columns: code_col and value_col.
    """

    out = df.copy()

    # clean
    out[code_col] = out[code_col].astype(str).str.strip()
    out[value_col] = pd.to_numeric(out[value_col], errors="coerce").fillna(0).astype(float)

    # keep only numeric codes of length 2, 3 or 5
    out = out[out[code_col].str.fullmatch(r"\d{2}|\d{3}|\d{5}", na=False)].copy()

    # keep only rows that have a mapping, if mapping dict is provided
    if code_to_nuts is not None:
        def _has_mapping(c):
            v = code_to_nuts.get(str(c))
            return v is not None and not pd.isna(v) and str(v).strip() != ""

        out = out[out[code_col].map(_has_mapping)].copy()

    # split into 2-digit, 3-digit and 5-digit codes
    len2 = out[out[code_col].str.len() == 2].copy()
    len3 = out[out[code_col].str.len() == 3].copy()
    len5 = out[out[code_col].str.len() == 5].copy()

    def _isclose(a, b):
        '''
        Compare two numeric values for approximate equality within a specified absolute tolerance.
        Parameters
        ----------
        a, b : float
            The two values to compare.
        atol : float
            The absolute tolerance.

        Returns
        -------
        bool
            True if the values are close, False otherwise.
        '''
        return np.isclose(a, b, atol=atol)

    # Iterate over each unique 2-digit code and select the appropriate hierarchy level
    selected_parts = []
    for c2 in sorted(len2[code_col].unique()):
        row2 = len2[len2[code_col] == c2]
        if row2.empty:
            raise ValueError(f"Missing 2-digit fallback row for code prefix {c2}")

        # Get the value for the 2-digit code
        val2 = float(row2[value_col].iloc[0])
        # Get the children rows for 3-digit and 5-digit codes that start with the 2-digit prefix
        children3 = len3[len3[code_col].str[:2] == c2]
        children5 = len5[len5[code_col].str[:2] == c2]

        # -------------------------------------------------
        # NUTS1
        # -------------------------------------------------
        if level == "nuts1":
            selected_parts.append(row2.iloc[[0]])
            continue

        # -------------------------------------------------
        # NUTS2
        # -------------------------------------------------
        if level == "nuts2":
            # Prefer 3-digit children if they exist
            if not children3.empty:
                # Check if the sum of 3-digit children matches the 2-digit parent
                sum3 = children3[value_col].sum()
                if _isclose(sum3, val2):
                    selected_parts.append(children3)
                else:
                    selected_parts.append(row2.iloc[[0]])
            else:
                # No 3-digit intermediate -> use 2-digit directly
                selected_parts.append(row2.iloc[[0]])

        # -------------------------------------------------
        # NUTS3
        # -------------------------------------------------
        elif level == "nuts3":
            # Case 1: no 3-digit intermediate -> compare 5-digit sum directly to 2-digit parent
            if children3.empty:
                if children5.empty:
                    selected_parts.append(row2.iloc[[0]])
                else:
                    # Check if the sum of 5-digit children matches the 2-digit parent
                    sum5 = children5[value_col].sum()
                    if _isclose(sum5, val2):
                        selected_parts.append(children5)
                    else:
                        selected_parts.append(row2.iloc[[0]])
                continue

            # Case 2: 3-digit intermediates exist
            candidate_parts = []
            # Iterate over each unique 3-digit code and decide whether to keep the 3-digit row or its 5-digit children
            for c3 in sorted(children3[code_col].unique()):
                row3 = children3[children3[code_col] == c3]
                if row3.empty:
                    raise ValueError(f"Missing 3-digit fallback row for code {c3}")

                val3 = float(row3[value_col].iloc[0])
                children5_branch = len5[len5[code_col].str[:3] == c3]

                if children5_branch.empty:
                    # No 5-digit children: keep 3-digit row
                    candidate_parts.append(row3.iloc[[0]])
                else:
                    # Check if the sum of 5-digit children matches the 3-digit parent
                    sum5_branch = children5_branch[value_col].sum()
                    if _isclose(sum5_branch, val3):
                        # 5-digit detail is consistent
                        candidate_parts.append(children5_branch)
                    else:
                        # fallback to 3-digit row for this branch
                        candidate_parts.append(row3.iloc[[0]])

            # Now check whether the selected detailed/3-digit parts still match the 2-digit parent
            candidate_sum = sum(part[value_col].sum() for part in candidate_parts)

            if _isclose(candidate_sum, val2):
                selected_parts.extend(candidate_parts)
            else:
                # fallback to 2-digit parent
                selected_parts.append(row2.iloc[[0]])

        else:
            raise ValueError("level must be either 'nuts2' or 'nuts3'")
    
    # Combine all selected parts into a single DataFrame
    result = pd.concat(selected_parts, ignore_index=True)
    result = result.drop_duplicates(subset=[code_col]).sort_values(code_col).reset_index(drop=True)

    return result[[code_col, value_col]]


def map_codes(df, mapping, code_col="code", new_code_col="mapped_code"):
    '''
    Map codes in a DataFrame using a provided mapping dictionary.
    
    Parameters
    ----------
    df : pd.DataFrame
        Input DataFrame containing the codes to be mapped.
        
     mapping : dict
        Dictionary mapping original codes to new codes.
    
    code_col : str, default "code"
        Name of the column in df containing the original codes.
    
    new_code_col : str, default "mapped_code"
        Name of the new column to create in df containing the mapped codes.
        
    Returns
    -------
    pd.DataFrame
        DataFrame with the new mapped code column added.
    '''

    # Map the codes
    out = df.copy()
    out[code_col] = out[code_col].astype(str).str.strip()
    out[new_code_col] = out[code_col].map(mapping)

    # Check for unmapped codes and print them
    missing = out[out[new_code_col].isna()]
    if not missing.empty:
        print("Unmapped codes:")
        print(missing[code_col].unique())

    return out


def read_household_weights_csv_all(path, nuts_mapping, data_household, region="nuts1"):
    """
    Read the household indicator CSV and build household weights.

    Arguments
    ---------
    path : str or Path
        Path to the household CSV file.

    nuts_mapping : dict
        Mapping from original codes to NUTS codes.

    region : str, default "nuts1"
        Desired NUTS level for the output. Must be one of "nuts1", "nuts2", or "nuts3".

    Returns
    -------
    pd.DataFrame
        Columns:
        - code: original code from the CSV
        - name: region name
        - households: number of households
        - nuts: mapped NUTS code
    """
    if data_household in ['number_of_households', 'area_of_households']:
        if data_household == 'number_of_households':
            col = 7

        if data_household == 'area_of_households':
            col = 6

        df = pd.read_csv(
            Path(path),
            sep=";",
            header=None,
            skiprows=8,
            usecols=[1, 2, col],
            names=["code", "name", "households"],
            encoding="cp1252",
            dtype=str
        )

    if data_household == 'base_area_of_households':
        col = 4
        df = pd.read_csv(
            Path(path),
            sep=";",
            header=None,
            skiprows=9,
            nrows=539,
            usecols=[1, 2, col],
            names=["code", "name", "households"],
            encoding="cp1252",
            dtype=str
        )

    # Clean code column
    df["code"] = df["code"].fillna("").astype(str).str.strip()
    # Remove empty / NaN-like codes
    df = df[(df["code"] != "") & (df["code"].str.lower() != "nan")].copy()

    # Clean households column
    df["households"] = df["households"] .fillna("0").astype(str).str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    df["households"] = pd.to_numeric(df["households"], errors="coerce").fillna(0)
    # df["households"] = df["households"].round().astype(int)
    if df["households"].isna().any():
        raise ValueError("Some household values could not be converted to numeric.")
    
    # save code-name lookup for later merging
    code_name_lookup = df[["code", "name"]].drop_duplicates()

    # Select hierarchy based on the desired NUTS level
    df_hier = df[["code", "households"]].copy()

    # filter to the desired NUTS level
    if region == "nuts1":
        df_hier = select_hierarchy(df_hier, value_col="households", level=region)
    elif region == "nuts2":
        df_hier = select_hierarchy(df_hier, value_col="households", level=region)
    elif region == "nuts3":
        df_hier = select_hierarchy(df_hier, value_col="households", level=region, code_to_nuts=nuts_mapping)

    # Merge back the names
    df_final = df_hier.merge(code_name_lookup, on="code", how="left")
    # Map to NUTS codes
    df_final = map_codes(df_final, nuts_mapping, code_col="code", new_code_col="nuts")

    return df_final.reset_index(drop=True)



def zensus_population(path, path_nuts_regions, nuts_mapping, region="nuts1"):
    """
    Read the Zensus population CSV and return the population per region.

    Parameters
    ----------
    path : str or Path
        Path to the Zensus population CSV file.

    nuts_mapping : dict
        Mapping from original codes to NUTS codes.

    region : str, default "nuts1"
        Desired NUTS level for the output. Must be one of "nuts1", "nuts2", or "nuts3".

    Returns
    -------
    pd.DataFrame
        Columns:
        - code: original code from the CSV
        - name: region name
        - population: population count
        - nuts: mapped NUTS code
    """

    population = pd.read_csv(
        Path(path),
        sep=";",
        header=0,
        usecols=["x_mp_100m", "y_mp_100m", "Einwohner"],
    )
    population = population.rename(columns={
        "x_mp_100m": "x",
        "y_mp_100m": "y",
        "Einwohner": "population"
    })
    
    # Convert population points to GeoDataFrame
    population_gdf = gpd.GeoDataFrame(population, geometry=gpd.points_from_xy(population["x"], population["y"]), crs="EPSG:3035")
    population_gdf = population_gdf.to_crs("EPSG:4326")

    # Read NUTS regions
    nuts_regions = gpd.read_file(path_nuts_regions)
    nuts_de = nuts_regions[nuts_regions["CNTR_CODE"] == "DE"].copy()

    # CRS of nuts polygons
    if nuts_de.crs is None:
        nuts_de = nuts_de.set_crs("EPSG:4326")
    else:
        nuts_de = nuts_de.to_crs("EPSG:4326")

    # Spatial join to assign population points to NUTS regions
    joined = gpd.sjoin(population_gdf, nuts_de, how="left", predicate="within")
    df = (
        joined.groupby("NUTS_ID", as_index=False)["population"]
        .sum()
        .rename(columns={"NUTS_ID": "nuts"})
        )

    return df.reset_index(drop=True)






def read_agriculture_weights_csv_all(path, nuts_mapping, data_agriculture, region="nuts1"):
    """
    Read the Destatis agriculture CSV and return the number of farms per region.

    Parameters
    ----------
    path : str or Path
        Path to the agriculture CSV file.

    nuts_mapping : dict
        Mapping from original codes to NUTS codes.

    region : str, default "nuts1"
        Desired NUTS level for the output. Must be one of "nuts1", "nuts2", or "nuts3".

    Returns
    -------
    pd.DataFrame
        Columns:
        - code: original code from the CSV
        - name: region name
        - agriculture: number of farms
        - nuts: mapped NUTS code
    """

    if data_agriculture in ['number_of_agriculture', 'area_of_agriculture']:
        if data_agriculture == 'number_of_agriculture':
            col = 2

        if data_agriculture == 'area_of_agriculture':
            col = 3


        df = pd.read_csv(
            Path(path),
            sep=";",
            header=None,
            skiprows=11,
            usecols=[0, 1, col],
            names=["code", "name", "agriculture"],
            encoding="cp1252",
            dtype=str
        )

    if data_agriculture == 'base_area_of_agriculture':
        col = 7
        df = pd.read_csv(
            Path(path),
            sep=";",
            header=None,
            skiprows=9,
            nrows=539,
            usecols=[1, 2, col],
            names=["code", "name", "agriculture"],
            encoding="cp1252",
            dtype=str
        )

    # Clean code column
    df["code"] = df["code"].fillna("").astype(str).str.strip()
    # Remove empty / NaN-like codes
    df = df[(df["code"] != "") & (df["code"].str.lower() != "nan")].copy()
    # Clean code column to keep only numeric codes
    df = df[df["code"].astype(str).str.isnumeric()].copy()

    # Clean agriculture column
    df["agriculture"] = df["agriculture"].fillna("0").astype(str).str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    df["agriculture"] = pd.to_numeric(df["agriculture"], errors="coerce").fillna(0)
    df["agriculture"] = df["agriculture"].round().astype(int)
    if df["agriculture"].isna().any():
        raise ValueError("Some agriculture values could not be converted to numeric.")

    # save code-name lookup for later merging
    code_name_lookup = df[["code", "name"]].drop_duplicates()
    df_hier = df[["code", "agriculture"]].copy()

    # filter to the desired NUTS level
    if region == "nuts1":
        df_hier = select_hierarchy(df_hier, value_col="agriculture", level=region)
    elif region == "nuts2":
        df_hier = select_hierarchy(df_hier, value_col="agriculture", level=region)
    elif region == "nuts3":
        df_hier = select_hierarchy(df_hier, value_col="agriculture", level=region, code_to_nuts=nuts_mapping)

    # Merge back the names
    df_final = df_hier.merge(code_name_lookup, on="code", how="left")
    df_final = map_codes(df_final, nuts_mapping, code_col="code", new_code_col="nuts")

    return df_final.reset_index(drop=True)




def collapse_to_matching_codes(df, reference_df, value_col, code_col="code", nuts_col="nuts", name_col="name"):
    """
    Collapse a hierarchical code table to the common level of reference_df.
    The aggregated row inherits the NUTS code from the matching reference row.

    Parameters
    ----------
    df : pd.DataFrame
        Table to collapse.

    reference_df : pd.DataFrame
        Reference table containing at least:
        - code_col
        - nuts_col
        - name_col

    Returns
    -------
    pd.DataFrame
        Columns:
        - code
        - households
        - nuts
    """

    # clean and prepare
    out = df.copy()
    out[code_col] = out[code_col].astype(str).str.strip()
    out[value_col] = pd.to_numeric(out[value_col], errors="coerce").fillna(0)

    ref = reference_df.copy()
    ref[code_col] = ref[code_col].astype(str).str.strip()

    # Build lookup: code -> nuts, name
    ref_lookup = ref[[code_col, nuts_col, name_col]].dropna(subset=[code_col]).drop_duplicates(subset=[code_col])
    ref_codes = set(ref_lookup[code_col])

    def _target(code):
        '''
        Determine the target code for a given code based on the reference codes.
        
        Parameters
        ----------
        code : str
            The original code to map.
            
        Returns
        -------
        str
            The target code.
        '''
        code = str(code).strip()

        if code in ref_codes:
            return code

        # try more coarse levels
        if len(code) >= 5 and code[:5] in ref_codes:
            return code[:5]
        if len(code) >= 3 and code[:3] in ref_codes:
            return code[:3]
        if len(code) >= 2 and code[:2] in ref_codes:
            return code[:2]

        return code

    # map each code to its target code based on the reference
    out["_target_code"] = out[code_col].apply(_target)

    # aggregate values
    out = (
        out.groupby("_target_code", as_index=False)[value_col]
        .sum()
        .rename(columns={"_target_code": code_col})
    )

    # attach nuts code and name from reference table
    out = out.merge(ref_lookup, on=code_col, how="left")

    return out


def harmonize_two_tables(df_a, df_b, code_col="code", value_col_a="households", value_col_b="agriculture", nuts_col="nuts", name_col="name"):
    """
    Harmonize two hierarchical code tables to a common level.

    Parameters
    ----------
    df_a : pd.DataFrame
        First table with at least code_col and value_col_a.

    df_b : pd.DataFrame
        Second table with at least code_col and value_col_b.

    code_col : str, default "code"
        Name of the column containing the codes.

    value_col_a : str, default "households"
        Name of the value column in df_a.

    value_col_b : str, default "agriculture"
        Name of the value column in df_b.

    nuts_col : str, default "nuts"
        Name of the column containing the NUTS codes.

    name_col : str, default "name"
        Name of the column containing the region names.

    Returns
    -------
    tuple of (df_a_harmonized, df_b_harmonized, selected_codes)
        - df_a_harmonized: Harmonized version of df_a with columns: code_col, value_col_a, nuts_col, name_col.
        - df_b_harmonized: Harmonized version of df_b with columns: code_col, value_col_b, nuts_col, name_col.
        - selected_codes: List of tuples (nuts_code, name) for the selected NUTS codes after harmonization.
    """

    a = df_a.copy()
    b = df_b.copy()

    # repeat until stable
    while True:
        a_new = collapse_to_matching_codes(a, b, value_col=value_col_a, code_col=code_col, nuts_col=nuts_col)
        b_new = collapse_to_matching_codes(b, a_new, value_col=value_col_b, code_col=code_col, nuts_col=nuts_col)

        if set(a_new[code_col]) == set(a[code_col]) and set(b_new[code_col]) == set(b[code_col]):
            a, b = a_new, b_new
            break

        a, b = a_new, b_new

    # aggregate double nuts codes and sum them up
    a = a.groupby(nuts_col, as_index=False).agg({code_col: "first", name_col: "first", value_col_a: "sum"})
    b = b.groupby(nuts_col, as_index=False).agg({code_col: "first", name_col: "first", value_col_b: "sum"})


    selected_codes  = a["nuts"].dropna().unique().tolist()

    # make a tuple wit nuts-code and name based on selected_codes
    selected_codes = [(row[nuts_col], row[name_col]) for _, row in a[a[nuts_col].isin(selected_codes)].iterrows()]

    # drop column "code" from both tables
    a = a.drop(columns=[code_col])
    b = b.drop(columns=[code_col])

    return a, b, selected_codes


def selection_of_nuts_region(df_a, df_b, code_col="code", value_col_a="population", value_col_b="agriculture", nuts_col="nuts", name_col="name"):

    """
    Harmonize two hierarchical code tables to a common level.

    Parameters
    ----------
    df_a : pd.DataFrame
        First table with at least code_col and value_col_a.

    df_b : pd.DataFrame
        Second table with at least code_col and value_col_b.

    code_col : str, default "code"
        Name of the column containing the codes.

    value_col_a : str, default "population"
        Name of the value column in df_a.

    value_col_b : str, default "agriculture"
        Name of the value column in df_b.

    nuts_col : str, default "nuts"
        Name of the column containing the NUTS codes.

    name_col : str, default "name"
        Name of the column containing the region names.

    Returns
    -------
    tuple of (df_a_harmonized, df_b_harmonized, selected_codes)
        - df_a_harmonized: Harmonized version of df_a with columns: code_col, value_col_a, nuts_col, name_col.
        - df_b_harmonized: Harmonized version of df_b with columns: code_col, value_col_b, nuts_col, name_col.
        - selected_codes: List of tuples (nuts_code, name) for the selected NUTS codes after harmonization.
    """

    a = df_a.copy()
    b = df_b.copy()

    # filtering nuts codes that are present in both tables
    common_nuts = set(a[nuts_col].dropna().unique()).intersection(set(b[nuts_col].dropna().unique()))
    a = a[a[nuts_col].isin(common_nuts)].copy()
    b = b[b[nuts_col].isin(common_nuts)].copy()

    # for doubled nuts codes, sum them up
    a = a.groupby(nuts_col, as_index=False).agg({value_col_a: "sum"})
    b = b.groupby(nuts_col, as_index=False).agg({code_col: "first", name_col: "first", value_col_b: "sum"})

    # add code and name column of b to a
    a = a.merge(b[[nuts_col, code_col, name_col]], on=nuts_col, how="left", suffixes=("", "_b"))
    a.rename(columns={'population': 'households'}, inplace=True)


    selected_codes  = a["nuts"].dropna().unique().tolist()

    # make a tuple wit nuts-code and name based on selected_codes
    selected_codes = [(row[nuts_col], row[name_col]) for _, row in a[a[nuts_col].isin(selected_codes)].iterrows()]

    # drop column "code" from both tables
    a = a.drop(columns=[code_col])
    b = b.drop(columns=[code_col])

    return a, b, selected_codes


def industry_weights_all(codes, path_csv, path_nuts_regions, geom_col="geom"):
    """
    Read the Destatis industry CSV and return the total number of legal entities per NUTS region.

    Parameters
    ----------
    codes : list of tuples
        List of tuples containing (nuts_code, name) for the selected NUTS regions.

    path_csv : str or Path
        Path to the industry CSV file.

    path_nuts_regions : str or Path
        Path to the NUTS regions shapefile.

    geom_col : str, default "geom"
        Name of the column in the industry CSV that contains the geometry in WKT format.

    Returns
    -------
    pd.DataFrame
        DataFrame with columns:
        - nuts: NUTS code
        - name: region name
        - industry: total number of legal entities in the region
    """

    def _parse_geom(val):
        '''
        Parse a geometry value from the CSV, handling various formats and potential issues.
        
        Parameters
        ----------
        val : str or None
            The geometry value to parse, expected to be in WKT format or similar.
            
        Returns
        -------
        shapely.geometry.BaseGeometry or None
            The parsed geometry or None if parsing fails.
        '''
        if pd.isna(val):
            return None

        s = str(val).strip()
        if s == "" or s.lower() in {"nan", "none"}:
            return None

        if s.startswith("SRID="):
            s = s.split(";", 1)[1].strip()

        try:
            return wkt.loads(s)
        except Exception:
            return None
        
    # Create a DataFrame from the provided codes list
    selected_df = pd.DataFrame(codes, columns=["nuts", "name"])
    selected_df["nuts"] = selected_df["nuts"].astype(str).str.strip()
    selected_df["name"] = selected_df["name"].astype(str).str.strip()

    # Read NUTS regions
    nuts_regions = gpd.read_file(path_nuts_regions)
    nuts_de = nuts_regions[nuts_regions["CNTR_CODE"] == "DE"].copy()
    # Select only the NUTS regions that are in the provided codes list
    nuts_sel = nuts_de[nuts_de["NUTS_ID"].isin(selected_df["nuts"])].copy()


    # Read industry CSV
    industry_df = pd.read_csv(path_csv, sep=";", dtype=str, encoding="utf-8-sig")
    # Clean column names
    industry_df.columns = [c.strip() for c in industry_df.columns]
    # Filter Germany
    industry_df = industry_df[industry_df["Country"].astype(str).str.strip().isin(["Germany", "Deutschland"])].copy()
    # Keep only geometry column
    industry_df = industry_df[[geom_col]].copy()
    # Parse geometry column
    industry_df["geometry"] = industry_df[geom_col].apply(_parse_geom)
    # remove invalid geometries
    industry_df = industry_df.dropna(subset=["geometry"]).copy()
    # Create GeoDataFrame for industry points
    points = gpd.GeoDataFrame(industry_df, geometry="geometry", crs="EPSG:4326")

    # CRS of nuts polygons
    if nuts_sel.crs is None:
        nuts_sel = nuts_sel.set_crs("EPSG:4326")
    else:
        nuts_sel = nuts_sel.to_crs("EPSG:4326")

    # Perform spatial join to assign industry points to NUTS polygons
    joined_df = gpd.sjoin(points, nuts_sel, how="left", predicate="within")

    # Count the number of industry points per NUTS region
    counted_df = joined_df.groupby("NUTS_ID", as_index=False).size().rename(columns={"size": "industry"}).rename(columns={"NUTS_ID": "nuts"})

    # Merge in names from the provided codes list
    counted_df = counted_df.merge(selected_df, on="nuts", how="left")
    
    return counted_df


def read_industry_weights_csv_all(path, nuts_mapping, codes, region="nuts1"):
    """
    Read the Destatis industry CSV and return the area of industry per region.

    Parameters
    ----------
    path : str or Path
        Path to the industry CSV file.

    nuts_mapping : dict
        Mapping from original codes to NUTS codes.

    region : str, default "nuts1"
        Desired NUTS level for the output. Must be one of "nuts1", "nuts2", or "nuts3".

    Returns
    -------
    pd.DataFrame
        Columns:
        - code: original code from the CSV
        - name: region name
        - industry: area of industry
        - nuts: mapped NUTS code
    """


    df = pd.read_csv(
        Path(path),
        sep=";",
        header=None,
        skiprows=9,
        usecols=[1, 2, 6],
        names=["code", "name", "industry"],
        encoding="cp1252",
        dtype=str
    )

    # Clean code column
    df["code"] = df["code"].fillna("").astype(str).str.strip()
    # Remove empty / NaN-like codes
    df = df[(df["code"] != "") & (df["code"].str.lower() != "nan")].copy()
    # Clean code column to keep only numeric codes
    df = df[df["code"].astype(str).str.isnumeric()].copy()

    # Clean industry column
    df["industry"] = df["industry"].fillna("0").astype(str).str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    df["industry"] = pd.to_numeric(df["industry"], errors="coerce").fillna(0)
    df["industry"] = df["industry"].round().astype(int)
    if df["industry"].isna().any():
        raise ValueError("Some industry values could not be converted to numeric.")

    # save code-name lookup for later merging
    code_name_lookup = df[["code", "name"]].drop_duplicates()
    df_hier = df[["code", "industry"]].copy()

    # filter to the desired NUTS level
    if region == "nuts1":
        df_hier = select_hierarchy(df_hier, value_col="industry", level=region)
    elif region == "nuts2":
        df_hier = select_hierarchy(df_hier, value_col="industry", level=region)
    elif region == "nuts3":
        df_hier = select_hierarchy(df_hier, value_col="industry", level=region, code_to_nuts=nuts_mapping)

    # Merge back the names
    df_final = df_hier.merge(code_name_lookup, on="code", how="left")
    df_final = map_codes(df_final, nuts_mapping, code_col="code", new_code_col="nuts")

    # filter to only include rows with codes present in the provided codes list
    selected_codes = [code for code, _ in codes]
    df_final = df_final[df_final["nuts"].isin(selected_codes)].copy()

    # for doubled nuts codes, sum them up
    df_final = df_final.groupby("nuts", as_index=False).agg({"industry": "sum", "name": "first"})

    return df_final.reset_index(drop=True)


def read_gdp_xlsx(path, codes):
    """
    Read the Destatis GDP XLSX and return the GDP per region.

    Parameters
    ----------
    path : str or Path
        Path to the GDP XLSX file.

    codes : list of tuples
        List of tuples containing (nuts_code, name) for the selected NUTS regions.
        

    Returns
    -------
    pd.DataFrame
        Columns:
        - nuts: NUTS code
        - name: region name
        - industry: GDP value
    """

    # Read the Excel file
    df = pd.read_excel(Path(path),
                    sheet_name="1.1",
                    engine="openpyxl",
                    skiprows=6,        
                    header=None,          
                    usecols=[1, 38],   
                    names=["nuts", "industry"]
                    )

    # Clean columns
    df["nuts"] = df["nuts"].astype(str).str.strip()
    df["industry"] = pd.to_numeric(df["industry"], errors="coerce").fillna(0)

    # filtering to only include rows with codes present in the provided codes list and add names from codes list
    selected_codes = [code for code, _ in codes]
    df = df[df["nuts"].isin(selected_codes)].copy()
    name_lookup = pd.DataFrame(codes, columns=["nuts", "name"])
    df = df.merge(name_lookup, on="nuts", how="left")


    return df[["nuts", "name", "industry"]].reset_index(drop=True)



def weights(households_df, agriculture_df, industry_df):
    '''
    Combine the household, agriculture, and industry DataFrames into a single weights DataFrame.
    
    Parameters
    ----------
    households_df : pd.DataFrame
        DataFrame containing household weights with columns: nuts, name, households.
        
    agriculture_df : pd.DataFrame
        DataFrame containing agriculture weights with columns: nuts, name, agriculture.
        
        industry_df : pd.DataFrame
            DataFrame containing industry weights with columns: nuts, name, industry.
    
    Returns
    -------
    pd.DataFrame
        DataFrame containing the combined weights for each sector.
    '''

    # Merge the three DataFrames on the 'nuts' column, keeping all rows (outer join)
    weights_df = households_df[["nuts", "name", "households"]].merge(industry_df[["nuts", "industry"]], on="nuts", how="outer").merge(agriculture_df[["nuts", "agriculture"]], on="nuts", how="outer")

    # Fill NaN values with 0 for all sectors
    weights_df["households"] = weights_df["households"].fillna(0)
    weights_df["agriculture"] = weights_df["agriculture"].fillna(0)
    weights_df["industry"] = weights_df["industry"].fillna(0)

    return weights_df


def household_weights(data_household, HOUSEHOLD_FILE, region, nuts_mapping, path_nuts_regions):
    if data_household == 'number_of_households' or data_household == 'area_of_households' or data_household == 'base_area_of_households':
        households_df = read_household_weights_csv_all(HOUSEHOLD_FILE, region=region, nuts_mapping=nuts_mapping, data_household=data_household)

    if data_household == 'population':
        households_df = zensus_population(path=HOUSEHOLD_FILE, path_nuts_regions=path_nuts_regions, nuts_mapping=nuts_mapping, region=region)
    return households_df

def agriculture_weights(data_agriculture, AGRICULTURE_FILE, region, nuts_mapping):
    if data_agriculture == 'number_of_agriculture' or data_agriculture == 'area_of_agriculture' or data_agriculture == 'base_area_of_agriculture':
        agriculture_df = read_agriculture_weights_csv_all(AGRICULTURE_FILE, region=region, nuts_mapping=nuts_mapping, data_agriculture=data_agriculture)
    return agriculture_df

def industry_weights(data_industry, INDUSTRY_FILE, region, nuts_mapping, codes, path_nuts_regions):
    if data_industry == 'number_of_industry':
        industry_df = industry_weights_all(codes=codes, path_csv=INDUSTRY_FILE, path_nuts_regions=path_nuts_regions)

    if data_industry == 'area_of_industry':
        industry_df = read_industry_weights_csv_all(INDUSTRY_FILE, region=region, nuts_mapping=nuts_mapping, codes=codes)

    if data_industry == 'gdp':
        industry_df = read_gdp_xlsx(INDUSTRY_FILE, codes=codes)
    return industry_df
