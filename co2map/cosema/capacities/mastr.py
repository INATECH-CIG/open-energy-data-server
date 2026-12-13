# -*- coding: utf-8 -*-
"""
Created on Friday January 12 2024

@author: Tim Fürmann

Version: 1.0

Description: In this file a power plant list for Germany based on the MaStr
is created. Data is cleaned and filters for capacity, comissioning and decomissioning
can be applied. Furthermore regional identifiers can be added using different region
shapefiles. The resulting data is returned seperated in conventional and vre 
power plants and the per type capacities.
"""

import logging
import os

# Package for Parallelization
import dask

# Packages for Geometric Datamanipulation
import geopandas as gpd

# Packages for Datamanipulation
import numpy as np
import pandas as pd
import yaml
from dask import delayed
from dask.diagnostics import ProgressBar

# Package for Datadownload from the MaStr -- only used by
# calculate_total_capacities_for_cosema's update_mastr_db=True branch (local
# re-download into open-mastr's own SQLite), independent of get_pp_MaStr's
# read path below, which reads from cosema_inputs.
from open_mastr import Mastr
from sqlalchemy import create_engine

from cosema.input_output.db_engine import INPUTS_SCHEMA, get_engine

logger = logging.getLogger(__name__)

# Constants
CONFIG_PATH = "config.yaml"


# Load configurations
def load_config(config_path):
    # utf-8 explicitly: Windows would read the state names (ü) as cp1252
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


config = load_config(CONFIG_PATH)


# %% Internal Helper Functions used in the script
def _clean_names(string):
    """
    Removes umlauts from strings and replaces them with the letter+e convention
    :param string: string to remove umlauts from
    :return: unumlauted string
    """
    u = "ü".encode()
    U = "Ü".encode()
    a = "ä".encode()
    A = "Ä".encode()
    o = "ö".encode()
    O = "Ö".encode()
    ss = "ß".encode()

    if ~isinstance(string, str):
        return string

    string = string.encode()
    string = string.replace(u, b"ue")
    string = string.replace(U, b"Ue")
    string = string.replace(a, b"ae")
    string = string.replace(A, b"Ae")
    string = string.replace(o, b"oe")
    string = string.replace(O, b"Oe")
    string = string.replace(ss, b"ss")
    string = string.toUpperCase()

    string = string.decode("utf-8")
    return string


def _get_postcodes(crs):
    """
    Loads the list of postcodes for Germany from cosema_inputs.shapefile_postcodes
    (uploaded with upload/transfer_shapefiles.py).
    :crs string: coordinate system to use
    :return: postcodes
    """
    postcodes = gpd.read_postgis(
        f'SELECT plz, geometry FROM "{INPUTS_SCHEMA}".shapefile_postcodes',
        get_engine(),
        geom_col="geometry",
    )
    postcodes = postcodes.to_crs(crs)
    postcodes = postcodes.rename(columns={"plz": "Postleitzahl"})
    postcodes = postcodes.set_index("Postleitzahl")

    return postcodes


def _clean_default_data(pp_data, gen_types, decommissioning_date, state_points=None):
    """
    Function to clean the default data that is the same for all energy carrier
    fields in the MaStr. This includes cleaning location, types, capacity,
    commissioning and decommissioning data
    :pp_data dataframe: data to clean
    :gen_types dataframe: specific mapping of carrier names
    :state_points dict: Bundesland name -> point inside that state, used as
        location for units without coordinates and postcode (None: drop them)
    :return: postcodes
    """

    # Use unique energy carriers for the pp data list, spcified in gen_types
    # Create new column 'Type' with this energy carrier, default is 'Other'
    pp_data["Type"] = "Other"

    for carrier in pp_data["Energietraeger"].unique():
        # Since not all energy carriers are defined in the field Energietraeger, use
        # a specific mapping routine stored in a input .csv file (gen_types)
        if carrier in gen_types[gen_types["field"].notna()].index.unique():
            for _, row in gen_types.loc[carrier].iterrows():
                # An empty value in gen_types means "field is empty" (e.g. solar:
                # Technologie empty -> Solar). isin([nan]) doesn't reliably match
                # empty cells, so they are matched with isna() instead.
                if pd.isna(row["value"]):
                    field_matches = pp_data[row["field"]].isna()
                else:
                    field_matches = pp_data[row["field"]].isin([row["value"]])
                pp_data.loc[
                    (pp_data["Energietraeger"].isin([carrier])) & field_matches,
                    "Type",
                ] = row["converted"]
        else:
            pp_data.loc[
                (pp_data["Energietraeger"].isin([carrier])), "Type"
            ] = gen_types.loc[carrier, "converted"]

    # Define unique new 'capacity' columns in which the brutto capacity is stored, and if not accesible the netto capacity
    # drop data with missing capacity entries and convert from kW to MW
    pp_data.loc[
        pp_data["Nettonennleistung"].isnull(), "Nettonennleistung"
    ] = pp_data.loc[pp_data["Nettonennleistung"].isnull(), "Bruttoleistung"]
    pp_data["Nettonennleistung"] = pp_data["Nettonennleistung"] / 1000

    pp_data = pp_data.drop(pp_data[pp_data["Nettonennleistung"].isnull()].index, axis=0)

    pp_data.loc[pp_data["Bruttoleistung"].isnull(), "Bruttoleistung"] = pp_data.loc[
        pp_data["Bruttoleistung"].isnull(), "Nettonennleistung"
    ]
    pp_data["Bruttoleistung"] = pp_data["Bruttoleistung"] / 1000

    # Additional column where the difference between Brutto and Netto is stored
    pp_data["Capacity Difference"] = (
        pp_data["Bruttoleistung"] - pp_data["Nettonennleistung"]
    )

    # Get location of each generation unit based on longitude, latitude or plz data
    # drop from the total data set all data where no location information is given
    # use uniform labeling (x, y, postcode)

    # Since the export of 2026-12-10 the MaStR leaves out coordinates and
    # postcode of most large power plants (about 85 of 97 GW combustion), only
    # Bundesland is still given. Place those units on a point inside their
    # state, so they still count for the per-state sums.
    if state_points is not None and "Bundesland" in pp_data.columns:
        no_location = (
            (pp_data["Laengengrad"].isnull() | pp_data["Breitengrad"].isnull())
            & pp_data["Postleitzahl"].isnull()
        )
        points = pp_data.loc[no_location, "Bundesland"].map(state_points).dropna()
        pp_data.loc[points.index, "Laengengrad"] = points.map(lambda p: p.x)
        pp_data.loc[points.index, "Breitengrad"] = points.map(lambda p: p.y)
        if no_location.sum() > len(points):
            logger.warning(
                f"{no_location.sum() - len(points)} units without location and known "
                "Bundesland are dropped"
            )

    missing_locations = pp_data[
        (pp_data["Laengengrad"].isnull()) | (pp_data["Breitengrad"].isnull())
    ]

    # Get country postcode and location mapping only valid for Germany
    postcodes = _get_postcodes(config["MaStr"]["crs"])

    postcodes["Location"] = postcodes.representative_point()
    # x laengengrad longitude values
    postcodes["Laengengrad"] = postcodes["Location"].x
    # y breitengrad latitude values
    postcodes["Breitengrad"] = postcodes["Location"].y

    # Fill missing lat/ lon data using postal codes
    pp_data.loc[
        missing_locations["Laengengrad"].index, "Laengengrad"
    ] = missing_locations["Postleitzahl"].map(postcodes["Laengengrad"])
    pp_data.loc[
        missing_locations["Breitengrad"].index, "Breitengrad"
    ] = missing_locations["Postleitzahl"].map(postcodes["Breitengrad"])

    # Drop all without further locational information
    pp_data = pp_data.drop(
        missing_locations[missing_locations["Postleitzahl"].isnull()].index, axis=0
    )

    # Fill missing postal codes based on lat / lon entries
    missing_postcodes = pp_data.loc[pp_data["Postleitzahl"].isnull()]
    missing_postcodes = gpd.GeoDataFrame(
        missing_postcodes,
        geometry=gpd.points_from_xy(
            missing_postcodes["Laengengrad"], missing_postcodes["Breitengrad"]
        ),
        crs=config["MaStr"]["crs"],
    )
    missing_postcodes = missing_postcodes.to_crs(config["MaStr"]["crs"])
    # gpd.sjoin on an empty GeoDataFrame doesn't produce an "index_right"
    # column at all (nothing to join), so skip the join entirely when there's
    # nothing to fill (e.g. tech groups without missing postcodes).
    if not missing_postcodes.empty:
        # rename_axis(None): geopandas >= 1.0 names the joined index column
        # after the index ("Postleitzahl_right") instead of "index_right".
        missing_postcodes["Postleitzahl"] = gpd.sjoin(
            missing_postcodes, postcodes.rename_axis(None), how="inner", predicate="within"
        )["index_right"]
        pp_data.loc[pp_data["Postleitzahl"].isnull(), "Postleitzahl"] = missing_postcodes[
            "Postleitzahl"
        ]

    # Ignore all locations which have not be determined yet
    pp_data = pp_data[
        pp_data["Laengengrad"].notnull() & pp_data["Breitengrad"].notnull()
    ]

    # Clean power plant names by removing umlaute and replacing them with letter+e
    # (descriptive columns are only loaded with capacity_columns_only=False)
    for name_column in ["NameStromerzeugungseinheit", "WeicDisplayName", "Strasse"]:
        if name_column in pp_data.columns:
            pp_data[name_column] = pp_data[name_column].apply(_clean_names)

    # Map the betriebsstatus of the unit to english names, only relevant for newest updates
    has_unit_status = "EinheitBetriebsstatus" in pp_data.columns
    if has_unit_status:
        pp_data["EinheitBetriebsstatus"] = pp_data["EinheitBetriebsstatus"].map(
            {
                "In Betrieb": "on",
                "Endgültig stillgelegt": "off",
                "Vorübergehend stillgelegt": "temporarily off",
                "In Planung": "planned",
            }
        )

    # Map the betriebsstatus of the unit to english names, only relevant in case not activated plans would be considered
    pp_data["EinheitSystemstatus"] = pp_data["EinheitSystemstatus"].map(
        {
            "Aktiviert": "activated",
            "Deaktiviert": "deactivated",
            "Unvollständig": "incomplete",
        }
    )

    # Set the default decomissioning date based on different date fields in the database
    pp_data["Decommissioning"] = pp_data[
        pp_data.columns[
            pp_data.columns.isin(
                [
                    "DatumEndgueltigeStilllegung",
                    "DatumBeginnVoruebergehendeStilllegung",
                    "DatumBeginnVorlaeufigenOderEndgueltigenStilllegung",
                ]
            )
        ]
    ].min(skipna=True, axis=1)
    pp_data["Decommissioning"] = pp_data["Decommissioning"].fillna(
        decommissioning_date + pd.Timedelta(20 * 52, "W")
    )

    # Add unavailabilities and correct the decommissioning date for units that returned to the market
    pp_data_with_unavailabilities = pp_data[
        pp_data[
            ["DatumWiederaufnahmeBetrieb", "DatumBeendigungVorlaeufigenStilllegung"]
        ]
        .notna()
        .any(axis=1)
    ]

    pp_data["Unavailability Start"] = pd.NaT
    pp_data["Unavailability End"] = pd.NaT

    for idx, unit in pp_data_with_unavailabilities.iterrows():
        # out date = unit leaves market, return date = unit gets back into market
        out_date = unit["DatumBeginnVoruebergehendeStilllegung"]
        return_date = (
            unit[
                ["DatumWiederaufnahmeBetrieb", "DatumBeendigungVorlaeufigenStilllegung"]
            ]
            .astype("datetime64[ns]")
            .min(skipna=True)
        )

        # store unavailability period
        if out_date <= return_date:
            pp_data.loc[idx, "Unavailability Start"] = out_date
            pp_data.loc[idx, "Unavailability End"] = return_date
        else:
            pp_data.loc[idx, "Unavailability Start"] = out_date
            pp_data.loc[idx, "Unavailability End"] = out_date

        # correct decommissioning date based on return date
        if unit["Decommissioning"] <= return_date:
            decommissioning = (
                unit[
                    unit.index[
                        unit.index.isin(
                            [
                                "DatumEndgueltigeStilllegung",
                                "DatumBeginnVorlaeufigenOderEndgueltigenStilllegung",
                            ]
                        )
                    ]
                ]
                .astype("datetime64[ns]")
                .max(skipna=True)
            )
            if pd.isnull(decommissioning):
                pp_data.loc[idx, "Decommissioning"] = decommissioning_date
            else:
                pp_data.loc[idx, "Decommissioning"] = decommissioning

    # Set the status of a certain unit to on in case its is not decommissioned until
    # the decommissioning filter date
    if has_unit_status:
        pp_data.loc[
            pp_data["Decommissioning"] >= decommissioning_date, "EinheitBetriebsstatus"
        ] = "on"

    # Drop not needed columns
    pp_data = pp_data[
        pp_data.columns[
            ~pp_data.columns.isin(
                [
                    "Energietraeger",
                    "Hauptbrennstoff",
                    "WindAnLandOderAufSee",
                    "Technologie",
                    "ArtDerWasserkraftanlage",
                    "Bruttoleistung",
                    "DatumEndgueltigeStilllegung",
                    "DatumBeginnVoruebergehendeStilllegung",
                    "DatumWiederaufnahmeBetrieb",
                    "DatumBeendigungVorlaeufigenStilllegung",
                    "DatumBeginnVorlaeufigenOderEndgueltigenStilllegung",
                ]
            )
        ]
    ]

    # Rename all columns of interest to unique english names, fitting smard data
    pp_data = pp_data.rename(
        columns={
            "Nettonennleistung": "Capacity",
            "Laengengrad": "Longitude",
            "Breitengrad": "Latitude",
            "Postleitzahl": "Postal Code",
            "EinheitBetriebsstatus": "Unit Status",
            "EinheitSystemstatus": "System Status",
            "Weic": "EIC",
            "Kraftwerksnummer": "BNA",
            "NameStromerzeugungseinheit": "Power Plant Name",
            "WeicDisplayName": "EIC Name",
            "Strasse": "Adress",
            "Land": "Country",
            "Inbetriebnahmedatum": "Commissioning",
        }
    )

    return pp_data


def _clean_specific_data(pp_data):
    """
    Function to clean the specific data that is the not the same for all energy carrier
    fields in the MaStr. This includes cleaning data for Solar and Wind data, in
    particular the solar orientation and hub height for wind turbines, as well as
    specific power plant names.
    :pp_data dataframe: data to clean
    :return: postcodes
    """
    # Clean all unit names and store them, if no unit names there set nan
    try:
        pp_data["NameKraftwerk"] = pp_data["NameKraftwerk"].apply(_clean_names)

        pp_data = pp_data.rename(columns={"NameKraftwerk": "Unit Name"})

    except KeyError:
        pp_data["Unit Name"] = np.nan

    # Clean all block names and store them, if no block names there set nan
    try:
        pp_data["NameKraftwerksblock"] = pp_data["NameKraftwerksblock"].apply(
            _clean_names
        )

        pp_data = pp_data.rename(columns={"NameKraftwerksblock": "Block Name"})
    except KeyError:
        pp_data["Block Name"] = np.nan

    # Clean the orientation of solar panels, azimuth and slope, this is required
    # to have a better calculation of the power generation later on, default 180° and 35°
    # Add a value of 180 and 35 degree to all power plants as default, but take for solar plants
    # the values given in the MaStr this will have no influence for the results
    try:
        slope = pp_data["HauptausrichtungNeigungswinkel"].str.findall(r"\d+")
        slope = (
            pd.DataFrame({"0": slope.str[0], "1": slope.str[1]}, index=slope.index)
            .astype(float)
            .ffill(axis=1)
            .fillna(35.0)
        )
        pp_data["HauptausrichtungNeigungswinkel"] = slope.mean(axis=1)

        pp_data["Hauptausrichtung"] = (
            pp_data["Hauptausrichtung"]
            .map(config["MaStr"]["technologies"]["solar"]["azimuth mapping"])
            .fillna(180.0)
        )

        pp_data = pp_data.rename(
            columns={
                "HauptausrichtungNeigungswinkel": "Slope",
                "Hauptausrichtung": "Azimuth",
            }
        )

    except KeyError:
        pp_data["Azimuth"] = 180.0
        pp_data["Slope"] = 35.0

    # Clean the hub height of the wind turbines, default is 100m
    # Add a value of 100m to all power plants as default hub height, but take for wind plants
    # the values given in the MaStr this will have no influence for the results
    try:
        pp_data["Nabenhoehe"] = pp_data["Nabenhoehe"].fillna(100.0)

        pp_data = pp_data.rename(columns={"Nabenhoehe": "Height"})

    except KeyError:
        pp_data["Height"] = 100.0

    return pp_data


def _get_region_identifier(pp_data, shapefiles, closest=False):
    """
    Function for parallization using a subset of the pp_data and matches its
    location with the regions given as shapefiles.
    :pp_data geodataframe: data to match
    :shapefiles geodataframe: region location information
    :closest bool: returns closest shape
    :return: region_ids
    """
    # Loop over each power plant in the subset and match its location to one
    # of the regions given in the shapefiles, default: np.nan (no match)
    # Nan values are later good for filtering as not in region
    region_ids = {}
    for idx, pp in pp_data.iterrows():
        location = pp["geometry"]
        try:
            if closest:
                region_ids[idx] = location.distance(shapefiles.geometry).idxmin()
            else:
                region_ids[idx] = shapefiles.loc[
                    location.within(shapefiles.geometry).values
                ].index[0]
        except IndexError:
            region_ids[idx] = np.nan

    region_ids = pd.Series(region_ids)

    return region_ids


def _add_region_information(pp_data, shapefiles, closest=False):
    """
    Function for matching the location of power plants to the regions of interest
    given as input. This allows later to sum up the capacities for each region
    and power plant type and for filtering.
    :pp_data geodataframe: data to match
    :shapefiles geodataframe: region location information
    :closest bool: allows to return the closest shape
    :return: region_ids
    """
    # Define pp data as geodataframe to add region identifier
    pp_data = gpd.GeoDataFrame(
        pp_data,
        geometry=gpd.points_from_xy(pp_data["Longitude"], pp_data["Latitude"]),
        crs=config["MaStr"]["crs"],
    )

    # Use dask parallelization to increase matchign speed and use lower memory levels
    # therefore a reasonable stepsize is required to exploit the parallelization
    region_ids = []
    for idx in range(0, pp_data.shape[0], config["MaStr"]["dask"]["steps"]):
        region_ids.append(
            delayed(_get_region_identifier)(
                pp_data.iloc[idx : idx + config["MaStr"]["dask"]["steps"]],
                shapefiles,
                closest,
            )
        )

    with ProgressBar():
        print("Adding regional identifier to power plant list")
        region_ids = dask.compute(
            *region_ids,
            scheduler="threads",
            num_workers=config["MaStr"]["dask"]["workers"],
            threads_per_worker=config["MaStr"]["dask"]["threads"],
        )

        try:
            region_ids = pd.concat(region_ids)
        except ValueError:
            region_ids = pd.DataFrame()

    return region_ids


# The state shapes have no city states; their units count for the state
# around them (Hamburg lies between SH and NI and is put to SH).
CITY_STATE_TO_STATE = {
    "Berlin": "Brandenburg",
    "Bremen": "Niedersachsen",
    "Hamburg": "Schleswig-Holstein",
}


def _get_state_points(regions):
    """
    Map each Bundesland name (as in the MaStR) to a point inside its state
    shape, city states to the point of the state around them.
    :regions geoseries: state shapes indexed by NUTS id
    :return: dict
    """
    nuts_by_state = {v[3:]: k[3:] for k, v in config["nuts2_to_state"].items()}
    points = regions.representative_point()
    state_points = {
        name: points[nuts_by_state[abbr]]
        for name, abbr in config["states"].items()
        if nuts_by_state.get(abbr) in points.index
    }
    for city, state in CITY_STATE_TO_STATE.items():
        if state in state_points:
            state_points[city] = state_points[state]
    return state_points


def get_pp_MaStr(
    regions,
    default_decommissioning_date="2045-01-01",
    tech_groups=[
        "biomass",
        "combustion",
        "gsgk",
        "hydro",
        "nuclear",
        "solar",
        "storage",
        "wind",
    ],
    update_regions=False,
    closest=False,
    capacity_columns_only=False,
    locate_by_state=False,
):
    """
    Main function in which all the loading, updating and cleaning of the pp
    data is organized. Inputs are specified via a config file with all important
    settings, the shapes and tech_groups which allow to only load specific data.
    :shapefiles geodataframe: region location information
    :default_decommissioning_date str: default decommissiononing timepoint
    :tech_groups list: list of the technology groups in the MaStr which should used
    :update_regions bool: update region identifier
    :closest bool: method used to update regions
    :capacity_columns_only bool: load only the columns the capacity sums need
        (type, capacity, location, status and dates) and skip names, addresses,
        EIC, solar orientation and hub height -- these never reach the capacity
        files but take most of the memory for millions of solar units
    :locate_by_state bool: keep units without coordinates and postcode by
        placing them inside their Bundesland (fine for per-state sums, too
        coarse for the VRE weather grid)
    :return: pp_data
    """

    # Get unique MaStr specific carrier mapping, that is required to have a unique identification
    # of the generation types
    gen_types = pd.read_sql(f"SELECT * FROM {INPUTS_SCHEMA}.mastr_gen_types", get_engine())
    gen_types = gen_types.set_index("resource")

    # Convert default decommissioning date to timestamp
    default_decommissioning_date = pd.Timestamp(default_decommissioning_date)

    # MaStR tables (uploaded into cosema_inputs.{tech}_extended) live in the
    # same Postgres DB as everything else -- no separate connection needed.
    # Optional: read straight from an open-mastr SQLite file instead (env
    # MASTR_SQLITE_PATH), e.g. if the DB copy is incomplete.
    mastr_sqlite_path = os.environ.get("MASTR_SQLITE_PATH")
    if mastr_sqlite_path:
        logger.info(f"Reading MaStR from SQLite file {mastr_sqlite_path}")
        mastr_engine = create_engine(f"sqlite:///{mastr_sqlite_path}")
        table_prefix = ""
    else:
        mastr_engine = get_engine()
        table_prefix = f'"{INPUTS_SCHEMA}".'

    # Columns of interest: selecting only these at the SQL level (rather than loading
    # every column and filtering afterwards) keeps peak memory manageable for large
    # tables such as solar_extended (millions of rows or many columns can otherwise
    # exceed available RAM during the pandas/SQL merge, see MemoryError on load).
    desired_columns = [
        "WindAnLandOderAufSee",
        "Land",
        "Energietraeger",
        "Technologie",
        "Hauptbrennstoff",
        "ArtDerWasserkraftanlage",
        "Weic",
        "WeicDisplayName",
        "Kraftwerksnummer",
        "EinheitMastrNummer",
        "NameKraftwerk",
        "NameKraftwerksblock",
        "EinheitBetriebsstatus",
        "NameStromerzeugungseinheit",
        "Inbetriebnahmedatum",
        "DatumEndgueltigeStilllegung",
        "Postleitzahl",
        "Strasse",
        "Laengengrad",
        "Breitengrad",
        "Bruttoleistung",
        "Nettonennleistung",
        "Nabenhoehe",
        "Hauptausrichtung",
        "HauptausrichtungNeigungswinkel",
        "DatumBeginnVoruebergehendeStilllegung",
        "DatumBeendigungVorlaeufigenStilllegung",
        "DatumWiederaufnahmeBetrieb",
        "DatumBeginnVorlaeufigenOderEndgueltigenStilllegung",
        "EinheitSystemstatus",
    ]
    if locate_by_state:
        desired_columns.append("Bundesland")
    if capacity_columns_only:
        descriptive_columns = {
            "Land",
            "Weic",
            "WeicDisplayName",
            "Kraftwerksnummer",
            "NameKraftwerk",
            "NameKraftwerksblock",
            "EinheitBetriebsstatus",
            "NameStromerzeugungseinheit",
            "Strasse",
            "Nabenhoehe",
            "Hauptausrichtung",
            "HauptausrichtungNeigungswinkel",
        }
        desired_columns = [c for c in desired_columns if c not in descriptive_columns]

    # Date columns need to be parsed explicitly: unlike pd.read_sql(sql=<table name>, ...)
    # (which used SQLAlchemy table reflection to infer column types), a raw SELECT query
    # gets these back as plain text from SQLite, so pandas would otherwise leave them as
    # strings instead of datetimes.
    date_columns = [
        "Inbetriebnahmedatum",
        "DatumEndgueltigeStilllegung",
        "DatumBeginnVoruebergehendeStilllegung",
        "DatumBeendigungVorlaeufigenStilllegung",
        "DatumWiederaufnahmeBetrieb",
        "DatumBeginnVorlaeufigenOderEndgueltigenStilllegung",
    ]

    # Pre-filter in SQL with the same conditions that get applied in pandas
    # further down (activated, commissioning date set, capacity >= threshold,
    # net capacity falling back to gross), so rows that would be dropped anyway
    # never get loaded (about a quarter of the rows, less memory and run time).
    # The pandas filters stay as they are; this only removes rows earlier.
    threshold_kw = float(config["MaStr"]["capacity threshold"]) * 1000
    prefilter_sql = (
        f"""WHERE "EinheitSystemstatus" = 'Aktiviert'"""
        f""" AND "Inbetriebnahmedatum" IS NOT NULL"""
        f""" AND COALESCE("Nettonennleistung", "Bruttoleistung") >= {threshold_kw}"""
    )

    # Load powerplant data from MaStr for specific technology groups
    # Use dask parallelization to increase data loading
    pp_data = []
    for tech in tech_groups:
        table_name = f'{table_prefix}"{tech}_extended"'

        # Not every technology table has all desired columns (e.g. only wind_extended
        # has Nabenhoehe), so restrict the SELECT to columns that actually exist there
        existing_columns = pd.read_sql(
            f"SELECT * FROM {table_name} LIMIT 0", con=mastr_engine
        ).columns
        select_columns = [c for c in desired_columns if c in existing_columns]
        columns_sql = ", ".join(f'"{c}"' for c in select_columns)
        select_date_columns = [c for c in date_columns if c in select_columns]

        pp_data.append(
            delayed(pd.read_sql)(
                sql=f"SELECT {columns_sql} FROM {table_name} {prefilter_sql}",
                con=mastr_engine,
                parse_dates=select_date_columns,
            )
        )

    with ProgressBar():
        print("Loading data from MaStr")
        pp_data = dask.compute(
            *pp_data,
            scheduler="threads",
            num_workers=config["MaStr"]["dask"]["workers"],
            threads_per_worker=config["MaStr"]["dask"]["threads"],
        )

        pp_data = pd.concat(pp_data)

    MaStr_columns = pp_data.columns[pp_data.columns.isin(desired_columns)]
    pp_data = pp_data[MaStr_columns]
    pp_data = pp_data.reset_index(drop=True)

    # The SEE number is unique per unit, but an interrupted chunked upload can
    # leave rows twice in the DB copy, which breaks the .loc assignments in
    # _clean_default_data.
    duplicated = pp_data["EinheitMastrNummer"].duplicated()
    if duplicated.any():
        logger.warning(f"Dropping {duplicated.sum()} duplicate MaStR units (same EinheitMastrNummer)")
        pp_data = pp_data[~duplicated]

    # Use the unique SEE MastrNr as identifier
    pp_data = pp_data.rename(columns={"EinheitMastrNummer": "SEE"}).set_index("SEE")

    # The MaStR renamed these catalog values (export of 2026-12-10); map them
    # back to the names mastr_gen_types knows, otherwise no unit counts as wind.
    if "WindAnLandOderAufSee" in pp_data.columns:
        pp_data["WindAnLandOderAufSee"] = pp_data["WindAnLandOderAufSee"].replace(
            {
                "Windenergie an Land": "Windkraft an Land",
                "Windenergie auf See": "Windkraft auf See",
            }
        )

    state_points = _get_state_points(regions) if locate_by_state else None

    # Clean the default data that is for all energy carriers given
    pp_data = _clean_default_data(
        pp_data, gen_types, default_decommissioning_date, state_points
    )

    # Clean specific data that is not given for all energy carriers given
    # (only names, solar orientation and hub height -- not needed for capacities)
    if not capacity_columns_only:
        pp_data = _clean_specific_data(pp_data)

    # Fill all none and na values with np.nan this allows filtering
    pp_data = pp_data.fillna(value=np.nan)

    # Filter for capacitiy entries larger than a certaion threshold (100 kw by default)
    pp_data = pp_data[pp_data["Capacity"] >= config["MaStr"]["capacity threshold"]]

    # Remove all untis without a commissioning date, these are mainly units which are In Planung
    pp_data = pp_data[pp_data["Commissioning"].notna()]

    # Filter for power plant unit status, use only power plants with an unit status 'on'
    # pp_data = pp_data[pp_data["Unit Status"].isin(["on"])]

    # Filter for power plant system status, use only power plants with an activated system status
    pp_data = pp_data[pp_data["System Status"].isin(["activated"])]

    # Add region identifier based on shapefiles if desired
    if update_regions:
        pp_data["Region Identifier"] = _add_region_information(
            pp_data=pp_data, shapefiles=regions, closest=closest
        )

    return pp_data


def calculate_total_capacities_for_cosema(
    start_date,
    end_date,
    freq="M",
    conv_tech_groups=[
        "biomass",
        "combustion",
        "gsgk",
        "hydro",
        "nuclear",
        "storage",
    ],
    vre_tech_groups=["solar", "wind"],
    update_mastr_db=False,
    overwrite=False,
    out_dir="inputs/capacities",
):
    """
    Main function in which all the loading, updating and cleaning of the pp
    data is organized. Inputs are specified via a config file with all important
    settings, the shapes and tech_groups which allow to only load specific data.

    :start_date pd.Timestamp: date from which powerplants should be filtered
    :end_date pd.Timestamp: date until which powerplants should be filtered
    :freg str: frequency with which powerplants should be filtered
    :decomission_date pd.Timestamp: date at which the power plants should be decomissioned
    :update_mastr_db bool: update database (MaStr)
    :overwrite bool: recalculate months whose files already exist
    :out_dir str: folder that gets one subfolder per month ({YYYY_MM})

    :return: pp_data_conventional_per_type, pp_data_vre_per_type
    """

    default_decommissioning_date = config["MaStr"]["default"]["decommissioning date"]

    # remove tz info from start and end
    start_date = start_date.tz_localize(None)
    end_date = end_date.tz_localize(None)

    nuts2_to_state = config["nuts2_to_state"]
    nuts2_to_state = {k[3:]: v[3:] for k, v in nuts2_to_state.items()}

    # State shapes from cosema_inputs.shapefile_states (uploaded with
    # upload/transfer_shapefiles.py).
    regions = gpd.read_postgis(
        f'SELECT * FROM "{INPUTS_SCHEMA}".shapefile_states', get_engine(), geom_col="geometry"
    )
    regions = regions.to_crs(config["MaStr"]["crs"])
    regions = regions.set_index(config["Shapefiles"]["states"]["identifier"])[
        "geometry"
    ]

    if update_mastr_db:
        logger.info("Updating MaStr database")
        db_MaStr = Mastr()
        db_MaStr.download()

    # Get all conventional generation from the MaStr and set region identifier
    # to closest location (all units are considered independent whether they are
    # located within Germany or not)
    powerplants_conv = get_pp_MaStr(
        regions=regions,
        default_decommissioning_date=default_decommissioning_date,
        tech_groups=conv_tech_groups,
        update_regions=True,
        closest=True,
        capacity_columns_only=True,
        locate_by_state=True,
    )

    powerplants_vre = get_pp_MaStr(
        regions=regions,
        default_decommissioning_date=default_decommissioning_date,
        tech_groups=vre_tech_groups,
        update_regions=True,
        closest=False,
        capacity_columns_only=True,
    )

    # calculate conventional and VRE capacities per type
    # One date per period end, same dates as pd.date_range(freq="M") gave
    # before. Built via period_range because pandas 3 rejects freq="M" for
    # date_range and pandas < 2.2 doesn't know its replacement "ME".
    dates = (
        pd.period_range(start=start_date, end=end_date, freq=freq)
        .to_timestamp(how="end")
        .normalize()
    )
    dates = dates[(dates >= start_date) & (dates <= end_date)]

    logger.info("Calculating conventional capacities per type")
    for date in dates:
        path = f"{out_dir}/{date.strftime('%Y_%m')}"

        if not os.path.exists(path):
            os.makedirs(path)

        # The conv file is written last (see end of loop), so it marks a
        # complete month -- an aborted run picks up at the first unfinished one.
        conv_file = f"{path}/conv_capacities_{date.strftime('%Y_%m')}.parquet"
        if os.path.exists(conv_file) and not overwrite:
            logger.info(
                f"Capacities are already calculated for {date}, skipping calculation"
            )
            continue

        pp_data = powerplants_conv.copy()
        pp_data = pp_data[
            ~pp_data["Type"].isin(["Solar", "Wind Onshore", "Wind Offshore"])
        ]

        # Filter for a commisioning year larger equal than start date and decommissioning year smaller equal than end date
        pp_data = pp_data[pp_data["Commissioning"] <= date]
        pp_data = pp_data[pp_data["Decommissioning"] >= date + pd.DateOffset(months=1)]

        # Sum the capacities to per type generation, either with region identifiers or without
        pp_data_per_type = (
            pp_data[["Capacity", "Type", "Region Identifier"]]
            .groupby(["Type", "Region Identifier"])
            .sum()
        )

        pp_data_per_type["Region"] = pp_data_per_type.index.get_level_values(1).map(
            nuts2_to_state
        )

        # make a dataframe with states as index and columns as technologies and capacities as values
        pp_data_per_type = pp_data_per_type.pivot_table(
            index="Region", columns="Type", values="Capacity"
        )

        # fill nan values with 0
        pp_data_per_type = pp_data_per_type.fillna(0)
        # round to 3 significant digits
        pp_data_per_type = pp_data_per_type.round(3)

        # %% calculate VRE capacities per type
        pp_data_vre = powerplants_vre.copy()
        pp_data_vre = pp_data_vre[
            pp_data_vre["Type"].isin(["Solar", "Wind Onshore", "Wind Offshore"])
        ]

        # Filter for a commisioning year larger equal than start date and decommissioning year smaller equal than end date
        pp_data_vre = pp_data_vre[pp_data_vre["Commissioning"] <= date]
        pp_data_vre = pp_data_vre[
            pp_data_vre["Decommissioning"] >= date + pd.DateOffset(months=1)
        ]

        pp_data_vre["Region Identifier"] = pp_data_vre["Region Identifier"].map(
            nuts2_to_state
        )

        # Filter all powerplants for region and technology and store for each month
        # their capacity in seperate files. The dataframe should contain the following
        # columns: plz, longitude, latitude, capacity
        pp_data_vre = pp_data_vre[
            ["Type", "Longitude", "Latitude", "Capacity", "Region Identifier"]
        ]
        pp_data_vre = pp_data_vre.rename(columns={"Longitude": "x", "Latitude": "y"})

        # Sum capacities per state and 0.25 degree weather grid cell instead of
        # storing every single plant (~4.5 million rows per month for solar).
        # cutout.layout_from_capacity_list sums per grid cell anyway, so the
        # VRE generation stays identical (checked for 2026_02, all technologies
        # and states). Ties go to the upper cell, matching atlite's snapping --
        # np.round (ties to even) put a few plants into the neighbouring cell.
        pp_data_vre["x"] = np.floor(pp_data_vre["x"] * 4 + 0.5) / 4
        pp_data_vre["y"] = np.floor(pp_data_vre["y"] * 4 + 0.5) / 4
        pp_data_vre = pp_data_vre.groupby(
            ["Region Identifier", "Type", "x", "y"], as_index=False
        )["Capacity"].sum()

        pp_data_vre = pp_data_vre.set_index(["Region Identifier", "Type"], drop=False)
        pp_data_vre = gpd.GeoDataFrame(
            pp_data_vre,
            geometry=gpd.points_from_xy(
                pp_data_vre["x"], pp_data_vre["y"], crs=config["MaStr"]["crs"]
            ),
        )

        # Store data to file
        for idx in pp_data_vre.index.unique():
            region = idx[0]
            # continue if region is nan
            if pd.isna(region):
                continue
            carrier = idx[1].lower()

            if carrier == "wind offshore":
                carrier = "wind_offshore"
            elif carrier == "wind onshore":
                carrier = "wind_onshore"

            # [idx] keeps a GeoDataFrame even if a state has only one grid cell
            temp_df = pp_data_vre.loc[[idx]].reset_index(drop=True)
            temp_df = temp_df.drop(columns=["Type", "Region Identifier"])

            temp_df.to_parquet(
                f"{path}/{carrier}_capacities_{region}_{date.strftime('%Y_%m')}.parquet"
            )

        # written last: marks the month as complete (see skip check above)
        pp_data_per_type.to_parquet(conv_file)

        logger.info(f"Capacities for {date} are calculated and stored")
