"""
Uploads the monthly capacity parquet files (written by
scripts/calc_capacities.py into inputs/capacities/{Jahr_Monat}/*.parquet)
into Postgres.

The folder holds two different file shapes, so they go into two tables.
The VRE geometry has to stay a real PostGIS column: cosema/generation/vre.py
passes it to atlite's cutout.layout_from_capacity_list, which needs point
geometries (a plain to_sql would store them as WKB text).

Re-running only replaces the periods found under CAPACITIES_DIR (delete those
periods, then append); every other period already in the tables is kept, so
e.g. a historical 2020_03 can be added without re-uploading 2026_02.

- conv_capacities_{period}.parquet: one row per federal state (index
  "Region"), one column per conventional technology. No geometry. ->
  capacities_conventional (state, period, <technology columns>).
- {technology}_capacities_{state}_{period}.parquet: one row per 0.25 degree
  weather grid cell with the summed capacity (x, y, Capacity, geometry;
  GeoParquet, read via geopandas.read_parquet). -> capacities_vre
  (technology, state, period, x, y, Capacity, geometry as PostGIS point).
"""
import os
import re
from pathlib import Path

import geopandas as gpd
import pandas as pd
from sqlalchemy import inspect, text

from common import TARGET_SCHEMA, db_engine, ensure_schema, logger

CONV_TABLE = "capacities_conventional"
VRE_TABLE = "capacities_vre"

CONV_PATTERN = re.compile(r"^conv_capacities_(?P<period>\d{4}_\d{2})\.parquet$")
VRE_PATTERN = re.compile(
    r"^(?P<technology>.+)_capacities_(?P<state>[A-Z]{2,3})_(?P<period>\d{4}_\d{2})\.parquet$"
)


def main():
    base_dir = Path(os.environ["CAPACITIES_DIR"])
    engine = db_engine()
    ensure_schema(engine)

    conv_frames = []
    vre_frames = []

    for parquet_path in sorted(base_dir.glob("*/*.parquet")):
        conv_match = CONV_PATTERN.match(parquet_path.name)
        vre_match = VRE_PATTERN.match(parquet_path.name)

        if conv_match:
            df = pd.read_parquet(parquet_path)
            df.index.name = "state"
            df = df.reset_index()
            df["period"] = conv_match["period"]
            conv_frames.append(df)
            logger.info(f"Read {parquet_path} ({len(df)} rows, conventional)")

        elif vre_match:
            gdf = gpd.read_parquet(parquet_path)
            gdf["technology"] = vre_match["technology"]
            gdf["state"] = vre_match["state"]
            gdf["period"] = vre_match["period"]
            vre_frames.append(gdf)
            logger.info(
                f"Read {parquet_path} ({len(gdf)} rows, "
                f"{vre_match['technology']}/{vre_match['state']})"
            )

        else:
            logger.warning(f"Skipping {parquet_path}: doesn't match a known filename pattern")

    if not conv_frames and not vre_frames:
        raise FileNotFoundError(f"No matching */*.parquet files found under {base_dir}")

    if conv_frames:
        combined_conv = pd.concat(conv_frames, ignore_index=True)
        with engine.begin() as conn:
            _delete_periods(conn, CONV_TABLE, combined_conv["period"])
            combined_conv.to_sql(
                CONV_TABLE, conn, schema=TARGET_SCHEMA, if_exists="append", index=False
            )
        logger.info(f"{TARGET_SCHEMA}.{CONV_TABLE}: {len(combined_conv)} rows written")

    if vre_frames:
        combined_vre = pd.concat(vre_frames, ignore_index=True)
        with engine.begin() as conn:
            _delete_periods(conn, VRE_TABLE, combined_vre["period"])
            combined_vre.to_postgis(
                VRE_TABLE, conn, schema=TARGET_SCHEMA, if_exists="append", index=False
            )
        logger.info(f"{TARGET_SCHEMA}.{VRE_TABLE}: {len(combined_vre)} rows written")


def _delete_periods(conn, table, periods):
    """Remove the periods about to be re-uploaded, so the append that follows
    (same transaction) replaces exactly those and keeps all others."""
    if not inspect(conn).has_table(table, schema=TARGET_SCHEMA):
        return
    periods = sorted(set(periods))
    result = conn.execute(
        text(f'DELETE FROM "{TARGET_SCHEMA}"."{table}" WHERE period = ANY(:periods)'),
        {"periods": periods},
    )
    logger.info(f"{TARGET_SCHEMA}.{table}: {result.rowcount} old rows deleted for {periods}")


if __name__ == "__main__":
    main()
