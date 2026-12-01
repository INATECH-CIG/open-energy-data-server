"""
DBClient: reads and writes all time series of the CO2-Map in the OEDS
Postgres/TimescaleDB database.

Original implementation: Nick Harder, University of Freiburg, 2023.

Results are written to the schema `cosema`, one table per `measurement`.
Tables are created dynamically: write_df() infers the columns from the tag
dict + dataframe columns and creates/extends the table as needed. This
matters because write_df is also called directly (not just through
DBClient's own methods) from cosema/ingestion/entsoe.py with varying
measurement/tag combinations.

The ENTSO-E inputs (generation per type, demand, cross-border flows) are not
downloaded by the map itself but read from the tables of the OEDS ENTSO-E
crawler ("Zonal_Generation_Raw", "Zonal_Demand_Raw",
"Cross_Border_Physical_Flows_Bidding_Zones_Raw") in the same Postgres
instance:
- from 2026-07-21 on: schema entsoe_raw (filled continuously),
- before that: the yearly archive schemas "<year>_raw" (2020_raw ...
  2026_raw, one UTC year each).
The three query methods pick the schema(s) per time window, see
_entsoe_sources(). cosema/input_output/oeds_zones.py maps the ENTSO-E
bidding zones to countries.
"""
import logging
import traceback

logger = logging.getLogger(__name__)

import pandas as pd
import yaml
from sqlalchemy import create_engine, text

from cosema.input_output.db_engine import INPUTS_SCHEMA, get_engine
from cosema.input_output.gap_filling import (
    cross_border_rules_unilateral,
    default_rules,
    find_gaps,
    germany_rules,
)
from cosema.input_output.oeds_zones import zones_for_country
from cosema.regions import BUSES, OFFSHORE_STATES

gen_types_df = pd.read_sql(
    f"SELECT * FROM {INPUTS_SCHEMA}.gen_types_and_emission_factors", get_engine()
)
ALLOW_NEGATIVE_GENERATION = list(
    gen_types_df[gen_types_df["is_storage"]]["entsoe"].unique()
)
GEN_TYPES = gen_types_df["entsoe"].unique()

with open("config.yaml", "r") as f:
    config = yaml.safe_load(f)


def _quote_ident(name: str) -> str:
    """Double-quote a Postgres identifier, escaping embedded quotes."""
    return '"' + name.replace('"', '""') + '"'


def _infer_freq_or_default(index, default: str = "1h") -> str:
    """pd.infer_freq() raises ValueError with fewer than 3 points. entsoe_raw
    can be gappy enough for that (e.g. a 24h window with almost no data),
    and the error would abort before find_gaps() gets a chance to
    reconstruct the missing hours from prior weeks, which is the whole
    point of fill_gaps=True. Falling back to hourly (the data's native
    resolution) lets the gap-filling proceed."""
    if len(index) < 3:
        return default
    return pd.infer_freq(index) or default


class DBClient:
    def __init__(
        self,
        database_name,
        host="localhost",
        port=5432,
        username="postgres",
        password="postgres",
        time_zone="UTC",
        schema="cosema",
    ):
        self.time_zone = time_zone
        self.schema = schema

        self.engine = create_engine(
            f"postgresql+psycopg2://{username}:{password}@{host}:{port}/{database_name}"
        )
        with self.engine.begin() as conn:
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {_quote_ident(schema)}"))
            conn.execute(text("CREATE EXTENSION IF NOT EXISTS timescaledb"))

        # (table, column) pairs already known to exist -- avoids an ALTER TABLE
        # round-trip on every single write_df call once a table has stabilized.
        self._known_columns = set()

        # OEDS-side metadata, cached on first use -- see _entsoe_sources().
        # Fixed within a process lifetime: column names per (schema, table),
        # and the first timestamp per entsoe_raw table.
        self._oeds_columns = {}
        self._oeds_live_start = {}

    def _ensure_table(self, measurement: str, tag_columns: list, value_columns: list):
        schema_q = _quote_ident(self.schema)
        table_q = _quote_ident(measurement)
        all_columns = list(tag_columns) + list(value_columns)

        missing = [
            c for c in all_columns if (measurement, c) not in self._known_columns
        ]
        if not missing:
            return

        with self.engine.begin() as conn:
            conn.execute(
                text(
                    f"CREATE TABLE IF NOT EXISTS {schema_q}.{table_q} "
                    f'("time" TIMESTAMPTZ NOT NULL)'
                )
            )
            conn.execute(
                text(
                    "SELECT create_hypertable(:table, 'time', if_not_exists => TRUE)"
                ),
                {"table": f"{self.schema}.{measurement}"},
            )
            for column in tag_columns:
                if (measurement, column) in self._known_columns:
                    continue
                conn.execute(
                    text(
                        f"ALTER TABLE {schema_q}.{table_q} "
                        f"ADD COLUMN IF NOT EXISTS {_quote_ident(column)} TEXT"
                    )
                )
            for column in value_columns:
                if (measurement, column) in self._known_columns:
                    continue
                conn.execute(
                    text(
                        f"ALTER TABLE {schema_q}.{table_q} "
                        f"ADD COLUMN IF NOT EXISTS {_quote_ident(column)} DOUBLE PRECISION"
                    )
                )

        self._known_columns.update((measurement, c) for c in all_columns)

    def write_df(self, df: pd.DataFrame, measurement: str, tags: dict):
        if df.empty:
            return

        tags = tags or {}
        value_columns = list(df.columns)
        self._ensure_table(
            measurement, tag_columns=list(tags.keys()), value_columns=value_columns
        )

        insert_df = df.copy()
        insert_df.index.name = "time"
        insert_df = insert_df.reset_index()
        for key, value in tags.items():
            insert_df[key] = value

        # A re-run must replace existing rows with the same timestamp and
        # tags; a plain append would keep every re-run as an extra row, and
        # the SUM/AVG in _read_aggregated would then multiply or blend old
        # and new values. So matching rows are deleted before the insert.
        #
        # write_vre_data writes "Generation [MW]" and "reg_factor" as two
        # separate write_df calls for the same time and tags; they never
        # share a physical row (each row has exactly one of the two columns
        # set, the other NULL). The delete is therefore guarded on the
        # table's *other* value columns being NULL: a Generation write only
        # deletes rows where reg_factor is NULL and vice versa, so the two
        # writes don't clobber each other. For single-value-column tables
        # (per_unit_gen, reg_generation, ...) there are no "other" columns,
        # the guard is always true and every matching row -- including rows
        # with a legitimately NULL value -- gets replaced.
        with self.engine.connect() as conn:
            table_columns = conn.execute(
                text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = :schema AND table_name = :table "
                    "AND data_type = 'double precision'"
                ),
                {"schema": self.schema, "table": measurement},
            ).scalars().all()
        other_value_columns = [c for c in table_columns if c not in value_columns]

        times = list(pd.DatetimeIndex(insert_df["time"]).to_pydatetime())
        conditions = [
            '"time" >= :t_min',
            '"time" <= :t_max',
            '"time" = ANY(CAST(:times AS timestamptz[]))',
        ]
        params = {"t_min": min(times), "t_max": max(times), "times": times}
        for i, (key, value) in enumerate(tags.items()):
            conditions.append(f"{_quote_ident(key)} = :tag_{i}")
            params[f"tag_{i}"] = str(value)
        if other_value_columns:
            other_null = " AND ".join(f"{_quote_ident(c)} IS NULL" for c in other_value_columns)
            conditions.append(f"({other_null})")

        with self.engine.begin() as conn:
            conn.execute(
                text(
                    f"DELETE FROM {_quote_ident(self.schema)}.{_quote_ident(measurement)} "
                    f"WHERE {' AND '.join(conditions)}"
                ),
                params,
            )
            insert_df.to_sql(
                measurement,
                conn,
                schema=self.schema,
                if_exists="append",
                index=False,
                method="multi",
            )

    def _table_exists(self, measurement: str) -> bool:
        with self.engine.connect() as conn:
            result = conn.execute(
                text("SELECT to_regclass(:full_name)"),
                {"full_name": f"{self.schema}.{measurement}"},
            ).scalar()
        return result is not None

    def _where_clause(self, filters: dict, start: pd.Timestamp, end: pd.Timestamp):
        where_clauses = ['"time" >= :start', '"time" <= :end']
        params = {"start": start.to_pydatetime(), "end": end.to_pydatetime()}
        for i, (key, value) in enumerate(filters.items()):
            param_name = f"filter_{i}"
            where_clauses.append(f"{_quote_ident(key)} = :{param_name}")
            params[param_name] = value
        return " AND ".join(where_clauses), params

    def _read_raw(
        self,
        measurement: str,
        value_column: str,
        filters: dict,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        """Plain SELECT of one value column, filtered by tag equality + time range.
        No server-side aggregation."""
        if not self._table_exists(measurement):
            return pd.DataFrame(columns=[value_column])

        schema_q = _quote_ident(self.schema)
        table_q = _quote_ident(measurement)
        value_q = _quote_ident(value_column)
        where_sql, params = self._where_clause(filters, start, end)

        query = (
            f'SELECT "time", {value_q} FROM {schema_q}.{table_q} '
            f'WHERE {where_sql} ORDER BY "time"'
        )
        with self.engine.connect() as conn:
            df = pd.read_sql(text(query), conn, params=params, index_col="time")
        if df.empty:
            # an empty resultset has no rows to infer a dtype from, so
            # pandas gives it a plain Index -- force a tz-aware DatetimeIndex
            # so callers can still call .tz_convert() on the (empty) result.
            df.index = pd.DatetimeIndex([], tz="UTC", name="time")
        return df

    def _read_aggregated(
        self,
        measurement: str,
        value_column: str,
        filters: dict,
        start: pd.Timestamp,
        end: pd.Timestamp,
        agg: str,
    ) -> pd.DataFrame:
        """Hourly aggregation (time_bucket('1 hour', ...)) with mean or sum."""
        if not self._table_exists(measurement):
            return pd.DataFrame(columns=[value_column])

        agg_fn = {"avg": "AVG", "sum": "SUM"}[agg]
        schema_q = _quote_ident(self.schema)
        table_q = _quote_ident(measurement)
        value_q = _quote_ident(value_column)
        where_sql, params = self._where_clause(filters, start, end)

        query = (
            f'SELECT time_bucket(\'1 hour\', "time") AS "time", '
            f'{agg_fn}({value_q}) AS {value_q} '
            f"FROM {schema_q}.{table_q} WHERE {where_sql} "
            f'GROUP BY 1 ORDER BY 1'
        )
        with self.engine.connect() as conn:
            df = pd.read_sql(text(query), conn, params=params, index_col="time")
        if df.empty:
            df.index = pd.DatetimeIndex([], tz="UTC", name="time")
        return df

    def _oeds_table_columns(self, schema: str, table: str) -> set:
        """Column names of an OEDS table, empty set if it doesn't exist."""
        key = (schema, table)
        if key not in self._oeds_columns:
            with self.engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema = :schema AND table_name = :table"
                    ),
                    {"schema": schema, "table": table},
                )
                self._oeds_columns[key] = {r[0] for r in rows}
        return self._oeds_columns[key]

    def _oeds_live_start_time(self, table: str):
        """First timestamp in entsoe_raw.<table> (OEDS's live crawler), or None
        if that table is missing or empty."""
        if table not in self._oeds_live_start:
            live_start = None
            if self._oeds_table_columns("entsoe_raw", table):
                with self.engine.connect() as conn:
                    live_start = conn.execute(
                        text(f'SELECT min("time") FROM entsoe_raw.{_quote_ident(table)}')
                    ).scalar()
            self._oeds_live_start[table] = (
                None if live_start is None else pd.Timestamp(live_start).tz_convert("UTC")
            )
        return self._oeds_live_start[table]

    def _entsoe_sources(self, table: str, start: pd.Timestamp, end: pd.Timestamp) -> list:
        """Split [start, end] into (schema, seg_start, seg_end, end_inclusive)
        pieces for the same ENTSO-E table across OEDS schemas:
        - from the first timestamp of entsoe_raw.<table> on: entsoe_raw only
          (the live crawler -- also where it overlaps the yearly archive),
        - before that: the yearly archive schema "<year>_raw" (2020_raw,
          2021_raw, ...), each holding exactly one UTC calendar year.
        Windows crossing a year boundary (gap filling loads two weeks before
        the requested start) get one piece per schema. Pieces whose schema or
        table doesn't exist are dropped -- those hours then show up as gaps."""
        start = start.tz_convert("UTC")
        end = end.tz_convert("UTC")
        live_start = self._oeds_live_start_time(table)

        # archive part: [start, end] if entirely before live_start, else
        # [start, live_start) -- live_start itself belongs to entsoe_raw
        if live_start is None or end < live_start:
            archive_end, archive_inclusive = end, True
        else:
            archive_end, archive_inclusive = live_start, False

        sources = []
        for year in range(start.year, archive_end.year + 1):
            seg_start = max(start, pd.Timestamp(f"{year}-01-01", tz="UTC"))
            next_year = pd.Timestamp(f"{year + 1}-01-01", tz="UTC")
            if next_year <= archive_end:
                seg_end, inclusive = next_year, False
            else:
                seg_end, inclusive = archive_end, archive_inclusive
            if seg_start < seg_end or (inclusive and seg_start == seg_end):
                sources.append((f"{year}_raw", seg_start, seg_end, inclusive))
        if live_start is not None and end >= live_start:
            sources.append(("entsoe_raw", max(start, live_start), end, True))

        return [s for s in sources if self._oeds_table_columns(s[0], table)]

    def _read_entsoe(
        self,
        table: str,
        value_columns: dict,
        where_sql: str,
        params: dict,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        """Per-timestamp SUM of value_columns ({source column: output name})
        over all rows matching where_sql, read across entsoe_raw and the
        yearly "<year>_raw" archive schemas (see _entsoe_sources). Value
        columns are a mix of `text` and `double precision` on OEDS's side
        (grown organically, same as our own _ensure_table) -- cast via text
        first so it works uniformly for either source type. A column missing
        in one schema is read as NULL there."""
        parts = []
        query_params = dict(params)
        for i, (schema, seg_start, seg_end, inclusive) in enumerate(
            self._entsoe_sources(table, start, end)
        ):
            available = self._oeds_table_columns(schema, table)
            cols = ", ".join(
                (
                    f"CAST(NULLIF(CAST({_quote_ident(src)} AS TEXT), '') AS DOUBLE PRECISION)"
                    if src in available
                    else "CAST(NULL AS DOUBLE PRECISION)"
                )
                + f" AS {_quote_ident(out)}"
                for src, out in value_columns.items()
            )
            end_op = "<=" if inclusive else "<"
            parts.append(
                f'SELECT "time", {cols} FROM {_quote_ident(schema)}.{_quote_ident(table)} '
                f'WHERE {where_sql} AND "time" >= :start_{i} AND "time" {end_op} :end_{i}'
            )
            query_params[f"start_{i}"] = seg_start.to_pydatetime()
            query_params[f"end_{i}"] = seg_end.to_pydatetime()

        if not parts:
            return pd.DataFrame(
                columns=list(value_columns.values()),
                index=pd.DatetimeIndex([], tz="UTC", name="time"),
                dtype=float,
            )

        sums = ", ".join(
            f"SUM({_quote_ident(out)}) AS {_quote_ident(out)}"
            for out in value_columns.values()
        )
        query = text(
            f'SELECT "time", {sums} FROM ({" UNION ALL ".join(parts)}) AS src '
            f'GROUP BY "time" ORDER BY "time"'
        )
        with self.engine.connect() as conn:
            df = pd.read_sql(query, conn, params=query_params, index_col="time")
        if df.empty:
            df.index = pd.DatetimeIndex([], tz="UTC", name="time")
        else:
            df.index = pd.to_datetime(df.index, utc=True)
        return df

    def _read_oeds_generation(
        self,
        country: str,
        technologies: list,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        """Sums "Zonal_Generation_Raw" across the country's bidding zone(s)
        (see oeds_zones.py) in one query for all requested technologies at
        once, from entsoe_raw and the yearly archive schemas (see
        _entsoe_sources). Returns a wide DataFrame: index=time (UTC),
        columns=technology (Title Case, matching our own naming -- OEDS's
        crawler snake_cases the same entsoe-py technology names, e.g.
        "Fossil Hard coal" -> "Fossil_Hard_coal", so the mapping is just
        replace(" ", "_") and its inverse). Technologies without a column in
        any of the schemas read are left out."""
        table = "Zonal_Generation_Raw"
        available = set().union(
            *(
                self._oeds_table_columns(schema, table)
                for schema, *_ in self._entsoe_sources(table, start, end)
            )
        )
        present = {
            tech.replace(" ", "_"): tech
            for tech in technologies
            if tech.replace(" ", "_") in available
        }
        if not present:
            return pd.DataFrame(index=pd.DatetimeIndex([], tz="UTC", name="time"))

        return self._read_entsoe(
            table,
            present,
            "zone = ANY(:zones)",
            {"zones": zones_for_country(country)},
            start,
            end,
        )

    def _read_oeds_demand(
        self, country: str, start: pd.Timestamp, end: pd.Timestamp
    ) -> pd.DataFrame:
        """Sums "Zonal_Demand_Raw" across the country's bidding zone(s), from
        entsoe_raw and the yearly archive schemas. Returns a single-column
        DataFrame (index=time, UTC), column "Demand [MW]"."""
        return self._read_entsoe(
            "Zonal_Demand_Raw",
            {"Actual_Load": "Demand [MW]"},
            "zone = ANY(:zones)",
            {"zones": zones_for_country(country)},
            start,
            end,
        )

    def _read_oeds_cross_border_flow(
        self,
        country_code_from: str,
        country_code_to: str,
        start: pd.Timestamp,
        end: pd.Timestamp,
    ) -> pd.DataFrame:
        """Sums "Cross_Border_Physical_Flows_Bidding_Zones_Raw" across the two
        countries' bidding zone(s), from entsoe_raw and the yearly archive
        schemas. Zone pairs with no interconnector simply have no rows, so
        summing across all zone combinations of split countries
        (IT/NO/SE/DK) naturally reduces to just the zones that are actually
        adjacent -- not an approximation in practice, just a query that
        doesn't need to know the physical adjacency itself."""
        return self._read_entsoe(
            "Cross_Border_Physical_Flows_Bidding_Zones_Raw",
            {"Physical Flow": "Flow [MW]"},
            '"From Zone" = ANY(:zones_from) AND "To Zone" = ANY(:zones_to)',
            {
                "zones_from": zones_for_country(country_code_from),
                "zones_to": zones_for_country(country_code_to),
            },
            start,
            end,
        )

    def query_per_type_gen(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        technologies: list,
        country: str = "DE",
        fill_gaps: bool = True,
        return_gap_info: bool = False,
        resample: str = "1h",
    ):
        orig_start = start

        # for gap filling we require the previous weeks' data as well
        if fill_gaps:
            start = start - pd.Timedelta(weeks=2)

        per_type_gen = self._read_oeds_generation(country, technologies, start, end)

        # convert time zone and fill missing rows with nan
        per_type_gen.index = per_type_gen.index.tz_convert(self.time_zone)
        per_type_gen = per_type_gen.reindex(
            pd.date_range(
                start=start, end=end, freq=_infer_freq_or_default(per_type_gen.index[:3])
            )
        )

        # fill gaps if requested
        if fill_gaps:
            per_type_gen, gap_dict = find_gaps(
                per_type_gen,
                check_negatives=True,
                allow_negatives=ALLOW_NEGATIVE_GENERATION,
                fill_gaps=True,
                gap_filling_rules=(germany_rules if country == "DE" else default_rules),
            )

        # resample data if requested
        if (resample is not None) and (resample is not False):
            per_type_gen = per_type_gen.resample(resample).mean()

        # trim additional data if necessary
        per_type_gen = per_type_gen[orig_start:end]

        if fill_gaps and return_gap_info:
            return per_type_gen, gap_dict
        else:
            return per_type_gen

    def query_per_unit_gen(self, start: pd.Timestamp, end: pd.Timestamp):
        measurement = "per_unit_gen"
        tag_columns = ["ID", "technology", "TSO", "EIC"]
        value_column = "Generation [MW]"

        if not self._table_exists(measurement):
            return {}

        schema_q = _quote_ident(self.schema)
        table_q = _quote_ident(measurement)
        select_cols = ", ".join(_quote_ident(c) for c in tag_columns + [value_column])
        query = (
            f'SELECT "time", {select_cols} FROM {schema_q}.{table_q} '
            f'WHERE "time" >= :start AND "time" <= :end ORDER BY "time"'
        )
        with self.engine.connect() as conn:
            df = pd.read_sql(
                text(query),
                conn,
                params={"start": start.to_pydatetime(), "end": end.to_pydatetime()},
            )

        # Result shape: a dict keyed by (measurement, [(tag, value), ...]) ->
        # per-group DataFrame, as consumed by
        # `for keys, values in per_unit_gen.items(): dict(keys[1])` (see
        # regional_split.py::preprocess_gen_per_unit).
        per_unit_gen = {}
        for tag_values, group in df.groupby(tag_columns, dropna=False):
            if not isinstance(tag_values, tuple):
                tag_values = (tag_values,)
            group_df = group.set_index("time")[[value_column]]
            tag_items = tuple(zip(tag_columns, tag_values))
            per_unit_gen[(measurement, tag_items)] = group_df

        return per_unit_gen

    def check_per_unit_data(self, start: pd.Timestamp, end: pd.Timestamp):
        measurement = "per_unit_gen"

        gen = self._read_raw(
            measurement,
            value_column="Generation [MW]",
            filters={"technology": "Hydro Run-of-river and poundage"},
            start=start,
            end=end,
        )
        gen = gen.dropna()
        gen.index = gen.index.tz_convert(self.time_zone)

        return gen.index.unique()

    def query_vre(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        technology: str = "solar",
        state: str = "BW",
        value: str = "Generation [MW]" or "reg_factor",
        mode: str = "historical" or "forecast",
    ):
        measurement = "vre_gen" if mode == "historical" else "vre_forecast"

        vre_cf = self._read_aggregated(
            measurement,
            value_column=value,
            filters={"state": state, "technology": technology},
            start=start,
            end=end,
            agg="avg",
        )
        vre_cf.index = vre_cf.index.tz_convert(self.time_zone)

        return vre_cf

    def query_demand_data(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        country: str = "DE",
        mode: str = "historical" or "forecast",
        fill_gaps: bool = True,
        return_gap_info: bool = False,
        resample: str = "1h",
    ):
        orig_start = start

        # for gap filling we require the previous weeks' data as well
        if fill_gaps:
            start = start - pd.Timedelta(weeks=2)

        if mode == "historical":
            # OEDS's entsoe_raw only has actuals, no forecast table -- forecast
            # mode reads from our own schema, see write_df calls in
            # cosema/ingestion/entsoe.py::download_demand_forecast_data.
            demand = self._read_oeds_demand(country, start, end)
        else:
            demand = self._read_raw(
                "demand_forecast",
                value_column="Demand [MW]",
                filters={"country": country},
                start=start,
                end=end,
            )

        # convert time zone and fill missing rows with nan
        demand.index = demand.index.tz_convert(self.time_zone)
        demand = demand.reindex(
            pd.date_range(start=start, end=end, freq=_infer_freq_or_default(demand.index[:3]))
        )

        # fill gaps if requested
        if fill_gaps:
            demand, gap_dict = find_gaps(
                demand,
                check_negatives=True,
                fill_gaps=True,
                gap_filling_rules=(germany_rules if country == "DE" else default_rules),
            )

        # resample data if requested
        if (resample is not None) and (resample is not False):
            demand = demand.resample(resample).mean()

        # trim additional data if necessary
        demand = demand[orig_start:end]

        if fill_gaps and return_gap_info:
            return demand, gap_dict
        else:
            return demand

    def query_reg_gen_data(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        state: str = "DE",
        mode: str = "with_per_unit",
        technologies: list = None,
        column_name: str = "Generation [MW]",
        balanced: bool = False,
    ):
        measurement = "reg_generation"
        balanced = "yes" if balanced else "no"

        per_type_gen = pd.DataFrame()

        for technology in technologies:
            temp_df = self._read_aggregated(
                measurement,
                value_column=column_name,
                filters={
                    "state": state,
                    "technology": technology,
                    "mode": mode,
                    "balanced": balanced,
                },
                start=start,
                end=end,
                agg="sum",
            )
            if len(temp_df) == 0:
                continue
            temp_df = temp_df.rename(columns={column_name: technology})
            per_type_gen[technology] = temp_df[technology]

        if not per_type_gen.empty:
            per_type_gen.index = per_type_gen.index.tz_convert(self.time_zone)

        return per_type_gen

    def query_reg_demand_data(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        state: str = "DE",
        column_name: str = "Demand [MW]",
        balanced: bool = False,
    ):
        measurement = "reg_demand"
        balanced = "yes" if balanced else "no"

        reg_demand = self._read_aggregated(
            measurement,
            value_column=column_name,
            filters={"state": state, "balanced": balanced},
            start=start,
            end=end,
            agg="sum",
        )
        reg_demand.index = reg_demand.index.tz_convert(self.time_zone)

        return reg_demand

    def query_intensities(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        state: str = "DE",
        emission_type: str = "consumption" or "production",
        mode: str = "with_per_unit" or "forecast",
    ):
        measurement = "co2_intensity"

        intensity = self._read_aggregated(
            measurement,
            value_column="Intensity [g/kWh]",
            filters={"state": state, "type": emission_type, "mode": mode},
            start=start,
            end=end,
            agg="avg",
        )
        intensity.index = intensity.index.tz_convert(self.time_zone)

        return intensity

    def query_cross_border_flows(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        country_code_from: str,
        country_code_to: str,
        fill_gaps: bool = True,
        return_gap_info: bool = False,
        resample: str = "1h",
    ):
        orig_start = start

        # for gap filling we require the previous weeks' data as well
        if fill_gaps:
            start = start - pd.Timedelta(weeks=2)

        flows = self._read_oeds_cross_border_flow(
            country_code_from, country_code_to, start, end
        )

        # convert time zone and fill missing rows with nan
        flows.index = flows.index.tz_convert(self.time_zone)
        flows = flows.reindex(
            pd.date_range(start=start, end=end, freq=_infer_freq_or_default(flows.index[:3]))
        )

        # fill gaps if requested
        if fill_gaps:
            flows, gap_dict = find_gaps(
                flows,
                check_negatives=True,
                fill_gaps=True,
                gap_filling_rules=cross_border_rules_unilateral,
            )

        # resample data if requested
        if (resample is not None) and (resample is not False):
            flows = flows.resample(resample).mean()

        # trim additional data if necessary
        flows = flows[orig_start:end]

        if fill_gaps and return_gap_info:
            return flows, gap_dict
        else:
            return flows

    def write_vre_data(
        self,
        df: pd.DataFrame,
        technology: str,
        state: str,
        mode: str = "historical" or "forecast",
        column_name: str = "Generation [MW]" or "reg_factor",
    ):
        measurement = "vre_gen" if mode == "historical" else "vre_forecast"

        tempDF = pd.DataFrame(
            index=df.index,
            columns=[column_name],
            data=df.values,
        ).astype("float32")

        self.write_df(
            df=tempDF,
            measurement=measurement,
            tags={"state": state, "technology": technology},
        )

    def write_reg_intensities(
        self,
        intensity: pd.DataFrame,
        type: str = "generation" or "consumption",
        mode="only_per_type" or "with_per_unit" or "forecast",
    ):
        intensity.index = intensity.index.tz_convert("UTC")

        for state, content in intensity.items():
            tempDF = pd.DataFrame(
                index=content.index, columns=["Intensity [g/kWh]"], data=content.values
            ).astype("int")
            self.write_df(
                df=tempDF,
                measurement="co2_intensity",
                tags={"type": type, "state": state, "mode": mode},
            )

    def write_reg_demand_data(
        self,
        df,
        column_name="Demand [MW]",
        balanced=False,
        extra_tags=None,
    ):
        balanced = "yes" if balanced else "no"
        dtype = "int" if balanced else "float32"

        for state in df:
            tempDF = pd.DataFrame(
                index=df.index,
                columns=[column_name],
                data=df[state].values,
            ).astype(dtype)

            tags = {"state": state, "balanced": balanced}
            if extra_tags is not None:
                tags.update(extra_tags)

            self.write_df(
                df=tempDF,
                measurement="reg_demand",
                tags=tags,
            )

    def write_reg_generation_data(
        self,
        df,
        mode,
        column_name="Generation [MW]",
        balanced=False,
        extra_tags=None,
    ):
        balanced = "yes" if balanced else "no"
        dtype = "int" if balanced else "float32"

        for column in df:
            state, technology = column.split("_")
            tempDF = pd.DataFrame(
                index=df.index,
                columns=[column_name],
                data=df[column].values,
            ).astype(dtype)

            tags = {
                "state": state,
                "technology": technology,
                "mode": mode,
                "balanced": balanced,
            }
            if extra_tags is not None:
                tags.update(extra_tags)

            self.write_df(
                df=tempDF,
                measurement="reg_generation",
                tags=tags,
            )

    # Function to delete databases and simulations
    def delete_series(self, tags: dict = None, measurement: str = None):
        print(f"You are about to delete measurement {measurement} with tags: {tags}")
        reply = input('Are you sure? Type "yes" or "y" to confirm:')
        if reply.lower() in ["yes", "y"]:
            tags = tags or {}
            schema_q = _quote_ident(self.schema)
            table_q = _quote_ident(measurement)
            where_clauses = []
            params = {}
            for i, (key, value) in enumerate(tags.items()):
                param_name = f"filter_{i}"
                where_clauses.append(f"{_quote_ident(key)} = :{param_name}")
                params[param_name] = value
            where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

            with self.engine.begin() as conn:
                conn.execute(text(f"DELETE FROM {schema_q}.{table_q} {where_sql}"), params)
            print(f"Measurement {measurement}, tags {tags} deleted")
        else:
            print("Ok, not deleted !")

    # Function to delete intervals
    def delete_interval(self, measurement: str, start: pd.Timestamp, end: pd.Timestamp):
        print(
            f"You are about to delete measurement {measurement} between {start} and {end}"
        )
        reply = input('Are you sure? Type "yes" or "y" to confirm:')
        if reply.lower() in ["yes", "y"]:
            schema_q = _quote_ident(self.schema)
            table_q = _quote_ident(measurement)

            with self.engine.begin() as conn:
                conn.execute(
                    text(
                        f'DELETE FROM {schema_q}.{table_q} '
                        f'WHERE "time" >= :start AND "time" <= :end'
                    ),
                    {"start": start.to_pydatetime(), "end": end.to_pydatetime()},
                )
            print(f"Measurement {measurement} between {start} and {end} deleted")
        else:
            print("Ok, not deleted !")


# Module-level query wrappers: loop over countries/states and assemble the
# result, no computation beyond that.
def query_demand_data(
    start: pd.Timestamp,
    end: pd.Timestamp,
    db_client,
    mode="historical",
    countries: list = None,
):
    if countries is None:
        countries = config["countries"]

    demand_df = pd.DataFrame(
        index=pd.date_range(start=start, end=end, freq="1h"),
        columns=countries,
        data=0.0,
    )

    for country in countries:
        try:
            demand = db_client.query_demand_data(
                start=start, end=end, country=country, mode=mode
            )
            demand_df[country] = demand.values
        except Exception as e:
            logger.warning(
                f"No data for {country} for period {start} - {end}. Returning 0.0..."
            )
            demand_df[country] = 0.0

    return demand_df


def query_DE_demand_data(
    start: pd.Timestamp, end: pd.Timestamp, db_client, country="DE", mode="historical"
):
    demand_DE = db_client.query_demand_data(
        start=start, end=end, country=country, mode=mode
    )

    return demand_DE


def query_reg_demand_data(
    start: pd.Timestamp,
    end: pd.Timestamp,
    db_client,
    column_name="Demand [MW]",
    balanced=False,
):
    demand_df = pd.DataFrame(
        index=pd.date_range(start=start, end=end, freq="1h"),
        columns=[f"DE_{bus}" for bus in BUSES],
        data=0.0,
    )

    for state in BUSES:
        try:
            demand = db_client.query_reg_demand_data(
                start=start,
                end=end,
                state=state,
                column_name=column_name,
                balanced=balanced,
            )
        except Exception as e:
            error = traceback.format_exc().splitlines()[-1]
            logger.warning(
                f'Error "{error}" during demand data query: state {state}, period {start}-{end}.'
            )
            continue

        demand_df[f"DE_{state}"] = demand.values

    return demand_df


def query_per_type_data(
    start: pd.Timestamp,
    end: pd.Timestamp,
    db_client,
    countries: list = None,
):
    gen_per_type = {}

    if countries is None:
        countries = config["countries"]

    for country in countries:
        try:
            country_gen = db_client.query_per_type_gen(
                start=start, end=end, technologies=GEN_TYPES, country=country
            )
        except Exception:
            logger.warning(
                f"No data for {country} for period {start} - {end}. Returning 0.0..."
            )
            country_gen = pd.DataFrame(
                index=pd.date_range(start, end, freq="1h"),
                columns=["Other"],
                data=0.0,
            )

        gen_per_type[country] = country_gen

    gen_per_type = pd.concat(gen_per_type, axis=1)

    return gen_per_type


def query_reg_per_type_data(
    start: pd.Timestamp,
    end: pd.Timestamp,
    db_client,
    mode="with_per_unit" or "only_per_type",
    column_name="Generation [MW]",
    balanced=False,
):
    reg_gen_per_type = {}

    for state in BUSES:
        try:
            state_gen = db_client.query_reg_gen_data(
                start=start,
                end=end,
                technologies=GEN_TYPES,
                state=state,
                mode=mode,
                column_name=column_name,
                balanced=balanced,
            )
            # fill nan values with 0
            state_gen = state_gen.fillna(0)
            # drop columns with all 0 values
            state_gen = state_gen.loc[:, (state_gen != 0).any(axis=0)]
        except Exception:
            logger.warning(f"No data for {state} for period {start} - {end}.")
            continue

        reg_gen_per_type[f"DE_{state}"] = state_gen

    reg_gen_per_type = pd.concat(reg_gen_per_type, axis=1)

    # query_reg_demand_data (below) always covers the full requested range,
    # pre-filled with 0.0 -- reg_generation rows can be fully absent for a
    # timestamp (e.g. a day where the regionalization job failed before
    # writing), which without this would leave gen_per_region's index
    # short of demand_per_region's and make collect_and_prepare_data's
    # `gen_per_region.loc[indexes_to_drop] = 0.0` fail with a KeyError.
    reg_gen_per_type = reg_gen_per_type.reindex(
        pd.date_range(start=start, end=end, freq="1h")
    ).fillna(0.0)

    return reg_gen_per_type


def collect_vre(
    start: pd.Timestamp,
    end: pd.Timestamp,
    db_client,
    mode: str = "historical" or "forecast",
    value: str = "Generation [MW]" or "reg_factor",
):
    index = pd.date_range(start=start, end=end, freq="1h")
    solar = pd.DataFrame(index=index, columns=BUSES, data=0.0)
    wind_onshore = pd.DataFrame(index=index, columns=BUSES, data=0.0)
    wind_offshore = pd.DataFrame(index=index, columns=BUSES, data=0.0)

    for state in BUSES:
        temp_df = db_client.query_vre(
            start=start,
            end=end,
            technology="solar",
            state=state,
            value=value,
            mode=mode,
        )
        solar[state] = temp_df.values

        temp_df = db_client.query_vre(
            start=start,
            end=end,
            technology="wind_onshore",
            state=state,
            value=value,
            mode=mode,
        )
        wind_onshore[state] = temp_df.values

        if state not in OFFSHORE_STATES:
            continue

        temp_df = db_client.query_vre(
            start=start,
            end=end,
            technology="wind_offshore",
            state=state,
            value=value,
            mode=mode,
        )
        wind_offshore[state] = temp_df.values

    return solar, wind_onshore, wind_offshore


def collect_intensities(start: pd.Timestamp, end: pd.Timestamp, db_client):
    index = pd.date_range(start=start, end=end, freq="1h")
    cons_intensity = pd.DataFrame(index=index, columns=BUSES, data=0.0)
    gen_intensity = pd.DataFrame(index=index, columns=BUSES, data=0.0)

    for state in BUSES:
        temp_df = db_client.query_intensities(
            start=start,
            end=end,
            state=state,
            emission_type="Consumption",
            mode="with_per_unit",
        )
        cons_intensity[state] = temp_df.values

        temp_df = db_client.query_intensities(
            start=start,
            end=end,
            state=state,
            emission_type="Generation",
            mode="with_per_unit",
        )
        gen_intensity[state] = temp_df.values

    return cons_intensity, gen_intensity
