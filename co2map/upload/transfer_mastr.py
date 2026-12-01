"""
Uploads the local open-mastr SQLite database into the target schema (plain
tables, no hypertable -- MaStR is a register, not a time series).
Table-by-table, chunked writes (the source DB is ~13 GB, too large to load
into memory at once).

Writes the raw MaStR tables as-is; cleaning and aggregation happen in
cosema/capacities/mastr.py.

Only uploads the 8 `*_extended` tables that cosema/capacities/
mastr.py::get_pp_MaStr reads. The other 30 tables of the source DB (market
actors, grid infrastructure, EEG detail tables, open-mastr's bookkeeping)
are not used by cosema. Set MASTR_TABLES in .env (comma-separated) to
override, or to `all` to upload every table.

Safe against dropped connections. A naive retry can re-write a chunk the
server had already committed, and resuming by row count then skips source
rows -- the table ends up with duplicated and missing units. Therefore:

- each table is written into a shadow table `{table}_new`; the live table
  stays untouched until the very end,
- a retry deletes the chunk's rows and re-inserts them in one transaction, so
  a chunk can never end up twice,
- resuming checks that the shadow table holds only whole chunks without
  duplicates, otherwise it stops and asks for a fresh start,
- before the swap, row count and distinct unit count must both equal the
  source; only then the live table is replaced (drop + rename, one
  transaction).

Fresh start for one table: drop `{table}_new` in the target schema.
"""
import os
import time

import pandas as pd
from sqlalchemy import bindparam, create_engine, inspect, text
from sqlalchemy.exc import DBAPIError, InvalidRequestError

from common import TARGET_SCHEMA, db_engine, ensure_schema, logger

CHUNKSIZE = 50_000
MAX_RETRIES = 5
RETRY_DELAY_SECONDS = 30
KEY_COLUMN = "EinheitMastrNummer"
SHADOW_SUFFIX = "_new"

DEFAULT_TABLES = [
    f"{tech}_extended"
    for tech in (
        "biomass",
        "combustion",
        "gsgk",
        "hydro",
        "nuclear",
        "solar",
        "storage",
        "wind",
    )
]


def sqlite_engine():
    path = os.environ["MASTR_SQLITE_PATH"]
    if not os.path.isfile(path):
        raise FileNotFoundError(
            f"MASTR_SQLITE_PATH={path!r} does not exist -- set the real path "
            "to open-mastr's .db file in .env (see .env.example's comment "
            "about the default open-mastr location)."
        )
    return create_engine(f"sqlite:///{path}")


def _table_exists(conn, table: str) -> bool:
    return conn.execute(
        text(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = :schema AND table_name = :table)"
        ),
        {"schema": TARGET_SCHEMA, "table": table},
    ).scalar()


def _counts(conn, table: str, has_key: bool):
    """(rows, distinct units) of a target table; distinct is None without key column."""
    distinct = f', count(DISTINCT "{KEY_COLUMN}")' if has_key else ""
    row = conn.execute(
        text(f'SELECT count(*){distinct} FROM "{TARGET_SCHEMA}"."{table}"')
    ).fetchone()
    return row[0], (row[1] if has_key else None)


def _write_chunk_with_retry(chunk, target_engine, shadow: str, first_write: bool, has_key: bool):
    delete_chunk = None
    if has_key:
        delete_chunk = text(
            f'DELETE FROM "{TARGET_SCHEMA}"."{shadow}" WHERE "{KEY_COLUMN}" IN :keys'
        ).bindparams(bindparam("keys", expanding=True))

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            # One transaction per chunk: if the server committed but the
            # acknowledgement got lost, the next attempt first removes the
            # chunk's rows again, so it can never land twice.
            with target_engine.begin() as conn:
                if attempt > 1 and not first_write:
                    if delete_chunk is None:
                        raise RuntimeError(
                            f"{shadow}: no {KEY_COLUMN} column, can't retry a chunk "
                            "safely -- drop the shadow table and start again"
                        )
                    conn.execute(delete_chunk, {"keys": chunk[KEY_COLUMN].tolist()})
                chunk.to_sql(
                    shadow,
                    conn,
                    schema=TARGET_SCHEMA,
                    if_exists="replace" if first_write else "append",
                    index=False,
                    method="multi",
                )
            return
        except (DBAPIError, InvalidRequestError) as e:
            # InvalidRequestError catches PendingRollbackError specifically --
            # once a connection's transaction is left invalid after a dropped
            # connection, the pool needs disposing before a retry can get a
            # clean connection at all, not just "try again".
            target_engine.dispose()
            if attempt == MAX_RETRIES:
                raise
            logger.warning(
                f"{shadow}: write failed ({e.__class__.__name__}), "
                f"retrying in {RETRY_DELAY_SECONDS}s (attempt {attempt}/{MAX_RETRIES})"
            )
            time.sleep(RETRY_DELAY_SECONDS)


def _resume_point(target_engine, shadow: str, has_key: bool) -> int:
    """Rows already in the shadow table, after checking they are whole chunks
    without duplicates (so skipping that many source rows is correct)."""
    with target_engine.connect() as conn:
        if not _table_exists(conn, shadow):
            return 0
        rows, distinct = _counts(conn, shadow, has_key)
    if rows % CHUNKSIZE != 0 or (has_key and distinct != rows):
        raise RuntimeError(
            f"{shadow}: can't resume safely ({rows} rows, {distinct} distinct units, "
            f"chunk size {CHUNKSIZE}) -- drop {TARGET_SCHEMA}.{shadow} and start again"
        )
    return rows


def _verify_and_swap(target_engine, table: str, shadow: str, source_rows: int,
                     source_distinct, has_key: bool):
    with target_engine.begin() as conn:
        rows, distinct = _counts(conn, shadow, has_key)
        if rows != source_rows or (has_key and distinct != source_distinct):
            raise RuntimeError(
                f"{shadow}: check failed -- target {rows} rows / {distinct} distinct, "
                f"source {source_rows} rows / {source_distinct} distinct. "
                f"Live table {table} left unchanged."
            )
        conn.execute(text(f'DROP TABLE IF EXISTS "{TARGET_SCHEMA}"."{table}"'))
        conn.execute(text(f'ALTER TABLE "{TARGET_SCHEMA}"."{shadow}" RENAME TO "{table}"'))
    logger.info(f"{table}: check passed ({rows} rows, {distinct} distinct units), swapped in")


def migrate_table(source_engine, target_engine, table_name: str):
    table = table_name.lower()
    shadow = f"{table}{SHADOW_SUFFIX}"

    source_columns = [c["name"] for c in inspect(source_engine).get_columns(table_name)]
    has_key = KEY_COLUMN in source_columns
    with source_engine.connect() as conn:
        distinct_sql = f', count(DISTINCT "{KEY_COLUMN}")' if has_key else ""
        row = conn.execute(text(f'SELECT count(*){distinct_sql} FROM "{table_name}"')).fetchone()
    source_rows, source_distinct = row[0], (row[1] if has_key else None)
    if not has_key:
        logger.warning(f"{table_name}: no {KEY_COLUMN} column -- only row counts are checked")

    already_written = _resume_point(target_engine, shadow, has_key)
    if already_written:
        logger.info(f"{table_name}: resuming, {already_written} rows already in {shadow}")

    total_rows = 0
    first_write = already_written == 0
    with source_engine.connect() as conn:
        chunks = pd.read_sql_table(table_name, conn, chunksize=CHUNKSIZE)
        for chunk in chunks:
            total_rows += len(chunk)
            if total_rows <= already_written:
                continue  # this whole chunk was already written in a previous run

            _write_chunk_with_retry(chunk, target_engine, shadow, first_write, has_key)
            first_write = False
            logger.info(f"{table_name}: {total_rows} rows written so far")

    _verify_and_swap(target_engine, table, shadow, source_rows, source_distinct, has_key)


def main():
    source_engine = sqlite_engine()
    target_engine = db_engine()
    ensure_schema(target_engine)

    available = inspect(source_engine).get_table_names()

    override = os.environ.get("MASTR_TABLES", "").strip()
    if override.lower() == "all":
        table_names = available
    elif override:
        table_names = [t.strip() for t in override.split(",") if t.strip()]
    else:
        table_names = DEFAULT_TABLES

    missing = set(table_names) - set(available)
    if missing:
        raise ValueError(f"Requested tables not found in source SQLite DB: {sorted(missing)}")

    logger.info(f"Migrating {len(table_names)} of {len(available)} source tables: {table_names}")

    for table_name in table_names:
        migrate_table(source_engine, target_engine, table_name)

    logger.info(f"All tables migrated into schema '{TARGET_SCHEMA}'.")


if __name__ == "__main__":
    main()
