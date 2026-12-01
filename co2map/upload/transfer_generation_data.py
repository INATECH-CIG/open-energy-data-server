"""
Uploads the small, hand-curated technology tables into Postgres (full
replace, ~49 KB in total):

- gen_types_and_emission_factors.csv: technologies and their emission factors
  per year (read by cosema/input_output/db_client.py; the yearly pumped-storage
  factor comes from scripts/calc_hps_intensities.py),
- MaStr_gen_types.csv: mapping of MaStR energy carriers to technologies,
- Matching_idBNA_EIC.csv: EIC code of each power plant unit -> federal state,
  used to assign per-unit generation (cosema/generation/regional_split.py).
"""
import os
from pathlib import Path

import pandas as pd

from common import TARGET_SCHEMA, db_engine, ensure_schema, logger

FILES = {
    "gen_types_and_emission_factors.csv": "gen_types_and_emission_factors",
    "MaStr_gen_types.csv": "mastr_gen_types",
    "Matching_idBNA_EIC.csv": "matching_id_bna_eic",
}


def main():
    base_dir = Path(os.environ["GENERATION_DATA_DIR"])
    engine = db_engine()
    ensure_schema(engine)

    for filename, table_name in FILES.items():
        path = base_dir / filename
        if not path.exists():
            logger.warning(f"Skipping {filename}: not found under {base_dir}")
            continue

        df = pd.read_csv(path)
        df.to_sql(table_name, engine, schema=TARGET_SCHEMA, if_exists="replace", index=False)
        logger.info(f"{filename} -> {TARGET_SCHEMA}.{table_name} ({len(df)} rows)")


if __name__ == "__main__":
    main()
