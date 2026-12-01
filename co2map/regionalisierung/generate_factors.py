"""
Computes the demand regionalization factors for a range of years and writes
one CSV per year (demand_reg_factors_{year}.csv), ready for
../upload/transfer_demand_reg_factors.py.

Usage:
    python generate_factors.py <start_year> <end_year> [--inputs DIR] [--out-dir DIR]
    python generate_factors.py 2019 2027
"""
import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT / "src" / "regionalization"))

from main import compute_demand_reg_factors  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("start_year", type=int)
    parser.add_argument("end_year", type=int)
    parser.add_argument("--inputs", type=Path, default=PROJECT_ROOT / "data" / "inputs",
                        help="folder with the input files (default: data/inputs)")
    parser.add_argument("--out-dir", type=Path, default=PROJECT_ROOT / "data" / "outputs",
                        help="folder for the CSVs (default: data/outputs)")
    args = parser.parse_args()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    for year in range(args.start_year, args.end_year + 1):
        factors = compute_demand_reg_factors(year, args.inputs)
        out_path = args.out_dir / f"demand_reg_factors_{year}.csv"
        factors.to_csv(out_path, index=False)
        print(f"[{year}] Saved {out_path}")


if __name__ == "__main__":
    main()
