"""
Shared pipeline logic, used by scripts/manual_runs.py,
schedulers/initial_calculations.py, and schedulers/updated_calculations.py.

All three run the same sequence (downloads -> VRE -> regionalization ->
intensities), just with different time windows / toggles / modes; each is a
thin wrapper that calls `run_pipeline()` with its flags.

Note: downloads are independent of each other (each writes to its own
table, none reads another's output), so their order does not affect the
result -- only that they run before regionalization/intensities (which DO
read what the downloads wrote) matters.

schedulers/forecast_calculations.py does not use this (different
downstream logic, forecast pipeline).
"""

import logging
from concurrent.futures import ThreadPoolExecutor

from cosema.calc_intensities import calculate_intensities
from cosema.generation.regional_split import calculate_regionalized_gen_and_demand
from cosema.generation.vre import run_vre_calculations
from cosema.ingestion.entsoe import (
    download_cross_border_flows,
    download_demand_data,
    download_demand_forecast_data,
    download_per_type_data,
    download_per_unit_data,
)

logger = logging.getLogger(__name__)


def run_pipeline(
    start,
    end,
    db_client,
    entsoe_client=None,
    download_per_type=False,
    download_demand=False,
    download_demand_forecast=False,
    download_per_unit=False,
    download_cross_border=False,
    parallel_downloads=False,
    run_vre_historical=False,
    run_vre_forecast=False,
    run_regionalization=False,
    run_intensities=False,
    reg_mode="only_per_type",
):
    """
    Run any combination of download / VRE / regionalization / intensity
    steps for the window [start, end). Every step is opt-in via its flag.
    """
    downloads = []
    if download_per_type:
        downloads.append(
            (
                download_per_type_data,
                dict(
                    start=start, end=end, entsoe_client=entsoe_client, db_client=db_client
                ),
            )
        )
    if download_demand:
        downloads.append(
            (
                download_demand_data,
                dict(
                    start=start, end=end, entsoe_client=entsoe_client, db_client=db_client
                ),
            )
        )
    if download_cross_border:
        downloads.append(
            (
                download_cross_border_flows,
                dict(
                    start=start, end=end, entsoe_client=entsoe_client, db_client=db_client
                ),
            )
        )

    if parallel_downloads and downloads:
        with ThreadPoolExecutor(max_workers=3) as executor:
            futures = [executor.submit(fn, **kwargs) for fn, kwargs in downloads]
            for future in futures:
                future.result()
    else:
        for fn, kwargs in downloads:
            fn(**kwargs)

    if download_per_unit:
        download_per_unit_data(
            start=start, end=end, entsoe_client=entsoe_client, db_client=db_client
        )

    if download_demand_forecast:
        download_demand_forecast_data(
            start=start, end=end, entsoe_client=entsoe_client, db_client=db_client
        )

    if run_vre_historical:
        run_vre_calculations(
            start=start, end=end, db_client=db_client, mode="historical", level="federal"
        )

    if run_vre_forecast:
        run_vre_calculations(
            start=start,
            end=end,
            db_client=db_client,
            mode="forecast",
            level="federal",
            overwrite=True,
        )

    # In with_per_unit mode the regionalization cuts the window to the last
    # hour with per-unit data (regional_split.py), so reg_demand/reg_generation
    # end there. Cut it here once so the intensities use the same window --
    # otherwise they expect one hour more than was regionalized (per-unit
    # downloads are [start, end), the intensity index is [start, end]) and
    # fail with "Length of values (168) does not match length of index (169)".
    if reg_mode == "with_per_unit" and (run_regionalization or run_intensities):
        available_per_unit = db_client.check_per_unit_data(start=start, end=end)
        if len(available_per_unit) == 0:
            logger.warning(f"No per-unit data for {start} - {end}, skipping regionalization and intensities.")
            return
        end = min(end, available_per_unit[-1])

    if run_regionalization:
        calculate_regionalized_gen_and_demand(
            start=start, end=end, db_client=db_client, mode=reg_mode
        )

    if run_intensities:
        calculate_intensities(start=start, end=end, db_client=db_client, mode=reg_mode)
