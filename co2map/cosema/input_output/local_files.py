"""
Reading of reference/input data, as opposed to db_client.py which handles the
timeseries data.

The demand regionalization factors are read from
cosema_inputs.demand_reg_factors.
"""

import pandas as pd

from cosema.input_output.db_engine import INPUTS_SCHEMA, get_engine
from cosema.regions import BUSES


def load_demand_reg_factors(index: pd.DatetimeIndex) -> pd.DataFrame:
    """
    Load the demand regionalization factors from cosema_inputs.demand_reg_factors
    covering the given index, and return the factors aligned to that index.
    """
    engine = get_engine()
    demand_reg_factors_all = pd.read_sql(
        f"SELECT * FROM {INPUTS_SCHEMA}.demand_reg_factors "
        f"WHERE time >= %(start)s AND time <= %(end)s",
        engine,
        params={"start": index.min().to_pydatetime(), "end": index.max().to_pydatetime()},
        index_col="time",
    )
    demand_reg_factors_all.index = pd.to_datetime(demand_reg_factors_all.index, utc=True)
    demand_reg_factors_all = demand_reg_factors_all[
        ~demand_reg_factors_all.index.duplicated(keep="first")
    ]

    # Some years of the source data contain 3 extra columns (BE, HB, HH --
    # the city-states) that are not part of the model (cosema/regions.py::
    # BUSES). In the combined table they show up as NaN for the other years
    # and would cause a (13,) vs (16,) shape mismatch in
    # reg_demand_data_dynamic's demand_DE.values * reg_factors.values.
    # Reindexing to BUSES keeps the result aligned with the model regions
    # regardless of what the uploaded table contains.
    demand_reg_factors_all = demand_reg_factors_all.reindex(columns=BUSES)

    return demand_reg_factors_all.loc[index]
