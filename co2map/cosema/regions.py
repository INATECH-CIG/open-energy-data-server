"""
Canonical model of the German Bundesländer (states) used throughout cosema.

Single source of truth for the state abbreviations (BUSES) and the states
with offshore wind (OFFSHORE_STATES).

The abbreviations and their order mirror config.yaml's `states:` mapping
(kept there for the full German display names, not used in code logic).
"""

from enum import Enum


class State(str, Enum):
    BB = "BB"  # Brandenburg
    BW = "BW"  # Baden-Württemberg
    BY = "BY"  # Bayern
    HE = "HE"  # Hessen
    MV = "MV"  # Mecklenburg-Vorpommern
    NI = "NI"  # Niedersachsen
    NW = "NW"  # Nordrhein-Westfalen
    RP = "RP"  # Rheinland-Pfalz
    SH = "SH"  # Schleswig-Holstein
    SL = "SL"  # Saarland
    SN = "SN"  # Sachsen
    ST = "ST"  # Sachsen-Anhalt
    TH = "TH"  # Thüringen


# Plain list of abbreviation strings, same order as config.yaml's `states:` --
# drop-in replacement for the old `config["states"].values()` pattern.
BUSES = [s.value for s in State]

# States with offshore wind capacity.
OFFSHORE_STATES = [State.MV.value, State.NI.value, State.SH.value]
