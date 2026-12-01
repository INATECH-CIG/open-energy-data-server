# CO2-Map

Die CO2-Map berechnet stündlich die **CO2-Intensität des Stroms (gCO2/kWh) je Bundesland und für Deutschland**,
jeweils **produktionsseitig** (Emissionen der eigenen Erzeugung je erzeugter kWh) und **verbrauchsseitig**
(Emissionen des tatsächlich verbrauchten Stroms inklusive Importen je verbrauchter kWh).

Der Code liegt unter `co2map/`, das Python-Paket heißt `cosema`. Die Map läuft als eigener Docker-Service `co2map`
im `compose.yml` des Open-Energy-Data-Servers und nutzt dessen Postgres/TimescaleDB-Datenbank als Datenquelle und
Ergebnisspeicher. Die Ergebnisse werden über Grafana angezeigt.

## Überblick

```
entsoe_raw / <Jahr>_raw (OEDS-ENTSO-E-Crawler)      cosema_inputs (Kapazitäten, Shapes, Faktoren)
                │                                                  │
                ▼                                                  ▼
  Erzeugung je Typ, Verbrauch, Grenzflüsse      +   Wetter (Open-Meteo, ERA5) → VRE-Simulation (atlite)
                │
                ▼
  Verteilung auf Bundesländer → Bilanzausgleich (Gurobi) → PyPSA-Netzmodell → Flow-Tracing
                │
                ▼
  cosema.co2_intensity (Produktions- und Verbrauchsintensität je Bundesland)  →  Grafana
```

Die Datenbank ist die Schnittstelle zwischen den Schritten: Jeder Schritt schreibt sein Ergebnis in eine Tabelle,
der nächste liest es von dort.

## Verzeichnisstruktur

| Pfad | Inhalt |
|---|---|
| `cosema/` | Rechenlogik, siehe die `README.md` in den Unterordnern |
| `cosema/ingestion/` | Downloads von externen Quellen (ENTSO-E, SMARD, UK) |
| `cosema/capacities/` | Kraftwerkskapazitäten aus dem Marktstammdatenregister (MaStR) |
| `cosema/generation/` | VRE-Simulation, Verteilung auf Bundesländer, Abgleich Pro-Einheit-Daten |
| `cosema/input_output/` | Datenbankzugriff (`DBClient`), Lückenfüllung, Gebotszonen-Zuordnung |
| `cosema/pipelines/` | gemeinsamer Ablauf (`run_pipeline`) und Scheduler-Hilfsfunktionen |
| `cosema/forecast/` | Prognose-Pipeline |
| `schedulers/` | die drei dauerhaft laufenden Scheduler |
| `scripts/` | manuelle Läufe und Hilfsskripte |
| `upload/` | Upload der Referenzdaten nach `cosema_inputs`, siehe `upload/README.md` |
| `regionalisierung/` | Berechnung der Verbrauchs-Regionalisierungsfaktoren, siehe `regionalisierung/README.md` |
| `Vendor/` | eingebettete, angepasste Fremdbibliotheken (atlite, netallocation) |
| `docker/`, `Dockerfile` | Container-Start |
| `config.yaml` | Länder, Regelzonen, Bundesländer, Modellparameter |

## Betrieb

Der Container startet über `docker/entrypoint.sh` drei Scheduler parallel. Jeder schiebt ein Zeitfenster vor sich
her; der Versatz in die Vergangenheit fängt den Datenverzug der Quellen ab.

| Scheduler | Takt | Zeitfenster | Was |
|---|---|---|---|
| `initial_calculations.py` | stündlich | letzte 24 h | Verteilung auf Bundesländer + Intensitäten, Modus `only_per_type` |
| `updated_calculations.py` | täglich 05:45 | 7 Tage, 7 Tage zurück | zusätzlich Kraftwerksblock-Daten und VRE aus historischem Wetter, Modus `with_per_unit` |
| `forecast_calculations.py` | alle 12 h | ab heute 00:00, 48 h | nur VRE-Prognose (`vre_forecast`), genutzt vom stündlichen Lauf |

Die Ergebnisse in `cosema.co2_intensity` sind nach `type` (`production` / `consumption`) und `mode`
(`only_per_type` / `with_per_unit`) getrennt. Zusätzlich wird der Modus `web_version` geschrieben, den Grafana
anzeigt: Der stündliche Lauf schreibt ihn zuerst, der tägliche überschreibt ihn mit den genaueren Werten.

### Konfiguration

Umgebungsvariablen (in der `.env` des Servers, Vorlage: `.env_template` im Repo-Root):

| Variable | Zweck |
|---|---|
| `CO2MAP_DB_HOST/PORT/NAME/USER/PASSWORD` | Datenbank, aus der die Map liest und in die sie schreibt |
| `ENTSOE_API_KEY` | ENTSO-E-API für die Kraftwerksblock-Daten |
| `CDSAPI_KEY` | Copernicus/CDS für ERA5-Strahlungsdaten |
| `GRAFANA_ADMIN_USER/PASSWORD` | Grafana-Login |

Dateien auf dem Server, die nicht im Repo liegen (siehe `volumes` des Service `co2map` in `compose.yml`):

- `data/co2map-static-inputs/` → im Container `/app/inputs`: Wetter-Cutouts (`cutouts/<Monat>/`, werden bei
  Bedarf erzeugt) und das PyPSA-Referenznetz (`networks/`).
- `data/co2map-secrets/gurobi.lic`: Lizenz für den Gurobi-Solver (Bilanzausgleich).

Logs schreibt jeder Scheduler nach `co2map/logs/`.

## Daten

| Ort | Inhalt | Wer schreibt |
|---|---|---|
| `entsoe_raw` | ENTSO-E-Rohdaten ab 21.07.2026: Erzeugung je Typ, Verbrauch, Grenzflüsse | OEDS-ENTSO-E-Crawler |
| `2020_raw` … `2026_raw` | dieselben Tabellen davor, je ein UTC-Jahr | OEDS (Archiv) |
| `cosema_inputs` | Referenzdaten: MaStR, Kapazitäten je Monat, Bundesland-Umrisse, Verbrauchs-Regionalisierungsfaktoren, Emissionsfaktoren, EIC-Zuordnung | `upload/` |
| `cosema` | Ergebnisse: `per_unit_gen`, `vre_gen`, `vre_forecast`, `reg_generation`, `reg_demand`, `co2_intensity` | die Map |
| `inputs/cutouts/` | Wetterdaten als Dateien (zu groß für die DB) | die Map |

`DBClient` wählt pro Zeitfenster automatisch die passenden ENTSO-E-Schemas aus, damit sind Läufe ab 2020 möglich.
Bei den Kapazitäten nimmt die Map die neueste Periode, die nicht nach dem berechneten Monat liegt.

## Rechenablauf

1. **Kapazitäten** (separat, ca. monatlich): `cosema/capacities/mastr.py` berechnet aus dem MaStR die installierten
   Kapazitäten je Monat, konventionell je Bundesland und Technologie, Wind und Solar je 0,25°-Wetterzelle. Die
   Dateien werden mit `upload/transfer_capacities.py` nach `cosema_inputs` hochgeladen.
2. **Rohdaten**: Erzeugung je Typ, Verbrauch und Grenzflüsse für Deutschland und rund 30 europäische Länder kommen
   aus den ENTSO-E-Schemas des OEDS; Lücken werden über `input_output/gap_filling.py` gefüllt. Die Erzeugung
   einzelner Kraftwerksblöcke lädt der tägliche Lauf selbst von der ENTSO-E-API (`cosema.per_unit_gen`).
3. **VRE-Simulation** (`generation/vre.py`): Aus Wetterdaten (Open-Meteo, Strahlung zusätzlich aus ERA5) und den
   VRE-Kapazitäten simuliert atlite die stündliche Wind- und Solarerzeugung je Bundesland. Daraus ergeben sich die
   Anteile der Bundesländer (`cosema.vre_gen`, für die Prognose `vre_forecast`).
4. **Verteilung auf Bundesländer** (`generation/regional_split.py`): Die bundesweite Erzeugung je Typ wird anhand
   der Kapazitäten bzw. VRE-Anteile auf die Bundesländer verteilt, der Verbrauch anhand der
   Regionalisierungsfaktoren (berechnet in `regionalisierung/`). Im Modus `with_per_unit` werden die Kraftwerksblöcke direkt ihrem Bundesland
   zugeordnet und nur die Restmenge verteilt (`generation/leftover.py`). Ergebnis: `reg_generation`, `reg_demand`.
5. **Intensitäten** (`calc_intensities.py`):
   - Bilanzausgleich auf Länderebene (Erzeugung, Verbrauch, Grenzflüsse; `balance.py`, Gurobi),
   - Verteilung der ausgeglichenen deutschen Werte auf die Bundesländer,
   - PyPSA-Netzmodell aus den Bundesländern und den Nachbarländern: Erzeugung, Verbrauch und Grenzflüsse sind
     vorgegeben, die Flüsse zwischen den Bundesländern bestimmt das Modell,
   - Flow-Tracing (`Vendor/netallocation`): welcher Strom aus welcher Region wo verbraucht wird,
   - Produktions- und Verbrauchsintensität je Bundesland und für Deutschland mit jahresspezifischen
     Emissionsfaktoren → `cosema.co2_intensity`.

## Manuelle Läufe und Skripte

Aufruf aus `co2map/` mit `python -m scripts.<name>`, damit `cosema` importierbar ist. Datenbankzugang und
`ENTSOE_API_KEY` kommen aus Umgebungsvariablen bzw. einer `.env` (`DB_HOST/PORT/NAME/USER/PASSWORD`), lokal z.B.
über einen SSH-Tunnel zum Server.

- `manual_runs.py` — führt die Pipeline für einen frei gewählten Zeitraum aus, Monat für Monat. Start, Ende und
  die einzelnen Schritte werden oben im Skript eingestellt; es nutzt dasselbe `run_pipeline` wie die Scheduler.
- `calc_capacities.py` — berechnet die Kapazitätsdateien für einen Monatsbereich (Schritt 1).
- `calc_hps_intensities.py` — berechnet einmal im Jahr den Emissionsfaktor für Pumpspeicher aus den Intensitäten
  des Pumpstroms und schreibt eine CSV für den Upload der Emissionsfaktoren.
- `check_cutouts.py` — prüft die Wetter-Cutouts auf fehlende Gitterpunkte (fehlgeschlagene Downloads fallen sonst
  nicht auf).

## Grafana

Die Dashboards liegen im Repo-Root unter `data/provisioning/grafana/dashboards/` (`co2map_inputs.json`,
`co2map_outputs.json`, `co2map_validation.json`) und werden beim Start von Grafana automatisch geladen.
