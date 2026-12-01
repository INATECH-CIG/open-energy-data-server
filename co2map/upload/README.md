# co2map/upload/

Skripte, die die Referenzdaten der CO2-Map in das Schema `cosema_inputs` der OEDS-Datenbank hochladen. Die Map
selbst liest diese Daten nur, sie schreibt sie nicht.

Die Skripte importieren nichts aus `cosema` und brauchen nur die wenigen Pakete aus `requirements.txt`. Sie laufen
lokal, die Verbindung zur Datenbank geht z.B. über einen SSH-Tunnel zum Server.

## Setup

```
cd co2map/upload
pip install -r requirements.txt
cp .env.example .env
```

In der `.env` die Datenbank (`DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`) und die lokalen Quellpfade der Skripte
eintragen, die laufen sollen. Die `.env` wird nicht committet.

## Skripte

| Skript | Quelle (`.env`) | Zieltabellen | Woher kommen die Daten |
|---|---|---|---|
| `transfer_mastr.py` | `MASTR_SQLITE_PATH` | `*_extended` (8 MaStR-Tabellen) | lokale SQLite-Datenbank von `open-mastr` |
| `transfer_capacities.py` | `CAPACITIES_DIR` | `capacities_conventional`, `capacities_vre` | `scripts/calc_capacities.py` |
| `transfer_demand_reg_factors.py` | `DEMAND_REG_DATA_DIR` | `demand_reg_factors` | `../regionalisierung/` |
| `transfer_shapefiles.py` | `SHAPEFILES_DIR` | `shapefile_states`, `shapefile_postcodes` | Bundesland-Umrisse, Postleitzahlgebiete (OSM) |
| `transfer_generation_data.py` | `GENERATION_DATA_DIR` | `gen_types_and_emission_factors`, `mastr_gen_types`, `matching_id_bna_eic` | handgepflegte CSVs |

Aufruf jeweils mit `python <skript>.py`, in beliebiger Reihenfolge.

- Jedes Skript legt das Zielschema an, falls es fehlt, und schreibt beim Start `Target DB: host:port/db, schema '…'`
  ins Log (ohne Passwort).
- Bei erneutem Lauf werden die Zieltabellen ersetzt. Ausnahme `transfer_capacities.py`: Es ersetzt nur die Monate,
  die im Ordner liegen, alle anderen Monate bleiben in der Tabelle.
- `transfer_mastr.py` lädt ~13 GB in Blöcken. Bei einem Verbindungsabbruch einfach neu starten, das Skript setzt dort
  fort, wo es aufgehört hat. Die Live-Tabelle wird erst ersetzt, wenn Zeilen- und Anlagenzahl mit der Quelle
  übereinstimmen.
- Standardpfad der `open-mastr`-Datenbank: `~/.open-MaStR/data/sqlite/open-mastr.db`.

**Typischer Ablauf für einen neuen Monat:** MaStR mit `open-mastr` lokal aktualisieren → `transfer_mastr.py` →
`scripts/calc_capacities.py` (aus `co2map/`) → `transfer_capacities.py`. Einmal im Jahr zusätzlich die
Regionalisierungsfaktoren (`../regionalisierung/`) und den Emissionsfaktor für Pumpspeicher
(`scripts/calc_hps_intensities.py` → `transfer_generation_data.py`).

## Prefect (noch nicht in Betrieb)

Ziel: Die Uploads sollen regelmäßig auf dem Server über den Prefect-Dienst des OEDS laufen statt von Hand.

| Datei | Inhalt |
|---|---|
| `flows.py` | Prefect-Flows um `transfer_mastr`, `transfer_capacities`, `transfer_demand_reg_factors` und `mastr_flow` |
| `mastr_flow.py` | lädt das MaStR direkt bei der Bundesnetzagentur (`open-mastr`), braucht also keine lokale Datei |
| `prefect.yaml` | Deployments auf dem Work-Pool `local-pool`; der Worker klont dieses Repo |

`mastr_flow.py` schreibt zuerst in das Schema `mastr_staging`, prüft, ob jede Tabelle mindestens 98 % der bisherigen
Zeilen hat, und tauscht erst dann in einer Transaktion: alter Stand nach `mastr_prev`, neuer Stand nach
`cosema_inputs`. Lesende sehen also nie einen halben Stand.

**Stand:**

- `mastr_flow.py` ist noch nie vollständig durchgelaufen. Der einzige komplette Versuch blieb nach ~2,5 h beim
  Verarbeiten der Solar- und Speicherdateien hängen, während der Server insgesamt nicht erreichbar war. Ob der
  Flow selbst ein Problem hat, ist offen. Getestet ist nur, dass `open-mastr` über die `search_path`-Einstellung
  wirklich in `mastr_staging` schreibt.
- Die Flows um `transfer_capacities` und `transfer_demand_reg_factors` lesen lokale Dateien, die es auf dem Server
  nicht gibt. Auf dem Server laufen sie so erst, wenn die Dateien dort erzeugt werden.
- Nichts davon ist deployt.

**To-do, bis es automatisch läuft:**

1. `mastr_flow.py` einmal vollständig manuell durchlaufen lassen (zum Testen mit `main(do_swap=False)`, dann bleibt
   `mastr_staging` zur Kontrolle stehen und `swap()` lässt sich einzeln ausführen). Bei Abbrüchen fängt der Flow
   von vorne an, eine Fortsetzung wie bei `transfer_mastr.py` fehlt.
2. Zugangsdaten für den Worker bereitstellen (z.B. Prefect-Secret-Block oder `job_variables.env`); bisher kommen sie
   nur aus der lokalen `.env`.
3. Deployen (`prefect deploy -n mastr-refresh`) und prüfen, ob der `pull`-Schritt (Klonen von `main`, Installation
   der `requirements.txt`) und die Imports aus `co2map/upload/` funktionieren.
4. Zeitplan eintragen, vorgesehen: monatlich am 1. um 05:00.
5. Prüfen, ob der Worker-Container `marktstammdatenregister.de` erreicht und genug RAM und Speicher für den Download
   hat.
6. Für Kapazitäten und Regionalisierungsfaktoren entscheiden, ob sie auf dem Server berechnet werden sollen; erst
   dann sind ihre Flows sinnvoll.
