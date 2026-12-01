# co2map/regionalisierung/

Berechnet die **Regionalisierungsfaktoren des Stromverbrauchs**: für jede Stunde den Anteil jedes Bundeslandes am
deutschen Verbrauch. Die CO2-Map verteilt damit den bundesweiten ENTSO-E-Verbrauch auf die Bundesländer
(`cosema_inputs.demand_reg_factors`, gelesen in `cosema/input_output/local_files.py`).

Methode und ursprüngliche Implementierung: MatzeBaer.

## Methode

1. **Gewichte je Bundesland** aus regionalen Statistiken, je Sektor eine Kenngröße (Auswahl in
   `configs/config.yaml`), aktuell:
   - Haushalte: Anzahl der Haushalte (Destatis GENESIS 31231),
   - Landwirtschaft: landwirtschaftliche Fläche (Destatis GENESIS 41141),
   - Industrie: Anzahl der Industriestandorte (Hotmaps Industrial Database, per Geometrie den Bundesländern
     zugeordnet).
2. **Standardlastprofile** des BDEW (H25 Haushalt, G25 Gewerbe, L25 Landwirtschaft) in 15-Minuten-Auflösung, je
   Bundesland mit eigenem Kalender (Monat, Werktag/Samstag/Feiertag, landesspezifische Feiertage). Auf H25 wird die
   Dynamisierungsfunktion des BDEW angewendet.
3. **Synthetisches Lastprofil je Bundesland** = Summe der mit den Gewichten skalierten Sektorprofile.
4. **Kalibrierung:** Die Sektorgewichte werden so skaliert, dass die bundesweiten Sektoranteile denen der
   AG Energiebilanzen (Auswertungstabellen, Spalte 2024) entsprechen.
5. **Anteile:** Profil je Bundesland geteilt durch die Summe aller Profile, gemittelt auf Stunden. Berlin, Hamburg
   und Bremen werden Brandenburg, Schleswig-Holstein und Niedersachsen zugeschlagen, weil die Map 13 Regionen
   modelliert.

Die Anteile hängen nur vom Kalender und den Gewichten ab, nicht vom tatsächlichen Verbrauch. Darum wird mit einer
konstanten Platzhalter-Last gerechnet, und die Faktoren lassen sich für beliebige Jahre im Voraus berechnen, auch
für künftige.

## Nutzung

```
cd co2map/regionalisierung
pip install -r requirements.txt
python generate_factors.py 2019 2027
```

Schreibt `data/outputs/demand_reg_factors_<Jahr>.csv`: Spalte `datetime` (UTC, stündlich) und eine Spalte je
Bundesland-Kürzel, jede Zeile summiert sich zu 1. Danach mit `../upload/transfer_demand_reg_factors.py` hochladen
(`DEMAND_REG_DATA_DIR` = Ausgabeordner). Der Upload ersetzt die ganze Tabelle, der Ordner muss also alle Jahre
enthalten.

Optionen: `--inputs <Ordner>` (Standard `data/inputs`), `--out-dir <Ordner>` (Standard `data/outputs`).
Ein Jahr dauert etwa 20 Sekunden.

## Eingabedaten

Die Dateien liegen nicht im Repo (`data/` ist in `.gitignore`) und gehören nach `data/inputs/`. Dateinamen und
Quellen stehen in `configs/config.yaml`. Für die aktuelle Auswahl werden gebraucht:

| Datei | Inhalt | Quelle |
|---|---|---|
| `Kopie_von_Repräsentative_Profile_BDEW_H25_G25_L25_P25_S25_Veröffentlichung.xlsx` | Standardlastprofile | BDEW |
| `31231-01-02-4.csv` | Haushalte je Region | Destatis GENESIS |
| `41141-01-01-4.csv` | landwirtschaftliche Betriebe und Flächen | Destatis GENESIS |
| `Industrial_Database.csv` | Industriestandorte mit Koordinaten | Hotmaps |
| `NUTS_RG_20M_2024_4326.gpkg` | NUTS-Regionen (Zuordnung der Standorte) | Eurostat GISCO |
| `EBD24e_Auswertungstabellen_deutsch.xlsx` | Stromverbrauch je Sektor (Kalibrierung) | AG Energiebilanzen |

`configs/data.yaml` enthält die Zuordnungen zwischen Bundesland-Namen, NUTS-1-Codes, Kürzeln und Statistik-Codes.

## Aufbau

| Pfad | Inhalt |
|---|---|
| `generate_factors.py` | Einstieg: Faktoren für einen Jahresbereich berechnen und speichern |
| `src/regionalization/main.py` | Ablauf für ein Jahr (`compute_demand_reg_factors`) |
| `src/regionalization/data/genesis.py` | Einlesen der regionalen Statistiken, Gewichte je Sektor |
| `src/regionalization/data/load_profiles.py` | BDEW-Profile, Kalender je Bundesland, H25-Dynamisierung |
| `src/regionalization/models/shares.py` | Profile je Bundesland, Kalibrierungsfaktoren, Anteile |
| `src/regionalization/models/allocation.py` | Verteilung der Last, Zusammenlegen der Stadtstaaten |
| `src/regionalization/utils/validation.py` | Abgleich mit AG Energiebilanzen, Summenprüfung |
| `src/regionalization/helpers/config.py` | Einlesen der YAML-Konfiguration |
