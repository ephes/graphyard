# Persönliches Dashboard

Der eigene WSGI-Prozess `graphyard.health_site.wsgi:application` stellt
`/` (Übersicht), `/gewicht/`, `/training/`, `/login/` und `/logout/` bereit. Keine
Einbindung in die Betriebs-URLs. Nur über den lokalen HTTPS-Proxy betreiben,
der den Host prüft und X-Forwarded-Proto setzt. Beide sicheren Cookies sind
an den Host gebunden. Kein Access-Log, keine Debug-Ausgabe aktivieren.

Den Prozess unter einem eigenen Dienstkonto mit separaten Variablen starten.

- `HEALTH_HOST` ist der externe Hostname, `HEALTH_SECRET_KEY` ein eigener
  zufälliger Schlüssel und `HEALTH_DATABASE` der absolute Pfad zur privaten
  SQLite-Datei außerhalb des Quellbaums.
- `HEALTH_ORG` bezeichnet die Influx-Organisation auf 127.0.0.1:8086.
  `HEALTH_ACCOUNTS` ist ein JSON-Objekt der Form
  `{"account":{"bucket":"graphyard_health","token":"<nur Lesen>"}}`.
  Nur serverseitig setzen. Unbekannte Konten, Staff und Superuser bekommen 403.
  Traefik darf nur Heimnetz und Tailnet zulassen. Für die Anmeldung ein
  langes Zufallspasswort verwenden.
- Mit `DJANGO_SETTINGS_MODULE=graphyard.health_site.settings` im eigenen
  Environment `python -m django migrate --noinput` ausführen und ein aktives
  Benutzerkonto ohne Mitarbeiter- oder Administratorrechte bereitstellen.
  Nur die Konto-DB sichern, die Zugangskonfiguration kommt aus dem Secret-Store.

## Anmeldung

Bei einem fehlenden Cookie oder ungültigen Formular bleibt der abgelehnte
Anmeldeversuch ein HTTP 403. Die Seite bietet ein leeres Formular mit
aktuellem CSRF-Token an. Die Eingaben werden verworfen. Wenn die Prüfung
der Herkunft fehlschlägt, führt ein Link zur Anmeldung zurück. Die Seite
zeigt keine empfangenen Header oder internen Fehlermeldungen an.
Das Ziel `/training/` aus der Anmelde-URL bleibt beim erneuten Versuch erhalten.

Zur Prüfung ausschließlich erfundene, falsche Zugangsdaten verwenden.
Ein gültiger Formularversand führt dann zu HTTP 200 mit einem Formularfehler.
Ein neuer Tab mit einem anderen Cookie kann ein altes Formular ungültig machen.
Den neuen Versuch nur von der Anmeldeseite aus starten.

## Zeitraum und Bedienung

Die Übersicht öffnet die letzten 90 Tage und verlinkt auf beide Detailseiten.
30 oder 90 Tage und ein oder fünf Jahre enden heute. „Alles“ beginnt beim
ersten Eintrag der Ansicht. Unter „Zeitraum wählen“ sind Von und Bis inklusive.
Maßgeblich ist der Kalendertag in Europe/Berlin. Zeige auf ein Diagramm,
tippe es an oder gehe nach dem Fokussieren mit den Pfeiltasten durch die
Werte. Escape schließt den Hinweis. Die Tabellen zeigen jeweils 30 Einträge,
neueste zuerst.

### Körper

Unter `/gewicht/` und als Kacheln in der Übersicht erscheinen nur Reihen mit
Werten im gewählten Zeitraum. Der Link „Verlauf“ springt zum passenden
Diagramm. Die Tabelle enthält alle angezeigten Körpermaße, neueste zuerst.

Die Seite liest [Einzelwerte](health-auto-export.md) aus `health_metric`
(Feld `qty`) über die Sample-Serien hinweg.

| Körpermaß | Metrik | Einheit im Export |
| --- | --- | --- |
| Gewicht | weight_body_mass | kg |
| Körperfettanteil | body_fat_percentage | % (0 bis 100) |
| Fettfreie Masse | lean_body_mass | kg |
| BMI | body_mass_index | count (Anzeige in kg/m²) |
| Körpergröße | height | cm |
| Taillenumfang | waist_circumference | cm |

Die **Fettmasse** ist Gewicht in kg × Körperfettanteil ÷ 100. Dafür zählt
der exakt gleiche UTC-Zeitstempel (bei HealthPush dieselbe Sekunde).
Wir kombinieren nur eindeutige Werte, unabhängig von der Quelle. Mehrfach
identische Paare zählen einmal. Bei widersprüchlichen Werten, fehlendem
Partner, Gewicht ≤ 0 oder Anteil außerhalb von 0 bis 100 % entfällt das Paar.
Erst danach berechnen wir Tagesmittel. Die fettfreie Masse stammt direkt
aus Health. Muskelmasse, Knochenmasse und Wasseranteil werden nicht geschätzt.

Die Punkte zeigen Einzelwerte. Änderungen des Fettanteils sind in
Prozentpunkten angegeben. Für die Linie zählt jeder Messtag gleich. Das Mittel
berücksichtigt den jeweiligen Tag und die sechs vorherigen Kalendertage,
auch vor dem gewählten Beginn. Tage ohne Messung tragen nichts bei.
Mehr als sieben Tage Abstand unterbrechen die Linie. Über 400 bzw. 2800 Tage
fasst die Grafik Tagesmittel und Trend in Abschnitte von sieben bzw. 30 Tagen
zusammen, unterbrochen an Lücken. Die Kennzahlen verwenden die unverdichteten
Werte. Die Wochenrate ist die Differenz der Trendwerte am letzten und ersten
Messtag, geteilt durch deren Tagesabstand und mit sieben multipliziert.

### Training

Pro Trainings-ID und Start zählt ein Name. Die Balken zeigen Anzahl,
Stunden und, soweit bekannt, Kilometer je ISO-Woche ab Montag, bei mehr
als 370 Tagen je Kalendermonat. Randperioden enthalten nur die gewählten
Tage. Die Gesamtdauer wird auf volle Minuten gerundet (z. B. 18 h 21 min).
Die Dauer einzelner Trainings steht in der Tabelle in h:mm:ss. Die Seite
zeigt bekannte Sportarten auf Deutsch an. Für unbekannte Namen und als
Grundlage des Sportfilters bleibt die Bezeichnung aus dem Export erhalten.

Wähle für den Tempovergleich eine einzelne Sportart. Hat sie im neuen
Zeitraum keine Einheiten, zeigt die Seite wieder alle verfügbaren Sportarten
und weist auf den zurückgesetzten Filter hin. Der Durchschnitt
in km/h ist die Summe der Distanzen geteilt durch die Summe der zugehörigen
Stunden. Nur Einheiten mit positiver Strecke und Dauer zählen. Die Linie
nutzt die aktuelle und bis zu drei vorherige Kalenderperioden, die Punkte
jeweils eine. Die Änderung vergleicht die zweite mit der ersten Hälfte der
gewählten Kalendertage. Bei ungerader Zahl zählt der mittlere Tag zur
zweiten Hälfte. Ohne Daten in beiden Hälften bleibt die Änderung offen.
Die schnellste Einheit ab zehn Minuten bezieht sich auf das ganze Training
im gewählten Zeitraum. Strecke und Höhenprofil können unterschiedlich sein.

HealthPush übermittelt vorhandene Strecken in Metern. [Health Auto Export v2](https://help.healthyapps.dev/en/health-auto-export/export-format/workouts/)
kann `distance.qty` und `distance.units` (km, m, mi oder yd) im gespeicherten
Original liefern. Der Server liest dafür die von `record_chunks` bezeichneten
Felder `record_0` bis `record_N`. Fehlende oder unbekannte Strecken werden
nicht geschätzt. Das Original gelangt nicht in die Seite. Die festen,
kontogebundenen Abfragen nutzen die Berliner Tagesgrenzen des Zeitraums,
bei den Körpermaßen zusätzlich sechs Tage Vorlauf. Die Seite verarbeitet das
Original je Training einzeln und filtert die Sportart im Serverprozess. Die
Diagramme sind SVG, mit lokalem JavaScript für die Bedienung und ohne CDN.

## Synthetische Vorschau

`uv run pytest tests/test_health_site.py` prüft ausschließlich Testdaten.
`uv run python scripts/health_preview.py /tmp/health-preview` erzeugt sechs
HTML-Ansichten über den lokalen Django-Testclient mit In-Memory-Konto und
zwölf Jahren erfundener Daten. Kein Server und kein Influx-Zugriff nötig.
Für Aufnahmen auf einem Rechner mit installiertem Playwright-Chromium
außerhalb der Sandbox aus dem Graphyard-Checkout ausführen:

```sh
heavy-slot --dir ~/.cache/heavy-slot/gui --slots 1 --max-load 0 -- heavy-slot -- uv run --with playwright python scripts/health_preview.py /tmp/health-preview --screenshots
```

Der Browser erhält ausschließlich die gerenderten Testseiten. Das Skript
prüft die Seitenbreite und die Hinweise und schreibt PNGs mit den Endungen
`-390.png` und `-1280.png`. Bei Live-Prüfungen nur Schema und Anzahlen
abfragen. Die Sichtprüfung mit eigenen Daten übernimmt der Kontoinhaber.
