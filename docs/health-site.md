# Persönliches Dashboard

Der eigene WSGI-Prozess `graphyard.health_site.wsgi:application` stellt
`/` (Gewicht), `/training/`, `/login/` und `/logout/` bereit. Keine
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

## Messwerte

Die Ansicht liest aus den [Exportdaten](health-auto-export.md) alle
Gewichtspunkte (weight_body_mass, kg, qty) über die Sample-Serien hinweg.
Pro Trainings-ID und Start zählt ein Name. Die Dauer erscheint in h:mm:ss,
die ISO-Woche beginnt am Montag um 00:00 Uhr in Europe/Berlin.
Die Tests in `tests/test_health_site.py` verwenden ausschließlich Testdaten.
Bei Live-Prüfungen nur Schema und Anzahlen abfragen. Die Sichtprüfung
übernimmt der Kontoinhaber selbst.
