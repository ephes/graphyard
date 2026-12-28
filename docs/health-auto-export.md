# Health Auto Export

Graphyard empfängt Apple-Health-Metriken und Workouts per REST und schreibt
sie in den separaten InfluxDB-Bucket `graphyard_health`. Der bestehende
Monitoring-Datenpfad bleibt getrennt. Es gibt keinen Export an die Work-App,
Home Assistant oder ein Sprachmodell.

## App einrichten

1. In Health Auto Export Premium den gewünschten Lesezugriff auf Apple Health
   erlauben. Zwei Automationen vom Typ **REST API** anlegen. Als Datentyp einmal
   **Health Metrics** und einmal **Workouts** wählen. Für die Withings-Waage
   unter den Metriken **Body Mass** und die gewünschten Körpermaße auswählen.
   Das [Dashboard](health-site.md#körper) beschreibt Namen und Einheiten der
   Einzelwerte von HealthPush. Der Empfänger übernimmt auch andere Namen
   und Einheiten unverändert als getrennte Reihen.
2. In beiden Automationen die URL
   `https://graphyard.home.xn--wersdrfer-47a.de/v1/health-auto-export` und unter
   **HTTP Headers** den Schlüssel `Authorization` mit dem Wert
   `Bearer <persönliches Token>` eintragen. Das iPhone erreicht die URL im
   Heimnetz oder über Tailscale.
3. **JSON**, **Version 2**, **Sync Frequency** von **1 Stunde** und
   **Date Range** auf **Default** setzen. Das überlappende Fenster umfasst
   gestern und heute. Für Metriken **Summarize Data** ausschalten. **Batch
   Requests** für große Exporte einschalten. **Include Workout Metrics** nach
   Bedarf einschalten und **Include Route Data** auswählen, wenn auch
   GPS-Koordinaten gespeichert werden sollen.
4. Beide Automationen aktivieren und iOS **Background App Refresh** erlauben.
   iOS entscheidet, wann der Hintergrundlauf tatsächlich stattfindet. Für
   längere Lücken gibt es **Manual Upload** mit einem eigenen Datumsbereich.

[REST-API-Anleitung der App](https://help.healthyapps.dev/en/health-auto-export/automations/rest-api/)
und [JSON-Format](https://help.healthyapps.dev/en/health-auto-export/export-format/)

## Betrieb und Datenformat

- Der Empfänger verwendet `GRAPHYARD_HEALTH_EXPORT_TOKEN`. Ohne Token bleibt
  der Endpunkt deaktiviert. Der Deploy lädt das Token aus dem SOPS-Key
  `health_export_token`. Die HTTPS-Route erlaubt nur festgelegte
  Quellnetze und reicht den Bearer-Header an Graphyard weiter. Der
  reguläre Deploy legt den Bucket an. Bei eigenem InfluxDB-Betrieb den
  Bucket vor der Aktivierung anlegen und dem konfigurierten `INFLUX_TOKEN`
  Schreibzugriff darauf geben.
- Der Endpunkt beantwortet erfolgreiche POSTs mit HTTP 204. Fehler enthalten
  nur allgemeine Statusmeldungen. HTTP 503 bedeutet, dass InfluxDB die
  Speicherung nicht bestätigen konnte. Derselbe Export lässt sich erneut
  senden. Für diesen Endpunkt wartet Graphyard bis zu 30 Sekunden auf
  InfluxDB statt `INFLUX_TIMEOUT_MS`: Beim ersten Abgleich alter Daten legt
  InfluxDB je Woche eine neue Shard an, was länger als 10 Sekunden dauern kann. Der Empfänger akzeptiert bis zu 4 MiB pro JSON-Request.
- `GET /v1/health` nennt unter `components.health_export` nur, wann zuletzt ein
  Export mit Inhalt gespeichert wurde (`last_success`) und wie viele Sekunden das
  her ist (`age_seconds`), beides `null` vor dem ersten. Abgelehnte und leere
  Exporte zählen nicht. Der Gesamtstatus bleibt davon unberührt, weil Exporte
  keinen festen Takt haben. Wer Ausfälle bemerken will, prüft `age_seconds` in
  der eigenen Überwachung gegen eine passende Grenze. Ohne Token fehlt der Eintrag.
- `health_metric` verwendet den Messzeitpunkt, den Metriknamen, die Einheit
  und eine aus dem Sample gebildete Kennung. Die bekannten Datumsfelder
  direkt am Sample werden dafür nach UTC normalisiert. Auch verschiedene Messwerte
  aus derselben Sekunde bleiben erhalten. Geänderte Zusammenfassungen
  gelten als neue Samples. Die Kennung belegt eine Influx-Serie je Sample.
  Flux-Abfragen können nach den benötigten Dimensionen neu gruppieren,
  etwa mit `group(columns: ["metric", "units", "_field"])`. `health_workout` verwendet die Startzeit und
  die Workout-ID, bei älteren Exporten ersatzweise eine Kennung aus Name
  und Zeitraum. InfluxDB aktualisiert Punkte mit derselben Identität.
- Neben `metrics` und `workouts` nimmt der Empfänger unter `data.daily`
  Tageswerte an. Sie gehören zu einem Kalendertag statt zu einem Zeitpunkt.

  ```json
  {"data": {"daily": [{"name": "step_count", "units": "count", "data": [
    {"date": "2026-01-03", "qty": 8123}, {"date": "2026-01-04", "qty": null}]}]}}
  ```

  `health_daily` hat nur die Tags `metric` und `units`, das Feld `qty` und als
  Zeit 12 Uhr UTC des Tages. Dieser Zeitpunkt liegt in Europe/Berlin immer am
  selben Kalendertag. Erneutes Senden überschreibt den Tag, eine Korrektur
  ersetzt ihn. `null` zieht einen Wert zurück. InfluxDB kann eine Zahl nicht
  durch null ersetzen, deshalb steht dort dann −1. Abfragen müssen negative
  Werte ausschließen. Negative Zahlen im Export lehnt der Empfänger ab.
  HealthPush sendet `step_count` in `count` und `sleep_duration` in `min`.
- Gängige numerische Messfelder stehen direkt als Float zur Verfügung,
  darunter `qty`, `min`, `avg` und `max`. Workouts haben die Felder
  `name` und `duration` in Sekunden. Das vollständige Sample oder Workout
  lässt sich aus `record_0` bis `record_<record_chunks - 1>` in dieser
  Reihenfolge als JSON zusammensetzen. Dazu gehören optionale Trainingsreihen,
  Ereignisse und Routen.
