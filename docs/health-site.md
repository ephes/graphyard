# Persönliches Dashboard

Der eigene WSGI-Prozess `graphyard.health_site.wsgi:application` stellt
`/` (Übersicht), `/gewicht/`, `/alltag/`, `/training/`, `/ziele/`, `/versuche/`, `/login/` und `/logout/` bereit. Keine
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
Das Ziel `/alltag/`, `/training/`, `/ziele/` oder `/versuche/` aus der Anmelde-URL bleibt beim erneuten Versuch erhalten.
Jeder Aufruf verlängert die Anmeldung. Sie endet nach zwei Wochen ohne Besuch.

Zur Prüfung ausschließlich erfundene, falsche Zugangsdaten verwenden.
Ein gültiger Formularversand führt dann zu HTTP 200 mit einem Formularfehler.
Ein neuer Tab mit einem anderen Cookie kann ein altes Formular ungültig machen.
Den neuen Versuch nur von der Anmeldeseite aus starten.

## Meldungen

Fehlerseiten behalten Navigation und „Abmelden“. Antwortet InfluxDB nicht, zeigt die
Seite „Daten derzeit nicht verfügbar“ (HTTP 503), nur `/versuche/` läuft
ohne Gewicht weiter. Ein Formular aus einem alten Tab, etwa nach einer neuen
Anmeldung in einem anderen, speichert nichts und führt mit „Seite neu laden“ zurück (HTTP 403).
Liegt „Von“ nach „Bis“, bleiben beide Eingaben zum Korrigieren stehen (HTTP 400).

## Zeitraum und Bedienung

Die Übersicht öffnet die letzten 90 Tage. Die Kacheln zeigen Gewicht,
Laufpace mit Ziellinie, Training samt Sportarten, Schritte, Schlaf und die übrigen Körperwerte
als kompakte Zeilen mit Verlaufslinie. Sie verlinken auf die Detailseiten.
Die Trainingsseite startet ohne Zeitangabe mit fünf Jahren. Die Pace-Kachel
zeigt den Schnitt im gewählten Zeitraum, den Zielstatus, den Anteil schnellerer
Läufe, das Diagramm und einen Link zum gleichen Zeitraum. Den Verlauf über
fünf Jahre öffnet „5 J“ oben auf Übersicht,
Körper und Training.
30 oder 90 Tage und ein oder fünf Jahre enden heute. „Alles“ beginnt beim
ersten Eintrag der Ansicht. Unter „Zeitraum wählen“ sind Von und Bis inklusive.
Maßgeblich ist der Kalendertag in Europe/Berlin. Zeige auf ein Diagramm,
tippe es an oder gehe nach dem Fokussieren mit den Pfeiltasten durch die
Werte. Escape schließt den Hinweis. Die Zeitachse beschriftet Wochen-, Monats-
oder Jahresanfänge. Die Tabellen zeigen jeweils 30 Einträge, neueste zuerst.
Rechenregeln stehen auf den Seiten unter „So rechnen wir“.

### Ladezeit und Aktualität

Bei langen Zeiträumen liest der Server die Daten in Blöcken von Berliner
Kalendertagen. Die letzten 96 Tage der Auswahl fragt er bei jedem Aufruf
neu ab, einschließlich der Prüfung des Influx-Zugriffs. Für den älteren
Teil laufen bis zu drei Abfragen gleichzeitig. Körperdaten kommen in
96-Tage-Blöcken, Trainings und Tageswerte in 365-Tage-Blöcken. Über 15 Jahre zurück sind
die Blöcke drei Jahre lang, damit „Alles“ bis 1970 auch bei wenig älteren
Daten mit wenigen weiteren Abfragen auskommt. Die Sortierung, Tagesmittel,
Paarung zur Fettmasse und der Vorlauf für Vergleiche bleiben erhalten.

Der Server verwendet ältere Blöcke bis zu 60 Sekunden lang erneut, getrennt
nach Konto, Influx-Organisation, Bucket, Leseberechtigung, Abfrage und
Datumsgrenzen. Der lokale Django-Speicher enthält für Trainings nur Start,
Sportart, Dauer und Strecke. Wenn sich der jüngste Block einer Abfrage
ändert, lädt der Server auch deren ältere Blöcke neu. Reine Nachimporte
oder Korrekturen früherer Tage können bis zu einer Minute später erscheinen.
Ziele und Zugriffsrechte werden bei jedem Aufruf geprüft. Den Cache im
Prozess belassen. Keine Seiten oder Trainingsoriginale zwischenspeichern.

Bei der Fehlersuche die Abfragezeit für fünf Jahre am Stück und in
Blöcken vergleichen, dabei die Ausgabe direkt verwerfen. Ein langer Scan
über viele Serien und Wochenshards kann deutlich teurer als die Summe der
kurzen Abfragen sein. Für diese Änderung ist keine Datenmigration nötig.
Für ein Update allein der Website in ops-control den freigegebenen
Graphyard-Commit über `DEPLOY_REF` wählen. Erst den Plan mit
`just pyinfra-check graphyard_health macmini` auf unerwartete Änderungen
prüfen, dann `just deploy-one graphyard_health macmini` ausführen.
Dienststatus, anonymen Redirect auf `/` und HTTP 200 für `/login/` prüfen.
Bei Fehlern den vorigen Stand über denselben Ablauf wiederherstellen.

### Körper

Unter `/gewicht/` und in der Übersicht erscheinen nur Reihen mit
Werten im gewählten Zeitraum. Ein Klick auf einen Körperwert springt zum
passenden Diagramm. Die Tabelle hat eine Zeile je Messzeitpunkt und eine
Spalte je Körpermaß. Verschiedene Werte zum selben Zeitpunkt stehen in einer Zelle, gleiche einmal.
Sekunden erscheinen nur, wenn sie zwei Zeilen unterscheiden.

Manche Quellen legen eine Messung mehrfach ab, etwa genau und auf eine
Nachkommastelle gerundet. Liegen alle Werte eines Körpermaßes zum selben Zeitpunkt höchstens
0,05 auseinander, gelten sie als eine Messung mit ihrem Mittelwert. Das gilt
für Anzahl, Tagesmittel, Fettmasse und die Auswertung der Versuche. Bei
größerem Abstand bleiben alle Werte erhalten.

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
zusammen und zeigt nur noch die Trendlinie. Bei 30-Tage-Abschnitten setzt
sie erst nach mehr als 30 Tagen ohne Messung neu an. Die Kennzahlen
verwenden die unverdichteten Werte. Die Rate ist die Differenz der Trendwerte
am letzten und ersten Messtag, geteilt durch deren Tagesabstand. Sie gilt
pro Woche, über 180 Tagen Zeitraum pro Monat und über 800 Tagen pro Jahr.

### Alltag

Unter `/alltag/` und in zwei Kacheln der Übersicht stehen Schritte und Schlaf.
Die Seite liest [Tageswerte](health-auto-export.md#betrieb-und-datenformat)
aus `health_daily`, je Tag genau einen Wert.

| Wert | Metrik | Einheit im Export | Tag |
| --- | --- | --- | --- |
| Schritte | step_count | count | Kalendertag in Europe/Berlin |
| Schlaf | sleep_duration | min (Anzeige in h:mm) | Tag des Aufwachens |

- **Tag.** Die Punkte zeigen einzelne Tage, die Tabelle jeden Kalendertag seit
  dem ersten Wert im Zeitraum. Fehlt ein Wert, steht dort „keine Daten“.
  Solche Tage gehen nirgends als null ein.
- **Wochenmittel.** Die Balken zeigen das Mittel der Tage mit Daten je
  ISO-Woche, bei mehr als 370 Tagen je Monat und bei mehr als sechs Jahren je Jahr.
  Der Hinweis nennt die Zahl der Tage.
- **Trend.** Linie, Lücken, Zusammenfassung und Rate folgen denselben Regeln wie bei den
  [Körperwerten](#körper).
- **Heute.** Die Schritte von heute stehen als „bisher“ daneben und zählen erst
  ab morgen in Mittel und Trend. Hat das iPhone abends nicht mehr gesendet,
  bleibt ein Tag bis zum nächsten Versand zu niedrig.

### Training

Pro Trainings-ID und Start zählt ein Name. Die Balken zeigen Anzahl,
Stunden und, soweit bekannt, Kilometer je ISO-Woche ab Montag, bei mehr
als 370 Tagen je Kalendermonat und bei mehr als sechs Jahren je Kalenderjahr.
Randperioden enthalten nur die gewählten Tage. Die Gesamtdauer wird auf volle
Minuten gerundet (z. B. 18 h 21 min), ab 100 Stunden auf volle Stunden.
Die Dauer einzelner Trainings steht in der Tabelle in h:mm:ss. Die Seite
zeigt bekannte Sportarten auf Deutsch an. Für unbekannte Namen und als
Grundlage des Sportfilters bleibt die Bezeichnung aus dem Export erhalten.

#### Laufpace

Oben unter `/training/` siehst du bei „Alle“ die Läufe aus den Exporten
„Running“ und „Laufen“. Ein einzelner Sportfilter beschränkt die Auswertung
auf diesen Exportnamen. Oben im Diagramm ist schneller. Die blassen Punkte
zeigen einzelne Läufe. Die grüne Linie verbindet die Wochenmittel, bei mehr
als 370 Tagen die Monatsmittel. Die violette Linie zeigt den Schnitt über die
aktuelle und bis zu drei vorherige Kalenderperioden innerhalb der Auswahl.
Perioden ohne Lauf unterbrechen die Linien.

Für alle Schnitte gilt Gesamtzeit geteilt durch Gesamtstrecke in Kilometern.
Es zählen Läufe ab 1 km mit 2:30 bis 15:00 min/km einschließlich der Grenzen.
Das gilt auch für die Laufbestwerte und den Quartalsvergleich. Umfang und
Einheitenliste bleiben vollständig. Der beste Monat hat die niedrigste
Durchschnittspace innerhalb der Auswahl, auch bei Teilmonaten.
Die Änderung in min/km vergleicht den Schnitt mit den gleich vielen Tagen
direkt davor. Minus bedeutet schneller. Fehlen dort gültige Läufe, etwa bei
„Alles“, steht ein Strich. Für den Vergleich beginnt die Trainingsabfrage
gegebenenfalls früher als der Vorlauf für die Wochenbalken.

Die gestrichelte Linie markiert das persönliche Ziel. Unter
`/ziele/` kannst du den Vorschlag von 6:00 min/km
durch einen Wert über 2:30 bis einschließlich 15:00 ersetzen und wieder
zurücksetzen. Das Ziel gilt für den Durchschnitt aller ausgewerteten Läufe
und bleibt unabhängig von den Monatszielen je Distanzklasse. Der Anteil
zählt jeden gültigen Lauf einmal. Für beide Vergleiche muss die ungerundete
Pace strikt unter dem Ziel liegen. Die Anzeige rundet auf ganze Sekunden.

#### Tempo und Umfang je Sportart

Wähle für den Tempovergleich eine einzelne Sportart. Hat sie im neuen
Zeitraum keine Einheiten, zeigt die Seite wieder alle verfügbaren Sportarten
und weist auf den zurückgesetzten Filter hin. Für Laufen, Gehen und Wandern zeigt
die Seite die Pace in min/km (Gesamtdauer durch Gesamtstrecke, kleiner ist
schneller) und zusätzlich den Gesamtschnitt in km/h. Für Radfahren und
weitere Sportarten gilt km/h (Gesamtstrecke durch Gesamtstunden).
Nur Einheiten mit positiver Strecke und Dauer zählen zum Tempo. Für Läufe gelten zusätzlich die Grenzen oben. Die Linie
nutzt die aktuelle und bis zu drei vorherige Kalenderperioden im Zeitraum,
die Punkte jeweils eine. Die Änderung vergleicht die zweite mit der ersten
Hälfte der gewählten Kalendertage. Bei ungerader Zahl zählt der mittlere Tag
zur zweiten Hälfte. Für die Änderung braucht jede Hälfte gültige Werte.

Je Sportart zeigen zwei Diagramme pro Distanzklasse die mittlere Dauer einer
Einheit in Minuten als Balken und das Tempo als Linie, schneller ist oben.
Bis 200 Tage gilt ein Punkt je Monat, darüber je Quartal. Grenzen sind 5, 10 und 15 km,
für Rad und Handbike 10, 25 und 50 km. Auf der Grenze beginnt die nächste
Klasse. Neben der schnellsten Einheit ab zehn Minuten steht für jede Grenze
die schnellste **ganze Einheit** mindestens dieser Länge, unabhängig von
ihrer Dauer. Maßgeblich ist das Durchschnittstempo. Aus den Summen lassen
sich weder Zwischenzeiten noch Höhenprofil oder Belastungsintensität ableiten.
HealthPush sendet keinen Durchschnittspuls.

Bei einer Sportart vergleichen die Wochenbalken für Dauer und bekannte
Kilometer mit dem Mittel der vier vollen Vorwochen (Linie). Dafür liest
die Trainingsseite ab dem Montag vier Wochen vor der ersten sichtbaren
Woche. Wochen ohne erfasste Einheiten gehen mit null ein. Der zusätzliche
Vorlauf beeinflusst weder Sportfilter noch Zeitraumwerte. Bei Monats- und
Jahresbalken entfällt der Wochenvergleich.
„Längste Einheiten je Monat“ zeigt Strecke und Dauer separat mit Datum.

HealthPush übermittelt vorhandene Strecken in Metern. [Health Auto Export v2](https://help.healthyapps.dev/en/health-auto-export/export-format/workouts/)
kann `distance.qty` und `distance.units` (km, m, mi oder yd) im gespeicherten
Original liefern. Der Server liest dafür die von `record_chunks` bezeichneten
Felder `record_0` bis `record_N`. Fehlende oder unbekannte Strecken werden
nicht geschätzt. Das Original gelangt nicht in die Seite. Die festen,
kontogebundenen Abfragen nutzen die Berliner Tagesgrenzen des Zeitraums,
bei den Körpermaßen zusätzlich sechs Tage Vorlauf. Die Seite verarbeitet das
Original je Training einzeln und filtert die Sportart im Serverprozess. Die
Diagramme sind SVG, mit lokalem JavaScript für die Bedienung und ohne CDN.

### Trainingsziele

Unter `/ziele/` gelten für die folgenden wiederkehrenden Ziele aktuelle Berliner Kalenderperioden unabhängig vom
Trainingsfilter. Wähle eine Sportart und gib dein Ziel ein. Erneutes Speichern
derselben Kombination aktualisiert es. Die Ziele wiederholen sich, bis du
sie entfernst. Auch Einheiten vor dem Speichern in derselben Periode zählen.

- Einheiten pro Woche (1 bis 100) und Kilometer pro Woche, Monat oder Jahr
  vergleichen den erreichten Anteil mit der bereits verstrichenen Kalenderzeit,
  die ein Strich im Balken markiert.
  Nicht erfasste Strecken fehlen in der Summe. Wochen beginnen montags.
- Zieltempo pro Distanzklasse und Monat gilt für die schnellste ganze Einheit
  der Klasse. Beispiel für Laufen: 5:30 bedeutet höchstens fünf Minuten und
  30 Sekunden je Kilometer. Beim Rad gilt mindestens die gewählte km/h-Zahl.
  Der Balken vergleicht tatsächliche mit angestrebter Geschwindigkeit.
  Ein einzelner Versuch kann das Ziel erreichen, daher bleibt es bis dahin
  offen, ohne zeitanteiliges Soll.
- Ein Vorschlag braucht vier aktive Wochen unter den letzten acht vollen
  Wochen, davon eine unter den letzten zwei. Wir teilen die Anzahl der
  Einheiten durch acht und runden ab. Erst ab acht Einheiten gibt es dafür
  einen Vorschlag. Sind alle Strecken
  bekannt, erhöhen wir den Wochenschnitt um 5 % und runden auf volle
  Zehntelkilometer ab. Erst „Übernehmen“ speichert den Vorschlag.

Vor dem Neustart die oben beschriebene Migration ausschließlich mit den
Health-Einstellungen ausführen. In ops-control ruft `just deploy-one
graphyard_health macmini` beim Codewechsel den Schritt „Migrate and
reconcile the health account“ auf. Er führt `migrate` mit den Health-Einstellungen
aus und prüft auf ausstehende Migrationen. Die Tabelle `health_site_traininggoal` liegt mit den
Anmeldekonten in der privaten SQLite-Datei und gehört zu deren Sicherung.
Sie enthält je Benutzer, Sportart und Zielart genau einen Zielwert (Pace
in Sekunden je km). Änderungen erfordern eine Anmeldung und einen gültigen
CSRF-Token. Die Seite liest die letzten acht vollen Wochen und die aktuelle
Woche, für bestehende Jahresziele gegebenenfalls ab Jahresbeginn.

### Versuche

Unter `/versuche/` probierst du eine Gewohnheit oder ein kleines Paket aus und
siehst am Ende, ob es in den Alltag passt und ob sich die Richtung deines
Gewichts geändert hat. Ein Versuch ist geplant, läuft oder ist beendet, und es
läuft immer nur einer. Oben erklärt die Seite, was ein Versuch zeigen kann, was
nicht und wann du in die Praxis gehen solltest.

- **Vorlagen** füllen nur das Formular aus. Zu jeder steht, warum sie helfen
  kann, was laut Studien zu erwarten ist, wie sicher das ist und woher die
  Zahlen stammen. Texte und Quellen stehen in `ideas.py`. Eine Zahl nur
  zusammen mit ihrer Quelle ändern. Dieselbe Erklärung steht beim geplanten und beim laufenden
  Versuch, solange Name oder Beschreibung der Vorlage gleich geblieben sind.
  Gespeichert wird die Zuordnung nicht.

- **Abhaken.** Ein Tipp auf „Heute geschafft“ genügt. Die letzten sieben Tage
  lassen sich antippen und ändern (offen, geschafft, nicht geschafft). Der
  Knopf sendet den angezeigten Tag und den Zielzustand. Doppeltes Tippen oder
  eine Seite von gestern verfälscht nichts. Mehrere schnelle Tipps
  nacheinander speichert der Server der Reihe nach. Bei einem Wochenziel zählen
  stattdessen die erfassten Trainings in Sieben-Tage-Blöcken ab dem Start.
  Mit „Nur Krafttraining“ zählen davon nur Einheiten, deren Name im Export
  „Strength Training“ oder „Krafttraining“ enthält.
- **Schrittziel.** Mit einem Ziel zwischen 500 und 100.000 Schritten zählt jeder
  Tag von selbst: geschafft ab dem Ziel, sonst nicht geschafft, heute bis dahin
  offen. Ein Tipp auf einen der letzten sieben Tage geht vor und ist
  umrandet. Weiteres Tippen führt zurück zu den gezählten Schritten. Tage ohne
  Daten heißen „keine Daten“ (?) und zählen weder als geschafft noch als nicht
  geschafft. Fehlen sie an mehr als 30 % der Tage, gibt es kein Urteil. Ein
  Versuch zählt entweder Trainings oder Schritte.
- **Ohne InfluxDB.** Ein gültiges Formular liest dort nichts. Antwortet InfluxDB beim
  Anzeigen nicht (Zeitgrenze fünf Sekunden je Verbindung oder Lesevorgang),
  fehlen nur Gewicht und Auswertung. Abhaken geht trotzdem.
- **Pausen** (Feiertage, Reise, Krankheit) gehören zum Konto und gelten für
  alle Versuche. Sie zählen weder bei den Häkchen noch bei Richtung und Auswertung,
  nur bei der Frage, ob das Gewicht vor dem Start ruhig war.
  Das 7-Tage-Mittel und die Obergrenze berücksichtigen weiter jede Messung,
  wie auf der Körperseite. Geplante
  Pausen brauchen ein Ende. „Weiter ab heute“ beim laufenden Versuch
  beendet alle Pausen, die heute gelten, mit dem gestrigen Tag. Eine heute
  begonnene entfällt ganz. „Weiter“ in der Liste betrifft nur die gewählte Pause.
- **Obergrenze.** Haltegewicht plus Spielraum. Der Hinweis mit dem eigenen
  Vorsatz erscheint, wenn das auf 0,1 kg gerundete 7-Tage-Mittel darüber liegt.
  Genau auf der Grenze erscheint er nicht.
- **Ende.** Am Tag nach dem geplanten Ende erscheint die Auswertung mit
  „Behalten“, „Weglassen“ und „4 Wochen verlängern“ (höchstens 364 Tage). Sie
  bleibt auf dieses Ende bezogen, auch wenn die Entscheidung später fällt.
  Unter „Bisher“ ist sie weiter abrufbar.

#### Rechenregeln

Alle Rechnungen verwenden Tagesmittel nach Berliner Kalendertagen und stehen in
`trend.py`. Die Seite speichert kein Urteil, sondern rechnet bei jedem Aufruf neu.

| Größe | Regel |
| --- | --- |
| Steigung | Ausgleichsgerade in kg pro Monat (365,25 ÷ 12 Tage). Nach jeder Pause beginnt ein Stück mit eigenem Startwert, die Steigung bleibt gemeinsam. |
| Anlauf | 7 Tage nach dem Start und nach jeder Pause zählen nicht. |
| Bereich | Wert ± 1,645 × Standardfehler × 2. Die Verdopplung berücksichtigt, dass benachbarte Tage zusammenhängen. |
| Mindestmenge | 21 zählende Tage, davon mindestens die Hälfte gewogen |
| Richtung | letzte 56 Tage. „Steigt“ oder „sinkt“ nur, wenn der ganze Bereich dafür spricht. „Hält“ nur, wenn er ganz innerhalb von ± 0,9 kg liegt. |
| Vergleich | 56 Tage vor dem Start, frühestens 7 Tage nach dem Start des vorigen Versuchs |
| Urteil | Unterschied der Steigungen. Bereich ganz unter 0: „wirkt“. Untere Grenze über −0,9 kg: „wirkt nicht“. Sonst „nicht erkennbar“. |
| Unruhiger Start | Kein Urteil, wenn das Gewicht im Vergleichszeitraum um mindestens 0,5 kg pro Monat gestiegen oder gesunken ist oder das Mittel der letzten 7 Tage um mindestens 0,8 kg vom Mittel der Tage davor abweicht. Beides auf 0,1 kg gerundet. Die Steigung gilt mit und ohne Pausentage, die größere zählt. |
| Umsetzung | Häkchen ÷ zählende Tage. Offene Tage zählen als nicht geschafft, heute erst nach dem Tippen. Unter 70 % gibt es kein Urteil. Beim Wochenziel zählen volle Blöcke ohne Pausentage. Zählt noch kein Tag und kein Block, sagt die Auswertung das statt „zu selten umgesetzt“. |

Vier Wochen reichen fürs Gewicht fast nie, acht für ein grobes Urteil. Der
Vergleich zeigt nur, was sich gleichzeitig geändert hat, nicht die Ursache.

#### Warum es bei unruhigem Start kein Urteil gibt

Endet ein Anstieg von allein, sieht der flachere Verlauf danach wie ein Erfolg
aus, auch wenn der Versuch nichts bewirkt. Die Grenzen stammen aus erfundenen
Verläufen: je 600 Durchläufe, 56 Tage davor und 56 Tage nutzloser Versuch,
Tagesschwankung mit Nachwirkung (0,6), Streuung 0,34 kg plus 0,4 kg je Messung, an 88 % der
Tage gewogen. Anteil „wirkt“:

| Verlauf | ohne Regel | nur 0,5 kg pro Monat | beide Grenzen |
| --- | --- | --- | --- |
| Anstieg 0,5 kg pro Monat, endet beim Start | 22 % | 3 % | 3 % |
| Anstieg 1 kg pro Monat, endet beim Start | 73 % | 0 % | 0 % |
| Anstieg 3 kg pro Monat, endet beim Start | 100 % | 0 % | 0 % |
| 2 kg in den letzten 14 Tagen, geht langsam zurück | 91 % | 16 % | 1 % |
| 3 kg in den letzten 7 Tagen, geht langsam zurück | 96 % | 42 % | 5 % |
| 2 kg in den letzten 7 Tagen, geht langsam zurück | 73 % | 46 % | 21 % |

Mit einer Grenze von 0,6 statt 0,5 kg pro Monat (ohne die Grenze für die letzte Woche)
blieben beim Anstieg um 0,5 kg 6 % falsche Erfolge, mit 0,9 kg 18 %. Bei ruhigem Gewicht verhindert die Regel in etwa 6 % der Fälle ein
Urteil, eine echte Wirkung von 0,9 kg pro Monat erkennt die Seite fast gleich oft
(59 statt 62 %). Kurze Anstiege, die danach zurückgehen, erkennt sie nicht
immer. Schwankt das Gewicht weniger als hier angenommen, führen auch leichte
Anstiege unter 0,5 kg pro Monat häufiger zu „wirkt“. `tests/test_health_trend.py` rechnet die Tabelle nach.

#### Tabellen und Sicherung

Die Migration `0002_experiments` legt nur neue Tabellen an:
`health_site_experiment`, `health_site_checkin`, `health_site_break` und
`health_site_weightlimit`. `0003_experiment_steps` ergänzt die leere Spalte
`steps` für das Schrittziel, `0004_experiment_strength` die leere Spalte
`strength` für „Nur Krafttraining“. Die Tabellen liegen in derselben SQLite-Datei wie die Konten
und gehen mit deren Sicherung als ganze Datei mit. Die Datei enthält damit
auch Haltegewicht, Häkchen und eigene Texte. Messwerte und Urteile speichert
sie nicht. Ein älterer Stand der Seite ignoriert Tabellen und Spalten.

## Synthetische Vorschau

`uv run pytest tests/test_health_site.py tests/test_health_daily.py tests/test_health_experiments.py tests/test_health_trend.py`
prüft ausschließlich Testdaten.
`uv run python scripts/health_preview.py /tmp/health-preview` erzeugt
HTML-Ansichten aller Seiten und Zustände der Versuche über den lokalen Django-Testclient mit In-Memory-Konto und
zwölf Jahren erfundener Daten. Kein Server und kein Influx-Zugriff nötig.
Für Aufnahmen auf einem Rechner mit installiertem Playwright-Chromium
außerhalb der Sandbox aus dem Graphyard-Checkout ausführen:

```sh
heavy-slot --dir ~/.cache/heavy-slot/gui --slots 1 --max-load 0 -- heavy-slot -- uv run --with playwright python scripts/health_preview.py /tmp/health-preview --screenshots
```

Der Browser erhält ausschließlich die gerenderten Testseiten. Das Skript
prüft Seitenbreite, Hinweise und die Höhe der Knöpfe und schreibt PNGs für
320, 390, 768 und 1280 Pixel, bei den Versuchen zusätzlich mit allen
aufgeklappten Bereichen (`-offen.png`). Bei Live-Prüfungen nur Schema und Anzahlen
abfragen. Die Sichtprüfung mit eigenen Daten übernimmt der Kontoinhaber.
