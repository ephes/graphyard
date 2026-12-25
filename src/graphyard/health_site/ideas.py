"""Templates for experiments: what to do, why it may help and how sure that is.

The numbers come from the linked sources. Do not change one without the other.
"""

from typing import Any

S3 = "https://register.awmf.org/assets/guidelines/050-001l_S3_Praevention-Therapie-Adipositas_2024-10.pdf"

IDEAS: dict[str, dict[str, Any]] = {
    "eiweiss": {
        "title": "Eiweiß und Gemüse zuerst",
        "what": "Bei jeder Hauptmahlzeit zuerst Eiweiß und Gemüse, dann den Rest.",
        "why": "Eiweiß und Gemüse machen mit weniger Kalorien satt. Die Reihenfolge ist nur eine Merkhilfe, damit genug davon auf dem Teller landet.",
        "expect": "Wenig, aber messbar: Nach einer Abnahme nahmen Menschen mit mehr Eiweiß in 26 Wochen 0,9 kg weniger zu als andere (773 Menschen). Über drei Jahre war kein Unterschied mehr zu sehen (2.326 Menschen).",
        "sure": "Mittel für die ersten Monate, niedrig auf Dauer. Bei einer Nierenerkrankung vorher in der Praxis fragen.",
        "sources": [
            ("DiOGenes, 2010", "https://doi.org/10.1056/nejmoa1007137"),
            ("PREVIEW, 2020", "https://doi.org/10.1111/dom.14219"),
        ],
    },
    "mahlzeit": {
        "title": "Eine feste Mahlzeit",
        "what": "Mittags immer eines von drei leichten Essen, die vorher feststehen.",
        "why": "Du musst mittags nicht mehr entscheiden, und die Menge steht vorher fest.",
        "expect": "Bei Ersatzmahlzeiten waren es nach einem Jahr im Schnitt 1,4 kg mehr Abnahme als mit üblicher Diät (23 Studien, 7.884 Menschen). Mit fertig portionierten Mittag- und Abendessen nahmen Menschen in zwölf Wochen rund 8 % ab, mit selbst gewählten 6 % (183 Menschen). Dass drei selbst ausgesuchte Essen genauso gut wirken, ist plausibel, aber nicht geprüft.",
        "sure": "Mittel für Ersatzmahlzeiten und fertige Portionen, niedrig für selbst gemachte.",
        "sources": [
            ("S3-Leitlinie, 2024, S. 147", S3),
            ("Obesity, 2016", "https://doi.org/10.1002/oby.21481"),
        ],
    },
    "schritte": {
        "title": "Mehr Schritte",
        "what": "Nach dem Mittag- und Abendessen je 15 Minuten gehen.",
        "steps": 8000,
        "why": "Gehen verbraucht Energie, unterbricht langes Sitzen und braucht keine Vorbereitung.",
        "expect": "Wer Schritte zählt, geht im Schnitt etwa 1.800 Schritte mehr am Tag und wiegt rund 1 kg weniger. Beim Halten half mehr Bewegung im Alltag in zwei Studien etwa so gut wie ein Sportprogramm.",
        "sure": "Mittel dafür, dass Zählen zu mehr Schritten führt. Niedrig bis mittel für das Gewicht.",
        "note": "Eine bestimmte Schrittzahl ist nicht belegt. Unser Vorschlag: dein jetziges Mittel plus 2.000. Dein Mittel steht unter „Alltag“, das Schrittziel im Formular kannst du ändern.",
        "sources": [
            (
                "Lancet Digital Health, 2022",
                "https://doi.org/10.1016/s2589-7500(22)00111-x",
            ),
            ("S3-Leitlinie, 2024, S. 203", S3),
        ],
    },
    "alkohol": {
        "title": "Kein Alkohol",
        "what": "Keinen Alkohol trinken.",
        "why": "Alkohol hat selbst viele Kalorien, und man isst dazu oft mehr.",
        "expect": "Pro Anlass kamen im Schnitt rund 250 kcal dazu, Getränk und Essen zusammen (22 Studien, 701 meist jüngere Menschen). In einem Abnehmprogramm für Menschen mit Typ-2-Diabetes nahmen die, die vier Jahre lang nichts tranken, 1,6 Prozentpunkte mehr ab. Das ist nur ein Zusammenhang. Trinkst du selten, bringt der Versuch wenig.",
        "sure": "Mittel für die zusätzlichen Kalorien, niedrig für das Gewicht.",
        "note": "Wer täglich viel trinkt, sollte nicht plötzlich allein aufhören, sondern vorher in der Praxis fragen (siehe gesund.bund.de).",
        "sources": [
            (
                "British Journal of Nutrition, 2019",
                "https://doi.org/10.1017/s0007114518003677",
            ),
            ("Obesity, 2018", "https://doi.org/10.1002/oby.22316"),
            ("gesund.bund.de", "https://gesund.bund.de/alkohol"),
        ],
    },
    "schlaf": {
        "title": "Mehr Schlaf",
        "what": "Zu einer festen Zeit Bildschirme aus und eine Stunde früher ins Bett.",
        "why": "Wer zu kurz schläft, isst oft mehr.",
        "expect": "Menschen, die sonst weniger als 6½ Stunden schliefen, schliefen im Versuch gut eine Stunde länger und aßen 270 kcal weniger am Tag. Das wurde zwei Wochen lang geprüft (80 Menschen zwischen 21 und 40). Schläfst du schon genug, ist kein Vorteil zu erwarten.",
        "sure": "Niedrig für das Gewicht, weil lange Studien fehlen. Kurzschläfer nahmen nach einer Diät mehr zu als andere, aber auch das ist nur ein Zusammenhang.",
        "sources": [
            (
                "JAMA Internal Medicine, 2022",
                "https://doi.org/10.1001/jamainternmed.2021.8098",
            ),
            ("Sleep, 2023", "https://doi.org/10.1093/sleep/zsac295"),
        ],
    },
    "einkauf": {
        "title": "Weniger Fertiges im Haus",
        "what": "Mit Liste einkaufen. Süßes und Snacks nur in kleinen Packungen, nichts offen stehen lassen.",
        "why": "Aus großen Packungen und von stark verarbeitetem Essen isst man oft mehr. Und was nicht im Haus ist, isst du abends nicht nebenbei.",
        "expect": "Durchgehend kleinere Portionen und Packungen könnten 144 bis 228 kcal am Tag sparen, geschätzt aus kurzen Studien. In einem Labor aßen 20 Menschen mit stark verarbeitetem Essen rund 500 kcal mehr am Tag als mit frischem, jeweils zwei Wochen lang.",
        "sure": "Mittel dafür, dass man weniger isst. Niedrig für das Gewicht auf Dauer.",
        "sources": [
            ("Cochrane, 2015", "https://doi.org/10.1002/14651858.cd011045.pub2"),
            ("Cell Metabolism, 2019", "https://doi.org/10.1016/j.cmet.2019.05.008"),
        ],
    },
    "essensfenster": {
        "title": "Festes Essensfenster",
        "what": "Nur in einem festen Zeitraum am Tag essen. Bei Vorerkrankungen vorher ärztlich klären.",
        "why": "Manche essen weniger, wenn die Zeit dafür begrenzt ist. Und die Regel ist einfach.",
        "expect": "Im Schnitt keinen Vorteil: Intervallfasten brachte beim Gewicht praktisch dasselbe wie übliche Ernährungsberatung (22 Studien, 1.995 Menschen). Nimm es nur, wenn dir die Regel leichtfällt.",
        "sure": "Mittel dafür, dass es nicht besser ist als andere Wege. Bei Vorerkrankungen, in der Schwangerschaft oder nach einer Essstörung vorher ärztlich klären.",
        "sources": [
            ("Cochrane, 2026", "https://doi.org/10.1002/14651858.cd015610.pub2"),
        ],
    },
    "training": {
        "title": "Dreimal Training pro Woche",
        "what": "Drei Einheiten pro Woche, die Sportart ist egal.",
        "weekly": 3,
        "why": "Training verbraucht Energie und erhält Muskeln. Es ist auch ohne jede Wirkung auf der Waage gut für Herz und Kreislauf.",
        "expect": "Nach einer Abnahme nahmen Menschen mit Training in 3 bis 12 Monaten 2,8 kg weniger zu als ohne (11 Studien, 568 Menschen). Auch zum Abnehmen bringt Training allein im Schnitt nur 1,5 bis 3,5 kg. Zu viel Essen gleicht es also selten aus.",
        "sure": "Mittel. Eine Übersicht von 2021 fand beim Halten noch keinen gesicherten Vorteil.",
        "note": "Trainierst du schon so oft, ist das dein Ausgangspunkt und kein neuer Versuch. Eine Zunahme beweist dann nicht, dass Training nichts bringt. Ohne Training wäre sie wahrscheinlich größer.",
        "sources": [
            ("Scientific Reports, 2026", "https://doi.org/10.1038/s41598-026-57804-8"),
            ("Obesity Reviews, 2021", "https://doi.org/10.1111/obr.13256"),
        ],
    },
    "kraft": {
        "title": "Zweimal Kraft",
        "what": "Zwei kurze Einheiten Kraft pro Woche, je 20 bis 30 Minuten.",
        "weekly": 2,
        "strength": True,
        "why": "Krafttraining erhält Muskeln, vor allem beim Abnehmen.",
        "expect": "Auf der Waage wenig. In Diäten blieben mit Krafttraining 0,8 kg mehr fettfreie Masse erhalten. Ein Jahr nach einer Abnahme hatten Menschen mit Kraft 3,9 kg zugenommen, ohne Training 6,4 kg (97 Menschen in drei Gruppen).",
        "sure": "Mittel für die Muskeln, niedrig für das Gewicht.",
        "note": "Mit „Nur Krafttraining“ zählt alles, was in Apple Health als Krafttraining steht.",
        "sources": [
            ("Obesity Reviews, 2021", "https://doi.org/10.1111/obr.13256"),
            ("S3-Leitlinie, 2024, S. 202 und 203", S3),
        ],
    },
    "paket": {
        "title": "Paket",
        "what": "Mittags ein festes leichtes Essen, sonst zuerst Eiweiß und Gemüse, dazu zweimal pro Woche Kraft.",
        "why": "Essen und Bewegung zusammen bringen mehr als eines allein.",
        "expect": "Programme aus Essen und Bewegung verhinderten nach einer Abnahme in einem Jahr 1,6 kg Zunahme (2.949 Menschen). Nach zweieinhalb Jahren war der Unterschied nicht mehr gesichert. Welcher Teil des Pakets wie viel beiträgt, siehst du nicht.",
        "sure": "Mittel.",
        "note": "Hake einen Tag ab, wenn das Essen gepasst hat und du mit der Kraft im Plan liegst.",
        "sources": [
            ("BMJ, 2014", "https://doi.org/10.1136/bmj.g2646"),
            ("S3-Leitlinie, 2024, S. 137 und 199", S3),
        ],
    },
}


def explained(experiment) -> dict[str, Any] | None:
    """The template an experiment still follows, by its name or its wording.

    Nothing is stored. Someone who rewrites both does something else.
    """
    return next(
        (
            idea
            for idea in IDEAS.values()
            if experiment.title == idea["title"] or experiment.what == idea["what"]
        ),
        None,
    )
