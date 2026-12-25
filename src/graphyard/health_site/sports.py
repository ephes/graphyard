"""Display labels for HealthPush activities. Keep the export names as keys."""

_LABELS = {
    "Archery": "Bogenschießen",
    "Australian Football": "Australischer Football",
    "Boxing": "Boxen",
    "Climbing": "Klettern",
    "Cross Training": "Crosstraining",
    "Cycling": "Radfahren",
    "Dance": "Tanzen",
    "Dance Inspired Training": "Tanztraining",
    "Elliptical": "Crosstrainer",
    "Equestrian Sports": "Reitsport",
    "Fencing": "Fechten",
    "Fishing": "Angeln",
    "Functional Strength Training": "Funktionelles Krafttraining",
    "Gymnastics": "Turnen",
    "Hiking": "Wandern",
    "Hunting": "Jagen",
    "Martial Arts": "Kampfsport",
    "Mind and Body": "Körper und Geist",
    "Mixed Metabolic Cardio Training": "Gemischtes Stoffwechseltraining",
    "Paddle Sports": "Paddelsport",
    "Play": "Spielen",
    "Preparation and Recovery": "Vorbereitung und Erholung",
    "Rowing": "Rudern",
    "Running": "Laufen",
    "Sailing": "Segeln",
    "Skating Sports": "Skaten",
    "Snow Sports": "Schneesport",
    "Soccer": "Fußball",
    "Stair Climbing": "Treppensteigen",
    "Surfing Sports": "Surfen",
    "Swimming": "Schwimmen",
    "Table Tennis": "Tischtennis",
    "Track and Field": "Leichtathletik",
    "Strength Training": "Krafttraining (allgemein)",
    "Traditional Strength Training": "Krafttraining",
    "Walking": "Gehen",
    "Water Fitness": "Wassergymnastik",
    "Water Polo": "Wasserball",
    "Water Sports": "Wassersport",
    "Wrestling": "Ringen",
    "Core Training": "Rumpftraining",
    "Cross Country Skiing": "Skilanglauf",
    "Downhill Skiing": "Ski alpin",
    "Flexibility": "Beweglichkeit",
    "High Intensity Interval Training": "Hochintensives Intervalltraining",
    "Jump Rope": "Seilspringen",
    "Kickboxing": "Kickboxen",
    "Snowboarding": "Snowboarden",
    "Stairs": "Treppen",
    "Step Training": "Step-Training",
    "Wheelchair Walk Pace": "Rollstuhlfahren (Gehtempo)",
    "Wheelchair Run Pace": "Rollstuhlfahren (Lauftempo)",
    "Mixed Cardio": "Gemischtes Cardiotraining",
    "Hand Cycling": "Handbike",
    "Disc Sports": "Frisbeesport",
    "Fitness Gaming": "Fitnessspiele",
    "Cardio Dance": "Cardio-Tanzen",
    "Social Dance": "Gesellschaftstanz",
    "Cooldown": "Abwärmen",
    "Swim Bike Run": "Triathlon",
    "Transition": "Wechsel",
    "Underwater Diving": "Tauchen",
    "Other": "Sonstiges",
}


def sport_label(name: str) -> str:
    return _LABELS.get(name, name)


def is_strength(name: str) -> bool:
    """Exports use Apple's names, some of them translated."""
    return any(
        word in name.casefold() for word in ("strength training", "krafttraining")
    )
