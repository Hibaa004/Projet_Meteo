import boto3                          # SDK AWS — connexion à MinIO (compatible S3)
import json                           # Parsing des fichiers JSON
import pandas as pd                   # Vérification des données avec DataFrame
from datetime import datetime, timezone  # Gestion des dates (non utilisé ici mais bonne pratique)

# ─── Connexion MinIO ─────────────────────────────────────────────────
# Client S3 pointant vers MinIO local — même configuration que silver/gold
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",   # MinIO local
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
    region_name="us-east-1"
)

# Liste globale qui accumule tous les tests échoués
# Utilisée à la fin pour afficher le rapport de qualité
errors = []


# ─── Fonction utilitaire de test ─────────────────────────────────────
# Centralise l'affichage et l'enregistrement des résultats de tests
# name      : identifiant unique du test (ex: "Bronze_FileCount")
# condition : expression booléenne — True = PASS, False = FAIL
# message   : message descriptif du résultat affiché dans la console
def check(name, condition, message):
    status = "✅ PASS" if condition else "❌ FAIL"
    print(f"  [{status}] {name}: {message}")
    if not condition:
        # On n'ajoute à la liste d'erreurs que les tests échoués
        errors.append(f"{name}: {message}")


# ─── Tests Bronze ────────────────────────────────────────────────────
# Vérifie l'intégrité du Bronze Layer :
# - Les fichiers existent
# - Chaque fichier contient les champs obligatoires de l'API
# - Les 4 villes attendues sont présentes
def test_bronze():
    print("\n── TESTS BRONZE ──────────────────────────────")

    # Lister tous les fichiers JSON dans bronze/weather_raw/
    resp  = s3.list_objects_v2(Bucket="bronze", Prefix="weather_raw/")
    files = [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".json")]

    # TEST 1 : Vérifier qu'il existe au moins 1 fichier JSON dans Bronze
    # Si vide, le pipeline d'ingestion n8n n'a pas fonctionné
    check("Bronze_FileCount", len(files) > 0,
          f"{len(files)} fichiers trouvés (attendu > 0)")

    cities_found = set()   # Ensemble des villes trouvées dans les fichiers

    for key in files:
        # Télécharger et parser chaque fichier JSON brut
        raw = json.loads(s3.get_object(Bucket="bronze", Key=key)["Body"].read())

        # TEST 2 : Vérifier que le champ temperature est présent
        # "main" et "main.temp" sont des champs critiques de l'API OpenWeatherMap
        # key[-20:] = affiche les 20 derniers caractères du chemin pour identifier le fichier
        check(f"Bronze_HasTemp_{key[-20:]}",
              "main" in raw and "temp" in raw["main"],
              "Champ temp présent")

        # TEST 3 : Vérifier que le nom de la ville est présent
        # Champ "name" = identifiant de la ville dans la réponse API
        check(f"Bronze_HasName_{key[-20:]}",
              "name" in raw,
              "Champ name présent")

        # Collecter la ville trouvée dans ce fichier
        cities_found.add(raw.get("name", "?"))

    # TEST 4 : Vérifier que les 4 villes du projet sont présentes
    # issubset() vérifie que toutes les villes attendues sont dans cities_found
    expected = {"Marrakech", "Tanger", "Dakhla", "Essaouira"}
    check("Bronze_AllCities",
          expected.issubset(cities_found),
          f"Villes trouvées : {cities_found}")


# ─── Tests Silver ────────────────────────────────────────────────────
# Vérifie la qualité des données transformées dans Silver :
# - Pas de valeurs nulles sur les champs critiques
# - Valeurs dans des plages cohérentes
# - Colonnes de traçabilité présentes (timestamps)
def test_silver():
    print("\n── TESTS SILVER ──────────────────────────────")

    # Lister tous les fichiers JSON dans silver/weather_clean/
    resp  = s3.list_objects_v2(Bucket="silver", Prefix="weather_clean/")
    files = [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".json")]

    # TEST 1 : Vérifier qu'il existe des fichiers Silver
    # Si vide, le script silver_transform.py n'a pas tourné
    check("Silver_FileCount", len(files) > 0,
          f"{len(files)} fichiers Silver trouvés")

    # Charger tous les enregistrements Silver dans un seul DataFrame
    all_records = []
    for key in files:
        records = json.loads(s3.get_object(Bucket="silver", Key=key)["Body"].read())
        all_records.extend(records)   # Fusionner toutes les listes en une seule

    df = pd.DataFrame(all_records)

    # TEST 2 : Vérifier l'absence de valeurs nulles sur les colonnes critiques
    # .isnull().sum().sum() = total des NaN dans tout le sous-DataFrame
    # Si == 0, aucune valeur manquante → données complètes
    check("Silver_NoCriticalNulls",
          df[["city", "temp_celsius", "humidity_pct"]].isnull().sum().sum() == 0,
          "Pas de valeurs nulles critiques")

    # TEST 3 : Vérifier que les températures sont dans une plage réaliste
    # between(-20, 60) retourne True pour chaque ligne dans la plage
    # .all() vérifie que TOUTES les lignes respectent la condition
    check("Silver_TempRange",
          df["temp_celsius"].between(-20, 60).all(),
          f"Températures dans [-20, 60] : min={df['temp_celsius'].min()}, max={df['temp_celsius'].max()}")

    # TEST 4 : Vérifier que l'humidité est un pourcentage valide (0 à 100)
    check("Silver_HumidityRange",
          df["humidity_pct"].between(0, 100).all(),
          "Humidité dans [0, 100]")

    # TEST 5 : Vérifier la présence de event_timestamp
    # Cette colonne est ajoutée par silver_transform.py
    # Elle trace QUAND l'observation météo a eu lieu
    check("Silver_HasEventTimestamp",
          "event_timestamp" in df.columns,
          "Colonne event_timestamp présente")

    # TEST 6 : Vérifier la présence de ingestion_timestamp
    # Trace QUAND les données ont été ingérées dans notre pipeline
    check("Silver_HasIngestionTimestamp",
          "ingestion_timestamp" in df.columns,
          "Colonne ingestion_timestamp présente")


# ─── Tests Gold ──────────────────────────────────────────────────────
# Vérifie l'intégrité du Gold Layer :
# - Les KPI sont présents et valides
# - Le classement est correct
# - Une seule ville est identifiée comme meilleure
def test_gold():
    print("\n── TESTS GOLD ────────────────────────────────")

    # Lister tous les fichiers JSON dans gold/weather_analytics/
    resp  = s3.list_objects_v2(Bucket="gold", Prefix="weather_analytics/")
    files = [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".json")]

    # TEST 1 : Vérifier qu'il existe des fichiers Gold
    # Si vide, gold_transform.py n'a pas tourné
    check("Gold_FileCount", len(files) > 0,
          f"{len(files)} fichiers Gold trouvés")

    # Charger le premier fichier Gold (analytics du jour)
    # files[0] = fichier le plus récent dans la liste
    records = json.loads(s3.get_object(Bucket="gold", Key=files[0])["Body"].read())
    df = pd.DataFrame(records)

    # TEST 2 : Vérifier la présence de la colonne avg_score (KPI principal)
    # Calculé par compute_weather_score() dans gold_transform.py
    check("Gold_HasScore",
          "avg_score" in df.columns,
          "Colonne avg_score présente")

    # TEST 3 : Vérifier la présence de la colonne rank (classement des villes)
    check("Gold_HasRank",
          "rank" in df.columns,
          "Colonne rank présente")

    # TEST 4 : Vérifier la présence du flag is_best_city
    # Booléen True uniquement pour la ville avec le meilleur score
    check("Gold_HasBestCity",
          "is_best_city" in df.columns,
          "Colonne is_best_city présente")

    # TEST 5 : Vérifier que tous les scores sont dans la plage [0, 100]
    # Un score < 0 ou > 100 indiquerait un bug dans la formule de calcul
    check("Gold_ScoreRange",
          df["avg_score"].between(0, 100).all(),
          f"Scores dans [0, 100] : min={df['avg_score'].min()}, max={df['avg_score'].max()}")

    # TEST 6 : Vérifier qu'exactement 1 ville a is_best_city = True
    # .sum() sur une colonne booléenne = nombre de True
    # Si 0 → aucune meilleure ville définie | Si > 1 → erreur de logique
    check("Gold_OneBestCity",
          df["is_best_city"].sum() == 1,
          f"{df['is_best_city'].sum()} meilleure ville identifiée (attendu: 1)")


# ─── Rapport final ───────────────────────────────────────────────────
# Fonction principale qui lance tous les tests dans l'ordre
# Bronze → Silver → Gold et affiche un rapport de synthèse
def run_quality_checks():
    print("=" * 55)
    print("  QUALITY CHECKS — Démarrage")
    print("=" * 55)

    # Lancement des tests couche par couche
    test_bronze()   # Tests de la couche Bronze (données brutes)
    test_silver()   # Tests de la couche Silver (données transformées)
    test_gold()     # Tests de la couche Gold (KPI et classement)

    # ── Rapport de synthèse ──────────────────────────────────────────
    print("\n" + "=" * 55)
    if errors:
        # Au moins un test a échoué — afficher la liste des problèmes
        print(f"  ❌ {len(errors)} test(s) échoué(s) :")
        for e in errors:
            print(f"     - {e}")   # Chaque erreur = nom du test + message
    else:
        # Tous les tests ont passé → données fiables à tous les niveaux
        print("  ✅ Tous les tests sont passés avec succès !")
    print("=" * 55)


# Point d'entrée du script
# Exécuté directement en ligne de commande : python quality_checks.py
# Ou appelé par le DAG Airflow comme tâche "quality_checks"
if __name__ == "__main__":
    run_quality_checks()