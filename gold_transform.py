import boto3                          # SDK AWS — connexion à MinIO (compatible protocole S3)
import json                           # Parsing des fichiers JSON
import pandas as pd                   # Manipulation et agrégation des données
from datetime import datetime, timezone  # Gestion des dates/heures avec fuseau UTC
from io import BytesIO                # Écriture en mémoire pour upload sans fichier temporaire

# ─── Connexion MinIO ─────────────────────────────────────────────────
# Client S3 pointant vers MinIO local
# MinIO émule l'API Amazon S3, boto3 fonctionne donc sans modification
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",   # MinIO tourne localement sur ce port
    aws_access_key_id="minioadmin",          # Identifiant MinIO
    aws_secret_access_key="minioadmin",      # Mot de passe MinIO
    region_name="us-east-1"                  # Région fictive (exigée par boto3)
)

SILVER_BUCKET = "silver"   # Source : données transformées (Silver Layer)
GOLD_BUCKET   = "gold"     # Destination : données enrichies avec KPI (Gold Layer)


# ─── Lire tous les fichiers Silver ──────────────────────────────────
# Scanne le bucket Silver, lit tous les fichiers JSON
# et les fusionne dans un seul DataFrame pandas
def read_silver_data():
    # Lister tous les objets du dossier weather_clean/ dans Silver
    response = s3.list_objects_v2(Bucket=SILVER_BUCKET, Prefix="weather_clean/")
    all_records = []

    # Si le bucket est vide ou le dossier inexistant, on arrête
    if "Contents" not in response:
        print("[WARN] Aucun fichier Silver trouvé.")
        return pd.DataFrame()   # Retourne un DataFrame vide pour signaler l'absence de données

    for obj in response["Contents"]:
        key = obj["Key"]
        if not key.endswith(".json"):
            continue   # On ignore les éventuels fichiers non-JSON

        # Télécharger et parser chaque fichier JSON depuis MinIO
        raw     = s3.get_object(Bucket=SILVER_BUCKET, Key=key)
        content = raw["Body"].read().decode("utf-8")
        records = json.loads(content)        # JSON → liste de dictionnaires Python
        all_records.extend(records)          # Ajout à la liste globale

    # Fusion de tous les enregistrements en un seul DataFrame
    df = pd.DataFrame(all_records)
    print(f"[INFO] {len(df)} enregistrements Silver chargés")
    return df


# ─── Calculer le score météo ─────────────────────────────────────────
# Fonction appliquée ligne par ligne (via df.apply)
# Calcule un score de qualité météo sur 100 points
# selon 5 critères pondérés pour aider à choisir une destination weekend
def compute_weather_score(row):
    score = 0

    # ── 1. Température (30 pts) ──────────────────────────────────────
    # Plage idéale : 18-28°C — plus on est proche de 23°C, plus le score est élevé
    # Ex: temp=23 → +30pts | temp=18 ou 28 → +25pts | temp=15 → +15pts
    temp = row["temp_celsius"]
    if 18 <= temp <= 28:
        score += 30 - abs(temp - 23)   # Score dégressif selon l'écart à l'optimum (23°C)
    elif 10 <= temp < 18 or 28 < temp <= 35:
        score += 15                     # Température acceptable mais pas idéale
    else:
        score += 0                      # Trop froid (<10°C) ou trop chaud (>35°C)

    # ── 2. Humidité (20 pts) ────────────────────────────────────────
    # Moins d'humidité = meilleure sensation de confort
    humidity = row["humidity_pct"]
    if humidity <= 40:    score += 20   # Air sec et agréable → score maximal
    elif humidity <= 60:  score += 15   # Humidité modérée, encore confortable
    elif humidity <= 75:  score += 8    # Un peu lourd, moins agréable
    else:                 score += 0    # Très humide (> 75%) → inconfortable

    # ── 3. Pluie (20 pts) ───────────────────────────────────────────
    # Aucune pluie = idéal pour un weekend
    rain = row.get("rain_1h_mm", 0)    # Précipitations sur 1h en mm (0 si absent)
    if rain == 0:    score += 20        # Pas de pluie → parfait
    elif rain < 1:   score += 10        # Légère bruine, acceptable
    elif rain < 3:   score += 5         # Pluie modérée, gênante
    else:            score += 0         # Pluie forte (>= 3mm) → weekend compromis

    # ── 4. Vent (15 pts) ────────────────────────────────────────────
    # Vent idéal : légère brise entre 2 et 8 m/s
    # Calme total (< 2) ou vent fort (> 12) = moins confortable
    wind = row["wind_speed_ms"]
    if 2 <= wind <= 8:              score += 15   # Brise agréable → idéal
    elif wind < 2 or 8 < wind <= 12: score += 8   # Trop calme ou un peu fort
    else:                            score += 0   # Vent très fort (> 12 m/s) → désagréable

    # ── 5. Nuages (15 pts) ──────────────────────────────────────────
    # Moins de nuages = plus de soleil = meilleur weekend
    clouds = row.get("clouds_pct", 0)   # Couverture nuageuse en % (0 si absent)
    if clouds <= 20:    score += 15      # Ciel dégagé → excellent
    elif clouds <= 50:  score += 10      # Partiellement nuageux, correct
    elif clouds <= 75:  score += 5       # Majoritairement nuageux
    else:               score += 0       # Ciel couvert (> 75%) → peu agréable

    return round(score, 2)   # Arrondi à 2 décimales pour la lisibilité


# ─── Créer le Gold Layer ─────────────────────────────────────────────
# Enrichit les données Silver avec des KPI métier :
# score météo, classement des villes, recommandation
# Retourne un DataFrame agrégé — une ligne par ville
def create_gold_layer(df):

    # Étape 1 : Calcul du score météo pour chaque observation
    # axis=1 = appliquer la fonction ligne par ligne (et non colonne par colonne)
    df["weather_score"] = df.apply(compute_weather_score, axis=1)

    # Étape 2 : Agrégation par ville
    # On regroupe toutes les observations d'une même ville
    # et on calcule des moyennes pour obtenir un profil météo représentatif
    agg = df.groupby("city").agg(
        avg_temp        =("temp_celsius",  "mean"),   # Température moyenne
        avg_humidity    =("humidity_pct",  "mean"),   # Humidité moyenne
        avg_wind        =("wind_speed_ms", "mean"),   # Vent moyen
        avg_rain        =("rain_1h_mm",    "mean"),   # Pluie moyenne sur 1h
        avg_clouds      =("clouds_pct",    "mean"),   # Nuages moyens
        avg_score       =("weather_score", "mean"),   # Score météo moyen → KPI principal
        nb_observations =("city",          "count"),  # Nombre d'observations disponibles
        latitude        =("latitude",      "first"),  # Coordonnées géo (identiques pour une ville)
        longitude       =("longitude",     "first"),
    ).reset_index()   # reset_index() : transforme "city" de l'index en colonne normale

    # Étape 3 : Arrondir les colonnes numériques à 2 décimales
    for col in ["avg_temp", "avg_humidity", "avg_wind", "avg_rain", "avg_score"]:
        agg[col] = agg[col].round(2)

    # Étape 4 : Classement des villes du meilleur au moins bon score
    agg = agg.sort_values("avg_score", ascending=False).reset_index(drop=True)
    agg["rank"]         = agg.index + 1          # Rang (1 = meilleure ville)
    agg["is_best_city"] = agg["rank"] == 1       # Booléen : True uniquement pour la 1ère ville
    agg["date"]         = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")   # Date du calcul

    # Étape 5 : Label de recommandation basé sur le score
    # Utilisé directement dans le dashboard Power BI
    agg["recommendation"] = agg["avg_score"].apply(
        lambda s: "Excellent"   if s >= 70 else
                  "Bon"         if s >= 50 else
                  "Moyen"       if s >= 30 else
                  "Déconseillé"
    )

    # Affichage du classement dans la console pour vérification
    print("\n" + "=" * 55)
    print("  CLASSEMENT DES VILLES")
    print("=" * 55)
    print(agg[["rank", "city", "avg_score", "recommendation", "is_best_city"]].to_string(index=False))
    print("=" * 55)

    return agg


# ─── Sauvegarder dans Gold ───────────────────────────────────────────
# Sérialise le DataFrame Gold en JSON et l'upload dans MinIO
# Organisation : gold/weather_analytics/date=YYYY-MM-DD/analytics.json
def save_to_gold(df):
    today = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")

    # Chemin du fichier dans le bucket Gold (1 fichier par jour)
    key     = f"weather_analytics/date={today}/analytics.json"

    # Conversion DataFrame → JSON (liste d'objets, un par ville)
    payload = df.to_json(orient="records", force_ascii=False, indent=2)

    # BytesIO permet d'uploader depuis la RAM sans écrire sur le disque
    buffer  = BytesIO(payload.encode("utf-8"))

    s3.put_object(
        Bucket=GOLD_BUCKET,
        Key=key,
        Body=buffer,
        ContentType="application/json"
    )
    print(f"[OK] Gold sauvegardé : gold/{key}")


# ─── Pipeline principal ──────────────────────────────────────────────
# Orchestre les 3 étapes du pipeline Gold :
# Silver (données propres) → Enrichissement → Gold (KPI + classement)
def run_gold_pipeline():
    print("=" * 55)
    print("  PIPELINE GOLD — Démarrage")
    print("=" * 55)

    # Étape 1 : Charger toutes les données Silver
    df = read_silver_data()
    if df.empty:
        return   # Rien à traiter → arrêt propre du pipeline

    # Étape 2 : Calculer les scores et créer le Gold Layer
    gold_df = create_gold_layer(df)

    # Étape 3 : Sauvegarder le résultat dans MinIO (Gold bucket)
    save_to_gold(gold_df)

    # Affichage de la meilleure destination pour validation rapide
    best = gold_df[gold_df["is_best_city"] == True].iloc[0]
    print(f"\n🏆 Meilleure destination ce weekend : {best['city']} (score: {best['avg_score']}/100)")


# Point d'entrée : exécuté uniquement si lancé directement
# Pas exécuté si importé depuis le DAG Airflow ou un autre script
if __name__ == "__main__":
    run_gold_pipeline()