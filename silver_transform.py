# SDK AWS — permet de communiquer avec MinIO (compatible S3)
import boto3
import json                           # Lecture et parsing des fichiers JSON
# Manipulation et nettoyage des données en DataFrame
import pandas as pd
# Gestion des dates et fuseaux horaires
from datetime import datetime, timezone
# Écriture en mémoire (pour uploader sans créer de fichier local)
from io import BytesIO

# ─── Connexion à MinIO ───────────────────────────────────────────────
# On crée un client S3 qui pointe vers MinIO local au lieu d'AWS
# MinIO est compatible avec le protocole S3, donc boto3 fonctionne parfaitement
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",   # URL de MinIO (local, pas AWS)
    aws_access_key_id="minioadmin",          # Login MinIO
    aws_secret_access_key="minioadmin",      # Mot de passe MinIO
    # Region factice (obligatoire pour boto3)
    region_name="us-east-1"
)

BRONZE_BUCKET = "bronze"    # Bucket source : données brutes
SILVER_BUCKET = "silver"    # Bucket destination : données transformées
PREFIX = "weather_raw/"     # Dossier dans le bucket Bronze à scanner


# ─── Lister tous les fichiers JSON dans Bronze ───────────────────────
# Cette fonction scanne le bucket Bronze et retourne la liste
# de tous les fichiers .json disponibles à transformer
def list_bronze_files():
    # list_objects_v2 retourne le contenu d'un bucket S3/MinIO
    response = s3.list_objects_v2(Bucket=BRONZE_BUCKET, Prefix=PREFIX)
    files = []
    # "Contents" n'existe que si le bucket contient des objets
    if "Contents" in response:
        for obj in response["Contents"]:
            # Chemin complet du fichier (ex: weather_raw/city=Marrakech/...)
            key = obj["Key"]
            if key.endswith(".json"):     # On filtre uniquement les fichiers JSON
                files.append(key)
    print(f"[INFO] {len(files)} fichiers trouvés dans Bronze")
    return files


# ─── Lire un fichier JSON depuis MinIO ──────────────────────────────
# Télécharge un fichier depuis MinIO et le parse en dictionnaire Python
def read_json_from_minio(bucket, key):
    response = s3.get_object(Bucket=bucket, Key=key)  # Télécharge le fichier
    # Lit le contenu en bytes puis décode en texte
    content = response["Body"].read().decode("utf-8")
    # Parse le texte JSON → dictionnaire Python
    return json.loads(content)


# ─── Transformer un objet JSON brut en ligne propre ─────────────────
# Prend un objet JSON brut de l'API OpenWeatherMap
# et extrait uniquement les champs utiles avec les bons types
def transform_record(raw, source_key):
    try:
        # --- Timestamps ---
        # raw["dt"] est le timestamp UNIX de l'observation (ex: 1745056800)
        # On le convertit en format ISO 8601 lisible : "2026-04-19T10:00:00+00:00"
        event_ts = datetime.fromtimestamp(
            raw["dt"], tz=timezone.utc).isoformat()

        # Timestamp d'ingestion = l'heure actuelle où on traite ce fichier
        # Permet de tracer QUAND la donnée a été ingérée dans notre système
        ingestion_ts = datetime.now(tz=timezone.utc).isoformat()

        # --- Construction de l'enregistrement propre ---
        # On extrait champ par champ avec le bon type de données
        record = {
            # Nom de la ville (str)
            "city":               raw.get("name", "unknown"),
            # Code pays (ex: "MA")
            "country":            raw.get("sys", {}).get("country", "unknown"),
            # Latitude (float)
            "latitude":           raw.get("coord", {}).get("lat", None),
            # Longitude (float)
            "longitude":          raw.get("coord", {}).get("lon", None),
            # Température actuelle (°C)
            "temp_celsius":       float(raw["main"]["temp"]),
            # Température min du jour
            "temp_min":           float(raw["main"]["temp_min"]),
            # Température max du jour
            "temp_max":           float(raw["main"]["temp_max"]),
            # Température ressentie
            "feels_like":         float(raw["main"]["feels_like"]),
            # Humidité en %
            "humidity_pct":       int(raw["main"]["humidity"]),
            # Pression atmosphérique (hPa)
            "pressure_hpa":       int(raw["main"]["pressure"]),
            # Vitesse du vent (m/s)
            "wind_speed_ms":      float(raw.get("wind", {}).get("speed", 0)),
            # Direction du vent (degrés)
            "wind_deg":           raw.get("wind", {}).get("deg", None),
            # Condition principale (Clear, Rain...)
            "weather_main":       raw["weather"][0]["main"],
            # Description détaillée
            "weather_description": raw["weather"][0]["description"],
            # Précipitations 1h (mm) — 0 si absent
            "rain_1h_mm":         raw.get("rain", {}).get("1h", 0.0),
            # Couverture nuageuse (%)
            "clouds_pct":         raw.get("clouds", {}).get("all", 0),
            "event_timestamp":    event_ts,       # Date/heure de l'observation météo
            # Date/heure de l'ingestion dans le pipeline
            "ingestion_timestamp": ingestion_ts,
            # Chemin du fichier Bronze source (traçabilité)
            "source_file":        source_key
        }
        return record

    except KeyError as e:
        # Si un champ obligatoire est absent, on log l'erreur et on ignore ce fichier
        print(f"[WARN] Champ manquant dans {source_key} : {e}")
        return None   # None = fichier ignoré dans la suite du pipeline


# ─── Nettoyer le DataFrame ───────────────────────────────────────────
# Applique des règles de qualité des données sur l'ensemble du DataFrame
# Cette étape garantit que seules des données valides passent en Silver
def clean_dataframe(df):
    # Règle 1 : Supprimer les lignes où les champs critiques sont NULL
    # Sans ville, température ou humidité, l'enregistrement est inutilisable
    df = df.dropna(subset=["city", "temp_celsius", "humidity_pct"])

    # Règle 2 : Remplacer les valeurs nulles numériques par 0
    # Ces champs sont optionnels dans l'API (ex: pas de pluie = champ absent)
    numeric_cols = ["rain_1h_mm", "wind_speed_ms", "clouds_pct"]
    df[numeric_cols] = df[numeric_cols].fillna(0.0)

    # Règle 3 : Vérifier que les valeurs sont dans des plages cohérentes
    # Température réaliste pour le Maroc
    df = df[df["temp_celsius"].between(-20, 60)]
    # Humidité en % : forcément 0-100
    df = df[df["humidity_pct"].between(0, 100)]
    # Vitesse du vent toujours positive
    df = df[df["wind_speed_ms"] >= 0]

    print(f"[INFO] DataFrame propre : {len(df)} lignes valides")
    return df


# ─── Sauvegarder en JSON dans Silver ────────────────────────────────
# Groupe les données par ville et sauvegarde un fichier JSON
# par ville dans le bucket Silver, organisé par date et heure
def save_to_silver(df):
    # Date et heure actuelles pour nommer les fichiers
    today = datetime.now(tz=timezone.utc).strftime(
        "%Y-%m-%d")  # ex: "2026-04-30"
    hour = datetime.now(tz=timezone.utc).strftime("%H")         # ex: "09"

    # On groupe les données par ville pour créer un fichier par ville
    for city, group in df.groupby("city"):
        # Construction du chemin selon la convention Silver :
        # silver/weather_clean/city=Marrakech/date=2026-04-30/clean_09h.json
        key = f"weather_clean/city={city}/date={today}/clean_{hour}h.json"

        # Conversion du DataFrame en JSON (liste d'objets)
        payload = group.to_json(orient="records", force_ascii=False, indent=2)

        # BytesIO permet d'uploader directement depuis la mémoire
        # sans créer de fichier temporaire sur le disque
        buffer = BytesIO(payload.encode("utf-8"))

        # Upload vers MinIO (bucket Silver)
        s3.put_object(
            Bucket=SILVER_BUCKET,
            Key=key,
            Body=buffer,
            ContentType="application/json"
        )
        print(f"[OK] Sauvegardé : silver/{key}")


# ─── Pipeline principal ──────────────────────────────────────────────
# Fonction principale qui orchestre tout le pipeline Silver :
# Bronze (JSON bruts) → Transformation → Nettoyage → Silver (JSON propres)
def run_silver_pipeline():
    print("=" * 55)
    print("  PIPELINE SILVER — Démarrage")
    print("=" * 55)

    # Étape 1 : Lister tous les fichiers JSON dans le Bronze Layer
    files = list_bronze_files()
    records = []

    # Étape 2 : Lire et transformer chaque fichier un par un
    for file_key in files:
        raw = read_json_from_minio(
            BRONZE_BUCKET, file_key)  # Lecture JSON brut
        record = transform_record(raw, file_key)              # Transformation
        # On ignore les fichiers qui ont retourné None (erreur)
        if record:
            records.append(record)

    # Vérification : si aucun enregistrement valide, on arrête
    if not records:
        print("[WARN] Aucune donnée à transformer.")
        return

    # Étape 3 : Créer le DataFrame et appliquer le nettoyage qualité
    df = pd.DataFrame(records)
    df_clean = clean_dataframe(df)

    # Étape 4 : Sauvegarder dans le Silver Layer de MinIO
    save_to_silver(df_clean)

    print("=" * 55)
    print(f"  PIPELINE SILVER — Terminé ({len(df_clean)} enregistrements)")
    print("=" * 55)


# Point d'entrée du script
# Ce bloc s'exécute uniquement si on lance le fichier directement
# (pas si on l'importe depuis un autre script, ex: Airflow DAG)
if __name__ == "__main__":
    run_silver_pipeline()
