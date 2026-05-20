# 🌤️ Pipeline de Données Météorologiques — Maroc

> **Projet Architecture des Données — 4IASDG2**
> Ingestion · Transformation · Enrichissement · Orchestration · Visualisation

---

## 👥 Équipe

| Rôle         | Nom                       |
| ------------ | ------------------------- |
| 👩‍💻 Étudiante | **Hiba KAAOUACH**         |
| 👩‍💻 Étudiante | **Oumaima BOUMAZOUED**    |
| 👨‍🏫 Encadrant | **Mr. Oussama EL GERARI** |
| 🏫 Filière   | 4IASDR3 — EMSI            |
| 📅 Année     | 2025 – 2026               |

---

## 🎯 Problématique

> **Quelle est la meilleure destination météorologique pour passer un weekend au Maroc parmi Marrakech, Tanger, Dakhla et Essaouira ?**

Ce projet construit un pipeline de données **end-to-end** pour collecter automatiquement des données météo, les transformer, calculer un score de qualité météo, et restituer le résultat dans un dashboard Power BI.

---

## 🏗️ Architecture Medallion

```
OpenWeatherMap API
        │
        ▼
   ┌─────────┐     n8n (toutes les heures)
   │ BRONZE  │  ←─────────────────────────
   │  Layer  │  Données brutes JSON
   └────┬────┘
        │  silver_transform.py
        ▼
   ┌─────────┐
   │ SILVER  │  Données nettoyées + typées + horodatées
   │  Layer  │
   └────┬────┘
        │  gold_transform.py
        ▼
   ┌─────────┐
   │  GOLD   │  KPI : score météo, classement, meilleure ville
   │  Layer  │
   └────┬────┘
        │
        ▼
   Power BI Dashboard
```

Chaque couche est stockée dans **MinIO** (stockage objet compatible S3) :

```
bronze/weather_raw/city={ville}/date={YYYY-MM-DD}/data_{HH}h.json
silver/weather_clean/city={ville}/date={YYYY-MM-DD}/clean_{HH}h.json
gold/weather_analytics/date={YYYY-MM-DD}/analytics.json
```

---

## 🛠️ Stack technique

| Outil                  | Rôle                                           | Port        |
| ---------------------- | ---------------------------------------------- | ----------- |
| **OpenWeatherMap API** | Source de données météo                        | —           |
| **n8n**                | Orchestration de l'ingestion (workflow visuel) | 5678        |
| **MinIO**              | Stockage objet S3 local (Data Lake)            | 9000 / 9001 |
| **Python + pandas**    | Transformation Silver & Gold                   | —           |
| **Apache Airflow**     | Orchestration du pipeline ETL                  | 8080        |
| **Power BI**           | Dashboard de visualisation                     | —           |
| **Docker**             | Conteneurisation de tous les services          | —           |

---

## 📁 Structure du projet

```
projet-meteo/
│
├── 📄 silver_transform.py      # Pipeline Bronze → Silver (nettoyage)
├── 📄 gold_transform.py        # Pipeline Silver → Gold (KPI + scoring)
├── 📄 quality_checks.py        # Tests qualité sur les 3 couches
├── 📄 export_for_powerbi.py    # Export CSV pour Power BI
│
├── 📁 dags/
│   └── weather_pipeline_dag.py # DAG Airflow (orchestration quotidienne)
│
├── 📄 gold_weather.csv         # Export Gold pour Power BI
└── 📄 README.md
```

---

## 🚀 Lancement du projet

### Prérequis

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installé
- Python 3.9+
- Compte [OpenWeatherMap](https://openweathermap.org) (clé API gratuite)

### 1️⃣ Lancer MinIO

```bash
docker run -d \
  --name minio \
  -p 9000:9000 \
  -p 9001:9001 \
  -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin \
  -v minio-data:/data \
  quay.io/minio/minio server /data --console-address ":9001"
```

Console MinIO accessible sur : http://localhost:9001
_(login : `minioadmin` / `minioadmin`)_

### 2️⃣ Créer les buckets

```bash
mc alias set local http://localhost:9000 minioadmin minioadmin
mc mb local/bronze
mc mb local/silver
mc mb local/gold
```

### 3️⃣ Lancer n8n

```bash
docker run -d \
  --name n8n \
  -p 5678:5678 \
  -v n8n-data:/home/node/.n8n \
  n8nio/n8n
```

Interface n8n : http://localhost:5678

### 4️⃣ Configurer le workflow n8n

Dans l'interface n8n, créer un workflow avec les nœuds suivants :

```
Schedule Trigger → Code JS → Loop Over Items → HTTP Request → S3 Upload
       ↑                                                           │
       └───────────────────────────────────────────────────────────┘
```

| Nœud                 | Configuration                                                                                 |
| -------------------- | --------------------------------------------------------------------------------------------- |
| **Schedule Trigger** | Toutes les heures                                                                             |
| **Code JS**          | Liste des 4 villes (Marrakech, Tanger, Dakhla, Essaouira)                                     |
| **HTTP Request**     | `https://api.openweathermap.org/data/2.5/weather?q={{ $json.city }}&appid=<CLE>&units=metric` |
| **S3 Upload**        | Endpoint: `http://host.docker.internal:9000`, Bucket: `bronze`, Force path style: ✅          |

### 5️⃣ Installer les dépendances Python

```bash
pip install boto3 pandas
```

### 6️⃣ Lancer les transformations

```bash
# Transformation Bronze → Silver
python silver_transform.py

# Enrichissement Silver → Gold
python gold_transform.py

# Tests qualité sur les 3 couches
python quality_checks.py
```

### 7️⃣ Lancer Airflow (orchestration automatique)

```bash
docker run -d \
  --name airflow \
  -p 8080:8080 \
  -v "$(pwd)/dags:/opt/airflow/dags" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  apache/airflow:2.8.0 standalone
```

Interface Airflow : http://localhost:8080

Le DAG `weather_pipeline` s'exécute **automatiquement chaque jour à 6h00** :

```
silver_transformation → gold_enrichissement → quality_checks
```

### 8️⃣ Power BI

```bash
# Exporter les données Gold en CSV
python export_for_powerbi.py
```

Importer `gold_weather.csv` dans Power BI Desktop et créer les visuels.

---

## 📊 Score météo — KPI

Le score est calculé sur **100 points** selon 5 critères :

| Critère        | Points max | Logique                       |
| -------------- | ---------- | ----------------------------- |
| 🌡️ Température | 30 pts     | Idéal 18–28°C, optimum à 23°C |
| 💧 Humidité    | 20 pts     | Max si ≤ 40%, nul si > 75%    |
| 🌧️ Pluie       | 20 pts     | Max si 0 mm, nul si ≥ 3 mm    |
| 💨 Vent        | 15 pts     | Idéal entre 2 et 8 m/s        |
| ☁️ Nuages      | 15 pts     | Max si ≤ 20% nuages           |

### Grille de recommandation

| Score | Label              |
| ----- | ------------------ |
| ≥ 70  | ✅ **Excellent**   |
| ≥ 50  | 👍 **Bon**         |
| ≥ 30  | ⚠️ **Moyen**       |
| < 30  | ❌ **Déconseillé** |

---

## ✅ Tests qualité

Le script `quality_checks.py` vérifie automatiquement les 3 couches :

**Bronze**

- Fichiers JSON présents dans le bucket
- Champs `main.temp` et `name` présents dans chaque fichier
- Les 4 villes sont représentées

**Silver**

- Aucune valeur nulle sur les colonnes critiques
- Températures dans `[-20, 60]°C`
- Humidité dans `[0, 100]%`
- Colonnes `event_timestamp` et `ingestion_timestamp` présentes

**Gold**

- Colonne `avg_score` présente et dans `[0, 100]`
- Colonnes `rank` et `is_best_city` présentes
- Exactement **1** meilleure ville identifiée

---

## 🗂️ Description des scripts

### `silver_transform.py`

Lit les fichiers JSON bruts du Bronze Layer, extrait les champs utiles, nettoie les données (valeurs nulles, plages incohérentes) et ajoute les timestamps `event_timestamp` et `ingestion_timestamp`. Sauvegarde en Silver.

### `gold_transform.py`

Lit les données Silver, calcule le score météo KPI pour chaque observation, agrège par ville (moyennes), classe les villes du meilleur au moins bon score, et sauvegarde le résultat en Gold avec les colonnes `rank`, `is_best_city` et `recommendation`.

### `quality_checks.py`

Lance une batterie de tests automatiques sur les 3 couches. Affiche un rapport `✅ PASS` / `❌ FAIL` et liste les erreurs détectées.

### `dags/weather_pipeline_dag.py`

DAG Airflow planifié à `0 6 * * *` (6h quotidien) qui enchaîne les 3 tâches Python : Silver → Gold → Quality Checks.

---

## 📈 Résultats

Exemple de classement obtenu :

| Rang | Ville         | Score  | Recommandation |
| ---- | ------------- | ------ | -------------- |
| 🥇 1 | **Marrakech** | 78/100 | ✅ Excellent   |
| 🥈 2 | Essaouira     | 58/100 | 👍 Bon         |
| 🥉 3 | Tanger        | 52/100 | 👍 Bon         |
| 4    | Dakhla        | 48/100 | ⚠️ Moyen       |

---

## 🔍 Vérification MinIO (client mc)

```bash
# Connexion
mc alias set local http://localhost:9000 minioadmin minioadmin

# Lister le Bronze Layer
mc ls local/bronze/weather_raw/ --recursive

# Lister le Silver Layer
mc ls local/silver/weather_clean/ --recursive

# Lister le Gold Layer
mc ls local/gold/weather_analytics/ --recursive
```

---

## 🔮 Perspectives d'amélioration

- 🏙️ Étendre à d'autres villes : Agadir, Fès, Rabat, Oujda...
- 📅 Intégrer les prévisions sur 5 jours (`/forecast`)
- 📲 Alertes automatiques email/SMS en cas de météo défavorable
- ☁️ Déploiement cloud (AWS S3 + Lambda ou GCP Cloud Run)
- 📊 Dashboard temps réel avec actualisation automatique Power BI

---

## 📄 Licence

Projet académique — EMSI 2024-2025
Tous droits réservés © Hiba KAAOUACH & Oumaima BOUMAZOUED

---

<div align="center">

**Réalisé par Hiba KAAOUACH & Oumaima BOUMAZOUED**

_4IASDR3 · EMSI · 2024–2025_

_Encadré par Mr. Oussama EL GERARI_

</div>
