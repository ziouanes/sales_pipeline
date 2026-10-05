# Pipeline de données : Ventes (CSV → PySpark → MongoDB)

Projet de Big Data : construction d'un pipeline complet qui **extrait** des données de ventes depuis un fichier CSV, les **nettoie et les agrège** avec PySpark, puis les **stocke** dans MongoDB. Tout s'exécute dans **Docker**.

---

## Table des matières

1. [Objectif](#1-objectif)
2. [Dataset](#2-dataset)
3. [Architecture du pipeline](#3-architecture-du-pipeline)
4. [Structure du projet](#4-structure-du-projet)
5. [Configuration Docker](#5-configuration-docker)
6. [Lancer le projet pas à pas](#6-lancer-le-projet-pas-à-pas)
7. [Traitements effectués (nettoyage et agrégation)](#7-traitements-effectués-nettoyage-et-agrégation)
8. [Résultats](#8-résultats)
9. [Stockage dans MongoDB](#9-stockage-dans-mongodb)
10. [Logs produits](#10-logs-produits)
11. [Dépannage](#11-dépannage)
12. [Limites et pistes d'amélioration](#12-limites-et-pistes-damélioration)

---

## 1. Objectif

Mettre en place un pipeline de données de bout en bout :

| Étape | Outil |
|---|---|
| Source de données | Fichier CSV |
| Extraction | PySpark (lecture du CSV) |
| Nettoyage et agrégation | PySpark |
| Stockage | MongoDB |
| Exécution | Docker et Docker Compose |

---

## 2. Dataset

- **Fichier** : `dataset/dataset.csv`
- **Format** : CSV avec en-tête, 14 colonnes
- **Source** : _[À compléter : nom du dataset et lien (Kaggle ou autre)]_
- **Contenu** : commandes commerciales (une ligne = une commande), avec la région, le pays, le type de produit, le canal de vente, les quantités, les prix, les coûts et les bénéfices.

| Colonne | Signification |
|---|---|
| `Region` | Région géographique |
| `Country` | Pays |
| `Item Type` | Type de produit |
| `Sales Channel` | Canal de vente (en ligne / hors ligne) |
| `Order Priority` | Priorité de la commande |
| `Order Date` | Date de commande |
| `Order ID` | Identifiant de la commande |
| `Ship Date` | Date d'expédition |
| `Units Sold` | Quantité vendue |
| `Unit Price` | Prix d'une unité |
| `Unit Cost` | Coût d'une unité |
| `Total Revenue` | Chiffre d'affaires total |
| `Total Cost` | Coût total |
| `Total Profit` | Bénéfice total |

Le pipeline utilise 3 colonnes pour l'analyse : `Item Type`, `Unit Price` et `Units Sold`.

---

## 3. Architecture du pipeline

```
┌────────────────────┐     ┌──────────────────────────────┐     ┌─────────────────────────────┐
│ dataset/dataset.csv│ ──▶ │ Conteneur sales_spark_app     │ ──▶ │ Conteneur sales_mongodb     │
│  (source CSV)      │     │ PySpark : lecture, nettoyage, │     │ MongoDB 6.0                 │
│                    │     │ agrégation par Item Type      │     │ sales_db.processed_sales    │
└────────────────────┘     └──────────────────────────────┘     └─────────────────────────────┘
                                         │
                                         ▼
                                  logs/ (volume partagé)
```

**Déroulement :**

1. `docker compose up` démarre MongoDB, puis le conteneur Spark.
2. Le conteneur Spark attend 10 secondes que MongoDB soit prêt, puis lance `executer.sh`.
3. `executer.sh` exécute `app/main.py` (PySpark) et enregistre les logs.
4. `app/main.py` lit le CSV, nettoie les données, calcule les agrégats et les insère dans MongoDB avec `pymongo`.
5. `executer.sh` vérifie ensuite que les documents sont bien présents dans MongoDB.

---

## 4. Structure du projet

```
sales_pipeline/
├── app/
│   └── main.py              # Script PySpark (extraction, nettoyage, agrégation, stockage)
├── dataset/
│   └── dataset.csv          # Données sources
├── logs/                    # Logs générés à l'exécution
│   ├── spark_output.log
│   ├── spark_summary.log
│   └── mongo_check.txt
├── Dockerfile               # Image Python 3.9 + Java + PySpark
├── docker-compose.yml       # Services mongodb et spark_app
├── executer.sh              # Lance le job, écrit les logs, vérifie MongoDB
├── requirements.txt         # pyspark==3.5.0, pymongo==4.6.1
└── README.md
```

---

## 5. Configuration Docker

La configuration Docker est **personnalisée** (Dockerfile et docker-compose.yml écrits pour ce projet).

### Dockerfile

- Image de base : `python:3.9-slim`
- Installation de **Java** (`default-jre`) et de `procps`, nécessaires à PySpark
- Installation des dépendances Python depuis `requirements.txt` : **PySpark 3.5.0** et **PyMongo 4.6.1**
- Répertoire de travail : `/workspace`

### docker-compose.yml

| Service | Image | Conteneur | Rôle |
|---|---|---|---|
| `mongodb` | `mongo:6.0` | `sales_mongodb` | Base de stockage |
| `spark_app` | construite depuis le `Dockerfile` | `sales_spark_app` | Exécute le pipeline PySpark |

- **Port** : MongoDB est accessible depuis la machine hôte sur `localhost:27018` (le port interne reste `27017`).
- **Volume de données** : `sales_mongodb_data` conserve les données MongoDB même si les conteneurs sont supprimés.
- **Dossier partagé (volume)** : `.:/workspace` monte tout le dossier du projet dans le conteneur `spark_app`. Il permet de :
  - modifier le code (`app/main.py`) ou le dataset depuis ma machine sans reconstruire l'image ;
  - lire directement dans `logs/` les fichiers produits par le conteneur.
- **Adresse de MongoDB entre conteneurs** : `mongodb://mongodb:27017/` (on utilise le nom du service, pas `localhost`).

---

## 6. Lancer le projet pas à pas

**Prérequis** : Docker Desktop installé et démarré.

**1. Récupérer le projet**

```bash
git clone https://github.com/ziouanes/sales_pipeline.git
cd sales_pipeline
```

**2. Construire et démarrer les conteneurs**

```bash
docker compose up -d --build
```

**3. Suivre l'exécution** (attendre le message `All done!`)

```bash
docker compose logs -f spark_app
```

Le pipeline commence par 10 secondes d'attente de MongoDB, puis lance le traitement Spark (quelques dizaines de secondes). Le conteneur reste ensuite actif pour permettre la consultation des logs. Quitter le suivi avec `Ctrl + C`.

**4. Consulter les résultats**

```bash
cat logs/spark_summary.log
cat logs/mongo_check.txt
```

**5. Vérifier les données dans MongoDB** (voir la section 9)

**6. Arrêter le projet**

```bash
docker compose down        # arrête les conteneurs, conserve les données MongoDB
docker compose down -v     # arrête et supprime aussi les données MongoDB
```

**Relancer le traitement sans tout reconstruire :**

```bash
docker compose restart spark_app
```

(Le script `executer.sh` se termine par `tail -f /dev/null` pour garder le conteneur actif : il faut donc le relancer par un redémarrage du service, et non avec `docker compose exec`.)

---

## 7. Traitements effectués (nettoyage et agrégation)

Le script `app/main.py` réalise les opérations suivantes :

| # | Étape | Détail |
|---|---|---|
| 1 | **Extraction** | Lecture de `dataset/dataset.csv` avec PySpark (`header=True`, `inferSchema=True` : les types sont déduits automatiquement) |
| 2 | **Filtrage des colonnes** | Conservation de `Item Type`, `Unit Price`, `Units Sold` |
| 3 | **Suppression des valeurs nulles** | `dropna` sur `Unit Price` et `Units Sold` |
| 4 | **Contrôle** | Affichage du nombre de lignes restantes (**10 000** lors de la dernière exécution) |
| 5 | **Agrégation** | Regroupement par `Item Type` : prix unitaire moyen (arrondi à 2 décimales) et quantité totale vendue |
| 6 | **Stockage** | Suppression des anciens documents de la collection, puis insertion des nouveaux résultats dans MongoDB |

Remarques :

- L'étape 6 commence par `delete_many({})` : relancer le pipeline ne crée donc pas de doublons dans MongoDB.
- Le prix unitaire moyen est une **moyenne simple** des prix, non pondérée par les quantités.

---

## 8. Résultats

Dernière exécution : **10 000 lignes** analysées, **12 types de produits**, **12 documents** enregistrés dans MongoDB.

| Type de produit | Prix unitaire moyen (`Avg_Price`) | Quantité totale vendue (`Total_Quantity`) |
|---|---:|---:|
| Baby Food | 255,28 | 4 197 006 |
| Cereal | 205,70 | 4 203 394 |
| Meat | 421,89 | 3 985 390 |
| Household | 668,27 | 4 336 803 |
| Vegetables | 154,06 | 4 238 098 |
| Beverages | 47,45 | 3 910 436 |
| Office Supplies | 651,21 | 4 120 263 |
| Cosmetics | 437,20 | 4 103 290 |
| Personal Care | 81,73 | 4 402 827 |
| Fruits | 9,33 | 4 055 921 |
| Snacks | 152,58 | 4 122 781 |
| Clothes | 109,28 | 4 352 350 |

**Lecture :**

- Prix unitaire moyen le plus élevé : **Household** (668,27).
- Prix unitaire moyen le plus faible : **Fruits** (9,33).
- Quantité vendue la plus élevée : **Personal Care** (4 402 827 unités).
- Quantité vendue la plus faible : **Beverages** (3 910 436 unités).

---

## 9. Stockage dans MongoDB

| Paramètre | Valeur |
|---|---|
| Base de données | `sales_db` |
| Collection | `processed_sales` |
| Adresse depuis un conteneur | `mongodb://mongodb:27017/` |
| Adresse depuis la machine hôte | `mongodb://localhost:27018/` |
| Bibliothèque | `pymongo` |

**Format d'un document :**

```json
{
  "_id": "ObjectId(...)",
  "Item Type": "Fruits",
  "Avg_Price": 9.33,
  "Total_Quantity": 4055921
}
```

**Vérifier les données :**

```bash
docker compose exec mongodb mongosh
```

```javascript
use sales_db
db.processed_sales.countDocuments()      // 12
db.processed_sales.find().pretty()
db.processed_sales.find().sort({ Avg_Price: -1 }).limit(3)
```

Il est aussi possible de se connecter depuis un client externe (MongoDB Compass, par exemple) avec `mongodb://localhost:27018/`.

---

## 10. Logs produits

Le script `executer.sh` écrit trois fichiers dans le dossier `logs/` :

| Fichier | Contenu |
|---|---|
| `spark_output.log` | Sortie complète du job PySpark |
| `spark_summary.log` | Résumé : succès de l'insertion et nombre de lignes après nettoyage |
| `mongo_check.txt` | Vérification du nombre de documents présents dans MongoDB |

Exemple de `spark_summary.log` :

```
=== My Pipeline Summary ===
>>> Success! Inserted 12 rows into MongoDB.
>>> Rows left after cleaning: 10000
```

Exemple de `mongo_check.txt` :

```
MongoDB check: Found 12 documents saved successfully.
```

Le journal Spark contient deux avertissements techniques (`NativeCodeLoader` et `GarbageCollectionMetrics`). Ils sont normaux dans cet environnement Java/Spark et n'empêchent pas le traitement.

---

## 11. Dépannage

| Problème | Solution |
|---|---|
| `Error saving to mongo` ou `Failed to connect to mongo` dans les logs | MongoDB n'était pas encore prêt. Relancer : `docker compose restart spark_app` |
| Le port `27018` est déjà utilisé | Changer le port de gauche dans `docker-compose.yml` (par exemple `"27019:27017"`) |
| Les logs sont vides | Attendre quelques instants, puis vérifier avec `docker compose logs spark_app` |
| Repartir de zéro | `docker compose down -v` puis `docker compose up -d --build` |

---

## 12. Limites et pistes d'amélioration

- **Nettoyage** : seules les valeurs nulles sont traitées. On pourrait ajouter la suppression des doublons (`Order ID`), le filtrage des valeurs invalides (`Units Sold <= 0`, `Unit Price <= 0`) et un rapport avant/après nettoyage.
- **Agrégations** : exploiter d'autres colonnes (`Total Revenue`, `Total Profit`, `Region`, `Sales Channel`) pour produire d'autres indicateurs, par exemple dans une seconde collection MongoDB.
- **Données en temps réel** : remplacer le CSV par une API ou un flux, avec un producer et un consumer **Kafka**.
- **Stockage** : utiliser HDFS ou HBase pour de plus gros volumes.
- **Robustesse** : remplacer `sleep 10` par un contrôle de disponibilité de MongoDB (`healthcheck` dans `docker-compose.yml`).