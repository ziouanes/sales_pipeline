# Rapport du pipeline de données commerciales

## Objet du document

Ce document présente le projet et son résultat d'exécution en termes simples. Il peut être transmis à un médecin ou à tout lecteur non spécialiste de l'informatique.

**Important :** ce projet analyse uniquement un jeu de données de ventes commerciales. Il ne contient pas de dossiers médicaux, de diagnostics, de traitements ou de données de patients. Les résultats ci-dessous décrivent donc une activité commerciale et ne constituent pas une analyse médicale.

## Résumé exécutif

Le pipeline lit un fichier CSV de ventes, contrôle les données nécessaires, calcule des indicateurs par type de produit, puis enregistre le résultat dans MongoDB.

Résultat de la dernière exécution :

- **10 000 lignes** conservées après le nettoyage ;
- **12 types de produits** analysés ;
- **12 documents** enregistrés dans MongoDB ;
- exécution terminée avec succès ;
- les résultats sont disponibles dans le dossier `logs/`.

## Schéma général

```text
dataset/dataset.csv
	|
	v
PySpark : sélection et nettoyage des données
	|
	v
Agrégation par type de produit
	|
	v
MongoDB : sales_db.processed_sales
```

## Description du dataset

Le fichier analysé est `dataset/dataset.csv`. Chaque ligne représente une commande commerciale.

### Colonnes présentes

| Colonne | Signification |
|---|---|
| `Region` | Région géographique |
| `Country` | Pays |
| `Item Type` | Type de produit |
| `Sales Channel` | Canal de vente, en ligne ou hors ligne |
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

Le pipeline utilise seulement trois colonnes pour son analyse : `Item Type`, `Unit Price` et `Units Sold`. Les autres colonnes restent présentes dans le fichier source, mais ne sont pas utilisées pour l'agrégation actuelle.

## Méthode de traitement

Le script principal est `app/main.py`.

1. Le fichier CSV est chargé avec PySpark et son schéma est déduit automatiquement.
2. Les colonnes `Item Type`, `Unit Price` et `Units Sold` sont conservées.
3. Les lignes dont le prix unitaire ou la quantité vendue est absente sont supprimées.
4. Les lignes sont regroupées par type de produit.
5. Pour chaque type, le pipeline calcule :
   - le prix unitaire moyen, arrondi à deux décimales ;
   - la quantité totale vendue.
6. Les résultats sont enregistrés dans MongoDB.
7. Avant l'insertion, les anciens résultats de la collection sont supprimés afin d'éviter les doublons lors d'une nouvelle exécution.

## Résultats agrégés

| Type de produit | Prix unitaire moyen | Quantité totale vendue |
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

### Lecture simple des résultats

- `Household` possède le prix unitaire moyen le plus élevé : **668,27**.
- `Fruits` possède le prix unitaire moyen le plus faible : **9,33**.
- `Personal Care` possède la quantité totale vendue la plus élevée : **4 402 827 unités**.
- `Beverages` possède la quantité totale vendue la plus faible parmi les catégories affichées : **3 910 436 unités**.

Ces indicateurs sont descriptifs. Ils ne permettent pas, à eux seuls, de conclure sur une cause, une qualité, un risque ou un effet médical.

## Stockage dans MongoDB

Les résultats sont enregistrés avec les paramètres suivants :

- **Base de données :** `sales_db`
- **Collection :** `processed_sales`
- **Adresse utilisée entre les conteneurs :** `mongodb://mongodb:27017/`
- **Adresse accessible depuis l'ordinateur hôte :** `mongodb://localhost:27018/`

La vérification automatique a confirmé :

```text
MongoDB check: Found 12 documents saved successfully.
```

## Logs produits

Le script `executer.sh` crée et met à jour trois fichiers :

- `logs/spark_output.log` : sortie complète du traitement PySpark ;
- `logs/spark_summary.log` : résumé court de la réussite et du nombre de lignes conservées ;
- `logs/mongo_check.txt` : vérification du nombre de documents présents dans MongoDB.

Résumé enregistré :

```text
=== My Pipeline Summary ===
>>> Success! Inserted 12 rows into MongoDB.
>>> Rows left after cleaning: 10000
```

Le journal Spark contient également deux avertissements techniques liés à l'environnement Java/Spark (`NativeCodeLoader` et `GarbageCollectionMetrics`). Ils n'ont pas empêché le traitement : le job s'est terminé et les données ont été enregistrées correctement.

## Lancer le projet

Prérequis : Docker Desktop doit être installé et démarré.

Depuis le dossier du projet :

```bash
docker compose up -d --build
```

Pour vérifier les conteneurs :

```bash
docker compose ps -a
```

Pour consulter le résultat du traitement :

```bash
docker compose logs --tail=200 spark_app
```

Pour arrêter les conteneurs :

```bash
docker compose down
```

## Architecture technique

- **Python 3.9** : exécution du programme ;
- **PySpark 3.5.0** : lecture, nettoyage et agrégation ;
- **MongoDB 6.0** : stockage des résultats ;
- **PyMongo 4.6.1** : connexion à MongoDB ;
- **Docker Compose** : orchestration des services.

Le service `mongodb` reste actif sur le port `27018`. Le service `spark_app` lance le traitement après un court délai de démarrage de MongoDB, puis conserve le conteneur actif pour permettre la consultation des logs.
