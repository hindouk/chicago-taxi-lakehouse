# Chicago Taxi Lakehouse

Ce projet analyse les trajets de taxi de Chicago du **1er au 5 octobre 2023 inclus**.
Dagster orchestre le pipeline, PySpark transforme les données et MinIO stocke
les couches Bronze, Silver et Gold. Les résultats sont consultables dans
un tableau de bord Streamlit et avec Spark SQL.

## Architecture

```mermaid
flowchart TD
    API["API SODA de Chicago"] --> Bronze["Bronze · CSV bruts"]
    Bronze -->|PySpark| Silver["Silver · Trajets nettoyés en Parquet"]
    Silver -->|Spark SQL| Gold["Gold · Indicateurs en Parquet"]
    Gold --> Streamlit["Tableau de bord Streamlit"]
    Gold --> SQL["Consultation avec Spark SQL"]

    Dagster["Dagster"] -.->|Orchestre| Bronze
    Dagster -.->|Orchestre| Silver
    Dagster -.->|Orchestre| Gold
```

MinIO stocke les couches Bronze, Silver et Gold. Docker Compose démarre
les services locaux. Le job `chicago_taxi_pipeline` se lance depuis Dagster.



## Mise en œuvre du sujet



### 1. Collecter un échantillon reproductible



Le projet utilise le jeu de données public **Chicago Taxi Trips (2013–2023)** de la Ville de Chicago. Le script `ingest_bronze.py` interroge l’API SODA pour récupérer les trajets dont le départ se situe entre le **1er octobre 2023 inclus** et le **6 octobre 2023 exclu**, sur la base de la colonne `trip_start_timestamp`.

L’extraction est effectuée jour par jour, par pages de **10 000 lignes maximum**. Cette période de cinq jours permet de tester le pipeline en local avec **107 668 trajets répartis dans 14 fichiers CSV**.

Pour reproduire la collecte, lancer le job Dagster décrit dans la section « Lancer le projet en local ».



### 2. Bronze — Stocker les CSV bruts

Les pages CSV sont enregistrées telles que renvoyées par l’API dans le bucket `chicago-taxi` de MinIO. Elles sont organisées par date de départ sous `bronze/full-day/trip_date=AAAA-MM-JJ/`.

Cette organisation permet de retrouver les fichiers d’une journée et de rejouer les transformations à partir des données brutes. Le script `read_bronze.py` relit les CSV avec PySpark et compare les volumes lus aux volumes ingérés. Les comptages concordent pour chacune des cinq journées et sur l’ensemble de la période.

### 3. Silver — Typer, nettoyer et contrôler les trajets

Le script `transform_silver.py` convertit avec PySpark les champs utilisés dans les analyses. L’horodatage de départ est converti en `timestamp`, la durée en entier, le montant en décimal et le code de zone en entier. La date du trajet est dérivée de l’horodatage de départ.

Le traitement filtre les lignes sans identifiant ou sans horodatage de départ valide, puis déduplique les trajets sur `trip_id`. Les contrôles sur l’échantillon ont donné les résultats suivants.

| Contrôle | Lignes concernées |
|---|---:|
| Identifiant de trajet manquant | 0 |
| Horodatage de départ nul après conversion | 0 |
| Ligne en doublon sur `trip_id` | 0 |
| Durée à `NULL` après conversion | 22 |
| Montant à `NULL` après conversion | 244 |
| Zone de prise en charge à `NULL` après conversion | 2 909 |

Les trajets dont la durée, le montant ou la zone manque sont conservés. Ils contribuent au comptage journalier. La somme des montants et la moyenne des durées utilisent les valeurs renseignées pour chaque indicateur. La couche Silver contient **107 668 trajets**, enregistrés dans `silver/trips.parquet` dans MinIO.

### 4. Gold — Produire les indicateurs métier

Le script `transform_gold.py` lit le Parquet Silver et produit deux tables avec Spark SQL.

| Fichier Gold | Indicateurs | Résultat de référence |
|---|---|---|
| `gold/daily_kpis.parquet` | Nombre de trajets, montant total en USD et durée moyenne en minutes par jour. Le fichier indique aussi le nombre de trajets avec un montant ou une durée renseignés. | 5 lignes |
| `gold/top_pickup_areas.parquet` | Rang, code de zone et nombre de trajets pour les dix zones de prise en charge les plus fréquentes sur la période. | 10 lignes |

Le classement utilise les zones renseignées et les trie par nombre de trajets décroissant. Le code de zone départage les égalités. La zone **76** arrive en tête avec **25 519 trajets**.

### 5. Exposer les résultats

Le tableau de bord **Streamlit**, défini dans `dashboard.py`, lit les deux fichiers Gold dans MinIO. Il affiche le volume et les montants par jour, la durée moyenne et le classement des zones de prise en charge. Le bouton **Actualiser les données** relit les fichiers Gold publiés par le pipeline.

Le script `query_gold.py` permet également de consulter les deux tables avec Spark SQL. Le tableau de bord et le script utilisent les fichiers déjà publiés dans MinIO.

### 6. Orchestrer et exécuter le pipeline en local

Le job Dagster `chicago_taxi_pipeline`, défini dans `dagster_job.py`, enchaîne **Bronze → Silver → Gold**. Chaque étape démarre après la réussite de la précédente. L’interface Dagster permet de suivre le statut des opérations et de consulter leurs journaux.

Docker Compose démarre **MinIO, Dagster et Streamlit**. Une exécution complète a été validée dans Dagster. Les journaux ont confirmé la publication des deux fichiers Parquet Gold, puis les résultats ont été vérifiés avec Spark SQL et dans le dashboard.



## Lancer le projet en local

### 1. Construire et démarrer les services

Depuis le dossier contenant `compose.yaml`, exécuter les commandes suivantes dans PowerShell.

```powershell
docker compose up -d --build
docker compose ps
```

Vérifier que les services `minio`, `dagster` et `dashboard` sont démarrés.

| Service | Adresse locale | Rôle |
|---|---|---|
| MinIO | [localhost:9001](http://localhost:9001) | Stocker les données Bronze, Silver et Gold |
| Dagster | [localhost:3000](http://localhost:3000) | Exécuter et suivre le pipeline |
| Streamlit | [localhost:8501](http://localhost:8501) | Consulter les indicateurs Gold |

### 2. Vérifier le stockage MinIO

Dans la console MinIO, vérifier que le bucket privé `chicago-taxi` est disponible. S’il est absent, le créer avant de lancer le job. Les trois couches du pipeline utilisent ce bucket.

### 3. Exécuter le pipeline dans Dagster

1. Dans **Jobs**, sélectionner `chicago_taxi_pipeline`.
2. Dans **Launchpad**, conserver la configuration du projet et cliquer sur **Launch Run**.
3. Dans **Runs**, suivre les étapes **Bronze → Silver → Gold** jusqu’au statut **Success**.

### 4. Vérifier les résultats et ouvrir le dashboard

Dans Dagster, ouvrir le journal **stdout** de l’opération `gold`. Dans MinIO, vérifier que le bucket `chicago-taxi` contient les deux fichiers Gold.

| Fichier | Résultat de référence |
|---|---|
| `gold/daily_kpis.parquet` | 5 lignes, une par jour, pour un total de 107 668 trajets |
| `gold/top_pickup_areas.parquet` | 10 zones classées, avec la zone 76 en tête à 25 519 trajets |

Ouvrir le [dashboard Streamlit](http://localhost:8501) et cliquer sur **Actualiser les données** pour afficher les résultats publiés.

Pour consulter les mêmes résultats avec Spark SQL, exécuter cette commande avec le service `dagster` démarré.

```powershell
Get-Content .\query_gold.py -Raw | docker compose exec -T dagster python -u -
```

## Choix techniques et compromis

| Choix | Justification | Compromis |
|---|---|---|
| **Extraction de cinq jours via l’API SODA** | Le filtre sur la date de départ et la pagination permettent de reproduire la collecte. Les 107 668 trajets constituent un volume adapté à une exécution locale. | Les indicateurs couvrent uniquement la période du 1er au 5 octobre 2023. |
| **MinIO pour le stockage objet** | MinIO fournit un stockage compatible S3 en local, intégré à Docker Compose. Les scripts utilisent `boto3` pour lire et écrire les objets. La console permet de vérifier les fichiers de chaque couche. | La persistance des données dépend du volume Docker local. |
| **CSV en Bronze, Parquet en Silver et Gold** | Les CSV conservent la réponse brute de l’API et permettent de rejouer les transformations. Le format Parquet conserve les types et permet de lire uniquement les colonnes utiles à une analyse. | La conservation des données brutes et de leurs versions transformées augmente le volume stocké. |
| **PySpark en mode local et Spark SQL** | PySpark assure le typage, le nettoyage et la déduplication. Spark SQL rend les agrégations métier lisibles. Les scripts transfèrent les fichiers avec `boto3` pour que Spark les traite dans un répertoire temporaire. | Le calcul s’exécute sur une seule machine et les fichiers temporaires occupent de l’espace disque local. |
| **Un fichier Parquet par table Gold** | Les deux tables sont petites. Un fichier par table simplifie leur lecture par Streamlit et leur vérification dans MinIO. | L’écriture sur une seule partition convient à ces agrégats. Des tables Gold plus volumineuses bénéficieraient d’une écriture répartie. |
| **Dagster pour l’orchestration** | Le job déclare les dépendances entre Bronze, Silver et Gold. Chaque étape démarre après la réussite de la précédente. L’interface affiche le statut et les journaux de chaque opération, ce qui facilite le diagnostic. | Le job est déclenché à la demande depuis l’interface. Une exécution périodique demanderait d’ajouter une planification. |
| **Streamlit pour la consultation** | Le tableau de bord lit les deux fichiers Parquet Gold et affiche les indicateurs calculés. Le bouton **Actualiser les données** relit ces fichiers sans relancer l’ingestion. | La fraîcheur des indicateurs dépend de la dernière publication Gold réussie. |
| **Docker Compose pour l’exécution locale** | Le fichier `compose.yaml` regroupe la configuration de MinIO, Dagster et Streamlit. Une seule commande construit et démarre les services. | Les services partagent les ressources d’une seule machine. |

## Améliorations possibles

1. **Paramétrer la période d’ingestion dans Dagster.** Permettre à
   l’utilisateur de saisir les dates de début et de fin au lancement du
   job pour analyser une autre période sans modifier `ingest_bronze.py`.

2. **Automatiser les contrôles de qualité.** Vérifier que chaque journée
   attendue est présente en Bronze et que les volumes concordent entre
   les couches. Comptabiliser les rejets et les doublons retirés pour
   expliquer les écarts entre Bronze et Silver.

3. **Permettre la reprise par journée.** Utiliser la date de départ
   comme partition Dagster pour rejouer une journée en échec sans
   télécharger à nouveau toute la période. Mettre ensuite à jour les
   indicateurs Gold concernés.

4. **Enrichir le classement des zones.** Joindre les codes de prise en
   charge au référentiel des *community areas* de Chicago pour afficher
   les noms des zones dans le dashboard.

