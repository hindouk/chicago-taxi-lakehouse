\# Chicago Taxi Lakehouse



Ce projet analyse les trajets de taxi de Chicago du \*\*1er au 5 octobre

2023 inclus\*\*. Dagster orchestre le pipeline, PySpark transforme les

données et MinIO stocke les couches Bronze, Silver et Gold. Les résultats

sont consultables dans un dashboard Streamlit et avec Spark SQL.



\## Architecture



```mermaid

flowchart TD

\&#x20;   Source\\\["API SODA de Chicago"] --> Bronze\\\["Bronze · CSV bruts"]

\&#x20;   Bronze --> Silver\\\["Silver · trajets typés et contrôlés"]

\&#x20;   Silver --> Gold\\\["Gold · indicateurs analytiques"]

\&#x20;   Gold --> Dashboard\\\["Dashboard Streamlit"]

\&#x20;   Gold --> SQL\\\["Consultation Spark SQL"]

\&#x20;   Dagster\\\["Dagster"] -.-> Bronze

\&#x20;   Dagster -.-> Silver

\&#x20;   Dagster -.-> Gold

```



Les trois couches sont matérialisées dans le bucket `chicago-taxi` de

MinIO. Docker Compose démarre l’ensemble des services en local.



\## Mise en œuvre du sujet



\### 1. Collecter un échantillon reproductible



Le projet utilise le jeu de données public \*\*Chicago Taxi Trips (2013–2023)\*\*

de la Ville de Chicago. Le script `ingest\\\_bronze.py` interroge l’API SODA

pour récupérer les trajets dont le départ se situe entre le \*\*1er octobre

2023 inclus\*\* et le \*\*6 octobre 2023 exclu\*\*, sur la base de la colonne

`trip\\\_start\\\_timestamp`.



L’extraction est effectuée jour par jour, par pages de \*\*10 000 lignes

maximum\*\*. Cette période de cinq jours permet de tester le pipeline en

local avec un volume de \*\*107 668 trajets répartis dans 14 fichiers CSV\*\*.

Pour reproduire la collecte, lancer le job Dagster décrit dans la section

« Lancer le projet en local ».



\### 2. Bronze — Stocker les CSV bruts



Les pages CSV sont enregistrées telles que renvoyées par l’API dans le

bucket `chicago-taxi` de MinIO. Elles sont organisées par date de départ

sous `bronze/full-day/trip\\\_date=AAAA-MM-JJ/`.



Cette organisation permet de retrouver les fichiers d’une journée et de

rejouer les transformations à partir des données brutes. Le script

`read\\\_bronze.py` relit les CSV avec PySpark et compare les volumes lus

aux volumes ingérés. Les comptages concordent pour chacune des cinq

journées et sur l’ensemble de la période.



\### 3. Silver — Typer, nettoyer et contrôler les trajets



Le script `transform\\\_silver.py` convertit avec PySpark les champs utilisés

dans les analyses. L’horodatage de départ est converti en timestamp,

la durée en entier, le montant en décimal et le code de zone en entier.

La date du trajet est dérivée de l’horodatage de départ.



Le traitement filtre les lignes sans identifiant ou horodatage de départ

valide et déduplique les trajets sur `trip\\\_id`. Les contrôles effectués

sur l’échantillon ont donné les résultats suivants.



| Contrôle | Lignes concernées |

|---|---:|

| Identifiant manquant | 0 |

| Horodatage de départ à `NULL` après conversion | 0 |

| Ligne en doublon sur `trip\\\_id` | 0 |

| Durée à `NULL` après conversion | 22 |

| Montant à `NULL` après conversion | 244 |

| Zone de prise en charge à `NULL` après conversion | 2 909 |



Les trajets dont la durée, le montant ou la zone manque sont conservés.

Ils contribuent au comptage journalier, tandis que la somme des montants

et la moyenne des durées utilisent les valeurs renseignées pour chaque

indicateur. La couche Silver contient \*\*107 668 trajets\*\*, enregistrés

dans `silver/trips.parquet` dans MinIO.



\### 4. Gold — Produire les indicateurs métier



Le script `transform\\\_gold.py` lit le Parquet Silver et produit deux

tables avec Spark SQL.



| Fichier Gold | Indicateurs | Résultat de référence |

|---|---|---|

| `gold/daily\\\_kpis.parquet` | Nombre de trajets, montant total en USD et durée moyenne en minutes par jour. Le fichier indique aussi le nombre de trajets avec un montant ou une durée renseignés. | 5 lignes |

| `gold/top\\\_pickup\\\_areas.parquet` | Rang, code de zone et nombre de trajets pour les dix zones de prise en charge les plus fréquentes sur la période. | 10 lignes |



Le classement utilise les zones renseignées et les trie par nombre

de trajets décroissant. Le code de zone départage les égalités.

La zone \*\*76\*\* arrive en tête avec \*\*25 519 trajets\*\*.



\### 5. Exposer les résultats



Le dashboard \*\*Streamlit\*\*, défini dans `dashboard.py`, lit les deux

fichiers Gold dans MinIO. Il affiche le volume et les montants par jour,

la durée moyenne et le classement des zones de prise en charge.

Le bouton \*\*Actualiser les données\*\* relit les fichiers Gold publiés

par le pipeline.



Le script `query\\\_gold.py` permet également de consulter les deux tables

avec Spark SQL. Le dashboard et le script SQL utilisent les fichiers

déjà publiés dans MinIO.



\### 6. Orchestrer et exécuter le pipeline en local



Le job Dagster `chicago\\\_taxi\\\_pipeline`, défini dans `dagster\\\_job.py`,

enchaîne \*\*Bronze → Silver → Gold\*\*. Une étape démarre après la réussite

de la précédente. L’interface Dagster permet de suivre le statut des

opérations et de consulter leurs journaux.



Docker Compose démarre \*\*MinIO, Dagster et Streamlit\*\*. Une exécution

complète a été validée dans Dagster. Les journaux ont confirmé la

publication des deux Parquet Gold, puis les résultats ont été vérifiés

avec Spark SQL et dans le dashboard.



\## Lancer le projet en local



\### 1. Construire et démarrer les services



Depuis le dossier contenant `compose.yaml`, exécuter les commandes

suivantes dans PowerShell.



```powershell

docker compose up -d --build

docker compose ps

```



Vérifier que les services `minio`, `dagster` et `dashboard` sont démarrés.



| Service | Adresse locale | Rôle |

|---|---|---|

| MinIO | \[localhost:9001](http://localhost:9001) | Stocker les données Bronze, Silver et Gold |

| Dagster | \[localhost:3000](http://localhost:3000) | Exécuter et suivre le pipeline |

| Streamlit | \[localhost:8501](http://localhost:8501) | Consulter les indicateurs Gold |



\### 2. Vérifier le stockage MinIO



Dans la console MinIO, vérifier que le bucket privé `chicago-taxi`

est disponible. S’il est absent, le créer avant de lancer le job.

Les trois couches du pipeline utilisent ce bucket.



\### 3. Exécuter le pipeline dans Dagster



1\. Dans \*\*Jobs\*\*, sélectionner `chicago\_taxi\_pipeline`.

2\. Dans \*\*Launchpad\*\*, conserver la configuration du projet et cliquer

&#x20;  sur \*\*Launch Run\*\*.

3\. Dans \*\*Runs\*\*, suivre les étapes \*\*Bronze → Silver → Gold\*\* jusqu’au

&#x20;  statut \*\*Success\*\*.



\### 4. Vérifier les résultats et ouvrir le dashboard



Dans Dagster, ouvrir le journal \*\*stdout\*\* de l’opération `gold`.

Dans MinIO, vérifier que le bucket `chicago-taxi` contient les deux

fichiers Gold.



| Fichier | Résultat de référence |

|---|---|

| `gold/daily\_kpis.parquet` | 5 lignes, une par jour, pour un total de 107 668 trajets |

| `gold/top\_pickup\_areas.parquet` | 10 zones classées, avec la zone 76 en tête à 25 519 trajets |



Ouvrir le \[dashboard Streamlit](http://localhost:8501) et cliquer sur

\*\*Actualiser les données\*\* pour afficher les résultats publiés.



Pour consulter les mêmes résultats avec Spark SQL, exécuter cette

commande avec le service `dagster` démarré.



```powershell

Get-Content .\\query\_gold.py -Raw | docker compose exec -T dagster python -u -

```



| Choix | Justification | Compromis |

|---|---|---|

| \*\*Extraction de cinq jours via l’API SODA\*\* | Le filtre sur la date de départ et la pagination permettent de reproduire la collecte. Les 107 668 trajets constituent un volume adapté à une exécution locale. | Les indicateurs décrivent uniquement la période du 1er au 5 octobre 2023. |

| \*\*MinIO pour le stockage objet\*\* | MinIO fournit un stockage compatible S3 en local, intégré à Docker Compose. Les scripts utilisent `boto3` pour lire et écrire les objets, et la console permet de vérifier les fichiers de chaque couche. | La persistance des données dépend du volume Docker local. |

| \*\*CSV en Bronze, Parquet en Silver et Gold\*\* | Les CSV conservent la réponse brute de l’API et permettent de rejouer les transformations. Le Parquet conserve les types et permet de lire les seules colonnes utiles à une analyse. | Le pipeline conserve les données brutes et leurs versions transformées, ce qui augmente le volume stocké. |

| \*\*PySpark en mode local et Spark SQL\*\* | PySpark assure le typage, le nettoyage et la déduplication. Spark SQL rend les agrégations métier lisibles. Les transferts via `boto3` permettent à Spark de traiter les fichiers dans un répertoire temporaire. | Le calcul s’exécute sur une seule machine. Les transferts intermédiaires utilisent de l’espace disque local. |

| \*\*Un fichier Parquet par table Gold\*\* | Les deux tables sont de petite taille. Un fichier par table simplifie leur lecture par Streamlit et leur vérification dans MinIO. | L’écriture sur une seule partition convient à ces agrégats. Des tables Gold plus volumineuses bénéficieraient d’une écriture répartie. |

| \*\*Dagster pour l’orchestration\*\* | Le job déclare les dépendances entre Bronze, Silver et Gold. Chaque étape démarre après la réussite de la précédente. L’interface affiche le statut et les journaux de chaque opération, ce qui facilite le diagnostic. | Dans cette version, le job est déclenché à la demande depuis l’interface. Une exécution périodique demanderait d’ajouter une planification. |

| \*\*Streamlit pour la consultation\*\* | Le dashboard lit directement les deux Parquet Gold et affiche les indicateurs déjà calculés. Le bouton d’actualisation relit les fichiers sans relancer l’ingestion. | La fraîcheur des indicateurs dépend de la dernière publication Gold réussie. |

| \*\*Docker Compose pour l’exécution locale\*\* | Le fichier `compose.yaml` regroupe la configuration de MinIO, Dagster et Streamlit. Une même commande construit et démarre les services. | Le déploiement local utilise les ressources d’une seule machine. |

