LogMonitoring --- Génération des logs et ingestion Redis

1\. Présentation

Cette partie du projet LogMonitoring couvre la génération de journaux

(logs), leur validation et leur publication dans Redis Streams.



Le rôle de Redis est de servir de tampon d'ingestion entre le producteur

Python et le consumer chargé de l'indexation dans Elasticsearch.



Périmètre de cette contribution : - Génération de logs Web,

Application et System. - Définition et validation du format JSON

commun. - Connexion à Redis. - Publication des événements dans Redis

Streams. - Tests automatisés du générateur et du producteur.



Le consumer Redis, l'indexation Elasticsearch, les mappings, l'ILM et

les tableaux de bord Kibana sont gérés dans l'autre partie du travail.

2\. Architecture du pipeline

Log Generator (Python)

&#x20;       |

&#x20;       v

Redis Producer (Python)

&#x20;       |

&#x20;       | XADD

&#x20;       v

Redis Streams : logs:events

&#x20;       |

&#x20;       v

Redis Consumer

&#x20;       |

&#x20;       v

Elasticsearch

&#x20;       |

&#x20;       v

Kibana

Le générateur crée un événement. Le producteur vérifie sa conformité au

schéma JSON, puis l'envoie au Stream Redis logs:events. Le consumer

récupère ensuite les messages pour les indexer dans Elasticsearch.

3\. Structure des événements

Chaque événement est un objet JSON conforme au fichier

schemas/event.schema.json.

&#x20; Champ                   Type                    Description

&#x20; event\_id              string (UUID)           Identifiant unique de

l'événement



&#x20; @timestamp            string (date-time)      Date et heure UTC de

création



&#x20; service               string                  Service à l'origine du

log



&#x20; log\_type              string                  access, application

ou system



&#x20; level                 string                  DEBUG, INFO,

WARNING, ERROR ou

CRITICAL



&#x20; host                  string                  Machine qui a produit

le log



&#x20; message               string                  Description de

l'événement



&#x20; status\_code           integer ou null         Code HTTP, uniquement

pour les logs access



&#x20; latency\_ms            integer ou null         Latence en

millisecondes,

uniquement pour les

logs access

source\_ip             string ou null          Adresse IP source de

test

Les événements access possèdent un code HTTP et une latence. Pour les

événements application et system, ces deux champs valent null.



Les données générées sont synthétiques et destinées aux tests. Les

adresses IP utilisées ne représentent pas une détection réelle

d'attaques.

4\. Configuration

Prérequis

\- Python 3.12 (ou version compatible avec les dépendances du projet).

\- Docker Desktop.

\- Un service Redis accessible.

\- Un environnement virtuel Python.

Configuration du fichier .env

À la racine du projet, créer ou vérifier le fichier .env :

REDIS\_URL=redis://localhost:6380/0

REDIS\_STREAM=logs:events

Le port hôte 6380 est utilisé dans cette configuration pour éviter un

conflit avec un autre service Redis qui pourrait déjà utiliser le port

6379\.



Ne pas publier le fichier .env contenant des paramètres privés dans le

dépôt Git.

Démarrer Redis

Depuis le dossier qui contient le docker-compose.yml du projet :

docker compose up -d redis

Vérifier le conteneur et la connexion :

docker ps

docker exec -it logmonitoring-redis redis-cli ping

La réponse attendue est :

PONG

Si le service ou le nom du conteneur diffère dans votre configuration

Compose, adapter la commande au nom réellement défini.

Activer l'environnement Python

Depuis la racine du projet :

.\\.venv\\Scripts\\Activate.ps1

Installer les dépendances si nécessaire :

pip install redis python-dotenv jsonschema pytest

5\. Exécution

Générer quelques événements dans le terminal

python -m src.generator.log\_generator

Cette commande affiche cinq événements générés.

Publier des événements dans Redis

Publier 100 événements (valeur par défaut) :

python -m src.producer.redis\_producer

Publier 1 000 événements :

python -m src.producer.redis\_producer --count 1000

Publier 1 000 événements sans pause entre les envois :

python -m src.producer.redis\_producer --count 1000 --interval 0

Paramètres disponibles :

\- --count : nombre d'événements à générer et publier (par défaut :

&#x20; 100).

\- --interval : délai entre deux publications, en secondes (par

&#x20; défaut : 0.05).

6\. Vérifier les données dans Redis

Compter les messages du Stream :

docker exec -it logmonitoring-redis redis-cli XLEN logs:events

Afficher les trois derniers messages :

docker exec -it logmonitoring-redis redis-cli XREVRANGE logs:events + - COUNT 3

Afficher les informations du Stream :

docker exec -it logmonitoring-redis redis-cli XINFO STREAM logs:events

Chaque entrée publiée contient un champ payload, dont la valeur est

l'événement JSON sérialisé.



Exemple de structure d'un message :

Stream: logs:events

Field:  payload

Value:  {"event\_id":"...","@timestamp":"...","service":"..."}

7\. Validation et tests

Avant la publication, le producteur valide chaque événement à l'aide du

schéma schemas/event.schema.json et de jsonschema.



Un événement invalide provoque une erreur ValueError et n'est pas

envoyé dans Redis.



Lancer les tests depuis la racine du projet :

python -m pytest -v

Résultat de validation observé

Lors du dernier test communiqué :

collected 6 items



tests/test\_generator.py::test\_generated\_log\_is\_valid PASSED

tests/test\_generator.py::test\_event\_id\_is\_valid\_uuid PASSED

tests/test\_generator.py::test\_generated\_logs\_have\_unique\_ids PASSED

tests/test\_generator.py::test\_log\_type\_is\_valid PASSED

tests/test\_producer.py::test\_publish\_event\_sends\_log\_to\_redis PASSED

tests/test\_producer.py::test\_invalid\_event\_is\_rejected PASSED



6 passed

Un test réel de publication a également été effectué avec 1 000

événements. La commande s'est terminée par Production terminée. et les

derniers messages ont été consultés avec XREVRANGE.



Ces résultats correspondent aux exécutions réalisées à la date de

rédaction ; relancer les commandes pour vérifier tout changement

ultérieur.

8\. Contrat d'intégration avec le consumer

Les paramètres suivants doivent être partagés entre le producteur et le

consumer :



&#x20; Paramètre                                          Valeur

&#x20; Redis Stream                                       logs:events

Champ contenant le JSON                            payload

Format du contenu                                  JSON

Identifiant d'événement                            event\_id

Consumer Group convenu                             logs-indexer

Nom de consumer convenu                            elasticsearch-consumer

Identifiant de document Elasticsearch recommandé   event\_id



Le consumer doit : 1. Lire les entrées du Stream. 2. Récupérer la valeur

du champ payload. 3. Désérialiser le JSON. 4. Indexer l'événement dans

Elasticsearch en utilisant event\_id comme identifiant de document. 5.

Confirmer le message avec XACK uniquement après une indexation

réussie.



En cas d'échec d'indexation, le consumer ne doit pas acquitter le

message comme s'il avait été traité avec succès. La gestion des messages

en attente et leur reprise relèvent de l'implémentation du consumer.

9\. Fichiers concernés

&#x20; Fichier                             Responsabilité

&#x20; src/generator/log\_generator.py    Génération des événements



&#x20; src/producer/redis\_client.py      Connexion au serveur Redis



&#x20; src/producer/redis\_producer.py    Validation et publication dans

Redis Streams



&#x20; schemas/event.schema.json         Contrat JSON des événements



&#x20; tests/test\_generator.py           Tests du générateur

tests/test\_producer.py            Tests du producteur

10\. Limites et améliorations possibles

\- Les logs sont synthétiques : ils servent à tester le pipeline et ne

&#x20; proviennent pas de vrais serveurs.

\- Les IP dites suspectes sont injectées pour permettre des tests

&#x20; d'agrégation ; elles ne constituent pas une preuve d'activité

&#x20; malveillante.

\- La stratégie de reprise après panne, les Consumer Groups et les

&#x20; acquittements XACK doivent être assurés par le consumer.

\- La rétention et la taille maximale du Stream doivent être définies

&#x20; selon les besoins du projet.

\- Pour une utilisation plus robuste, on peut ajouter une politique de

&#x20; retry côté producteur et une journalisation structurée des erreurs.

Fin --- Partie génération des logs et producteur Redis.

