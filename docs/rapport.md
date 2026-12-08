# Rapport technique — Le dîner des philosophes en microservices

## 1. Architecture retenue

![Architecture](architecture.png)

Une seule application Spring Boot et une seule image Docker ; le rôle d'une instance est fixé par son
profil Spring :


| Profil                             | Rôle                                    | Partie      |
| ---------------------------------- | --------------------------------------- | ----------- |
| `naive`                            | philosophe sans ressource partagée      | 1           |
| `monitor`                          | consomme Kafka, tableau de bord         | 1           |
| `supervisor` / `supervisor-client` | superviseur central / philosophe client | 2, 3.1, 3.2 |
| `token`                            | philosophe du protocole à jetons        | 3.3         |
| `zookeeper`                        | philosophe à verrous ZooKeeper          | 3.4         |
| `master` / `worker`                | calcul distribué sur un graphe          | 5           |


## 2. Philosophes gâtés et observabilité (partie 1)

- Boucle : penser (1 à 3 s) → `HUNGRY` → acquisition → `EATING` (1 à 3 s) → libération → `DONE`.
- Horloge de Lamport : `tick()` avant chaque événement ou envoi, `max(local, reçu) + 1` à la réception.
- Chaque événement `{ philosopherId, state, logicalTimestamp }` est publié sur le topic Kafka
`philosopher-events`.
- Le monitor expose `GET /dashboard`, trié par `(estampille, identifiant)` (ordre total), et
`GET /dashboard/violations`.
- Limite : seul le protocole à jetons échange des estampilles entre philosophes ; dans les autres
modes, l'ordre entre deux philosophes est arbitraire.

## 3. Superviseur central (parties 2, 3.1 et 3.2)

Le superviseur tient la table `fourchette → propriétaire` ; le philosophe `i` utilise les fourchettes
`i` et `(i + 1) mod N` et réessaie toutes les 100 ms tant qu'il reçoit `409 Conflict`.


| Mode                | Fonctionnement                                                            | Résultat                                                                       |
| ------------------- | ------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `ONE_BY_ONE` (naïf) | une requête par fourchette, gauche puis droite                            | **interblocage** si les 5 prennent leur gauche (test déterministe)             |
| `NO_LOCK` (3.1)     | deux fourchettes par requête, vérification puis réservation non atomiques | **course critique** : même fourchette chez deux voisins, observée 7 fois sur 7 |
| `WITH_LOCK` (3.2)   | vérification et réservation sous `ReentrantLock`                          | **0 violation** sur 1 000 repas concurrents et avec 5 clients HTTP             |


Limites : point unique de défaillance, attente active, pas de file d'attente, et pas de bail : les
fourchettes d'un philosophe tombé en mangeant restent attribuées.

## 4. Protocole distribué à jetons (partie 3.3)

Chaque philosophe `Pi` gère la fourchette `Fi` et démarre avec son jeton ; aucun service central.

- **Demande** : le philosophe affamé date sa demande et la diffuse à tous (`POST /token/request`).
Chaque pair mémorise la dernière demande de chaque philosophe et les sert dans l'ordre
`(estampille, identifiant)`.
- **Attribution** : on mange avec deux jetons quelconques. Un détenteur cède un jeton
(`POST /token/grant`) s'il pense ; s'il mange et que ce jeton ne lui sert pas ; s'il a faim avec un
seul jeton et que la demande reçue est plus ancienne que la sienne ; ou s'il a plus de deux jetons.
- **Retransmission** : sans réponse, la demande est rediffusée toutes les 300 ms avec la même
estampille ; chaque envoi HTTP a un délai de 1 s et 3 tentatives ; un jeton non envoyé est repris.
- **Interblocage** : la demande la plus ancienne reçoit un jeton de chaque détenteur, au plus tard à
la fin de son repas. Elle obtient donc deux jetons : pas de cycle d'attente.
- **Famine** : une demande reçue fait avancer l'horloge du receveur, dont les demandes suivantes
passent après. Toute demande devient la plus ancienne et finit servie, si les messages arrivent.

**Mesures** (`TokenConcurrencyTest`, 5 philosophes en mémoire, délais de 0 à 3 ms, 3 s ; 6 exécutions
sur un conteneur Linux à 4 cœurs) : 238 à 587 repas, écart max/min de 2,58 à 5,00 entre philosophes,
4,5 à 6,4 messages par repas, 0 violation. Le protocole reste sûr et vivant en vrai HTTP (5 applications),
avec un réseau lent (50 à 150 ms) et quand la première diffusion est perdue.

**Limites** :

- **Jeton dupliqué** : si le jeton arrive mais que la réponse HTTP est perdue, l'émetteur le reprend
et deux philosophes tiennent la même fourchette (scénario reproduit, absent de la suite de tests).
- **Équité** : pas de famine, mais un philosophe peut manger 5 fois plus qu'un autre. Une demande
satisfaite n'est jamais annulée chez les autres pairs : elle reste prioritaire et attire des jetons.
- Pas de nouvelle mesure dans le cluster depuis le passage aux fourchettes quelconques.

## 5. ZooKeeper et comparaison (partie 3.4)

Chaque fourchette est un verrou Curator `InterProcessMutex` sur `/forks/<i>` (nœuds éphémères
séquentiels, servis dans l'ordre d'arrivée). La fourchette de plus petit numéro est toujours prise en
premier, ce qui supprime l'interblocage. Comme le superviseur, cette solution utilise les fourchettes
voisines.

Avec 5 fourchettes, au plus 2 philosophes mangent en même temps, 2 s en moyenne : le débit ne peut pas
dépasser **1 repas par seconde**.


| Critère                    | Superviseur `WITH_LOCK`               | Jetons                   | ZooKeeper                                               |
| -------------------------- | ------------------------------------- | ------------------------ | ------------------------------------------------------- |
| Décision                   | centrale                              | répartie                 | déléguée à ZooKeeper                                    |
| Fourchettes                | voisines                              | quelconques              | voisines                                                |
| Débit dans le cluster      | ≈ 0,46 repas/s                        | non remesuré             | ≈ 0,94 repas/s                                          |
| Équité (max/min des repas) | 1,22                                  | 2,58 à 5,00 (en mémoire) | 1,19                                                    |
| Messages par repas         | ≥ 2 HTTP + refus 409                  | 4,5 à 6,4                | ≥ 6 opérations (estimation)                             |
| Panne d'un philosophe      | fourchettes bloquées                  | jetons perdus            | verrou libéré à l'arrêt ou à l'expiration de la session |
| Perte d'un message         | réponse perdue : fourchettes bloquées | jeton dupliqué possible  | gérée par le client ZooKeeper                           |
| Complexité                 | faible                                | élevée                   | faible                                                  |


Débits du cluster : une exécution (49 repas en ~106 s, 170 en ~3 min), à lire comme des ordres de
grandeur. L'attente active du superviseur explique une partie de l'écart avec ZooKeeper.

## 6. Tests (partie 4)

`bash mvnw verify` : **84 tests, 0 échec, 0 ignoré**, en environ 1 minute, sans service externe (Kafka
embarqué, serveur ZooKeeper de test).


| Type                         | Contenu                                                                                                                                           |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| Unitaires (JUnit 5, Mockito) | Lamport ; règles du protocole à jetons (diffusion, cession, priorité, retransmission, reprise de jeton) ; superviseur ; monitor ; partitionnement |
| Intégration (Spring Boot)    | superviseur en MockMvc et en HTTP ; 5 applications `token` ; philosophes → Kafka → monitor ; ZooKeeper ; master et workers                        |
| Concurrence                  | les 3 modes du superviseur ; jetons avec départ simultané et délais aléatoires                                                                    |
| Résilience                   | superviseur arrêté, en erreur ou lent ; réseau lent ; diffusion perdue ; pair injoignable ; worker en panne ou lent                               |


L'exclusion mutuelle est contrôlée par un registre propre au test (`ForkRegistry`, réservation par
CAS) ; un interblocage est transformé en échec par `assertTimeoutPreemptively`.

- **Vérifié** sur les exécutions : exclusion mutuelle, absence d'interblocage et de famine sur la durée
testée, relance des tâches Master-Worker, ordre de Lamport du tableau de bord.
- **Non prouvé** : un test n'explore que les entrelacements produits ; le cas « jeton livré, réponse
perdue » n'est pas testé.
- **À vérifier formellement** (TLA+, model checker, avec perte et duplication de messages) : un seul
détenteur par jeton et toute demande finalement servie, pour tous les entrelacements et tout N.

## 7. Master–Worker sur un graphe (partie 5)

Master et Workers sont des profils de la même application, déployés dans des pods dédiés.

- **Partitionnement** : `owner(v) = v mod k` ; une tâche contient les sommets d'une partition et les
arcs qui les touchent.
- **Pas de double comptage** : un arc frontière `(u, v)` va aux deux partitions, mais l'une ne compte
que `deg⁺(u)` et l'autre `deg⁻(v)`. Le Master vérifie `Σ deg⁻ = Σ deg⁺ = |E|`.
- **Accessibilité** : BFS distribué par tours ; les sommets externes atteints forment la frontière
suivante.
- **Pannes** : délai par tentative, relance sur un autre worker, worker fautif évité 5 s, réponse 503
après le nombre maximal de tentatives. Une tâche contient toutes ses données et le Master garde un
seul résultat par tâche : une réponse tardive n'est jamais comptée deux fois. Le calcul reste exact
après la suppression du pod `worker-1`.

**Performances** (minikube 6 CPU, moyenne de 3 exécutions, ms ; 0 worker = séquentiel ; résultats
toujours exacts) :


| Graphe                        | Degré : 0 / 1 / 2 / 3 workers | Accessibilité : 0 / 1 / 2 / 3 workers |
| ----------------------------- | ----------------------------- | ------------------------------------- |
| 10 000 sommets, 50 000 arcs   | 13,8 / 58,7 / 49,1 / 46,6     | 3,0 / 32,7 / 37,6 / 24,4              |
| 100 000 sommets, 500 000 arcs | 188,1 / 490,3 / 468,0 / 525,4 | 15,1 / 404,2 / 402,2 / 378,2          |


Le distribué est 2,5 à 4,3 fois plus lent pour le degré et 8 à 27 fois pour l'accessibilité ; ajouter
des workers n'apporte rien. Le calcul est léger, alors que toutes les arêtes sont sérialisées et
transférées (environ `(2 − 1/k)·|E|`, les arcs frontières partant deux fois) ; le BFS fait un
aller-retour par niveau ; les workers partagent les 6 CPU du même nœud.

## 8. Approche DevOps (partie 6)

- **Docker** : image multi-étapes (build Maven JDK 21, exécution JRE 21).
- **Kubernetes** : philosophes et workers en StatefulSet (identifiant = index du pod, DNS stables
pour `PEERS_URLS`) ; monitor, superviseur, master, Kafka (KRaft) et ZooKeeper en Deployment ;
stratégie choisie dans la ConfigMap `philosophers-config`.
- **Supervision et pannes** : sondes Actuator (démarrage, vie, disponibilité), `kubectl logs`,
historique et violations sur le monitor.
- **CI/CD** (GitHub Actions) : tests, image, cluster kind, déploiement et tests de fumée en mode
`supervisor-client`. Déploiement également validé sur minikube (13 pods).

## 9. Difficultés rencontrées et solutions apportées


| Difficulté                                                                                                               | Solution                                                                         |
| ------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------- |
| Une demande de jeton perdue au redémarrage n'était jamais renvoyée : 5 philosophes bloqués plus de 2 min dans le cluster | rediffusion périodique, délais et tentatives HTTP, reprise d'un jeton non envoyé |
| Le premier protocole n'utilisait que les fourchettes voisines                                                            | refonte : diffusion à tous, deux jetons quelconques                              |
| Jeton envoyé sur `/token/grant`, attendu sur `/token/receive`                                                            | chemin aligné sur `/token/grant`                                                 |
| Pas de sérialiseur JSON Kafka en profil `token`                                                                          | sérialiseur défini dans `application.yaml`                                       |
| Variables incohérentes (`TOTAL_FORKS`, `USE_LOCK`…)                                                                      | `SUPERVISOR_MODE` et `TOTAL_PHILOSOPHERS` partout                                |
| Kubernetes injecte `KAFKA_PORT`, lu comme configuration par Kafka                                                        | `enableServiceLinks: false`                                                      |
| Le cluster kind de la CI ne pouvait pas accueillir les 13 pods                                                           | requêtes CPU réduites                                                            |
| Thread du philosophe non arrêté : jusqu'à 30 s pour arrêter un pod                                                       | `terminationGracePeriodSeconds: 5`                                               |
| En mode jetons, deux voisins à table étaient signalés à tort                                                             | `CHECK_NEIGHBORS=false` : alerte au-delà de N/2 philosophes à table              |


Pistes : version par jeton contre la duplication, annulation des demandes satisfaites, bail et délai
HTTP pour le superviseur, numéros de fourchette dans les événements, modes `token` et `zookeeper`
dans la CI.

## Annexes

- Installation et exécution : [`README.md`](../README.md)
- Sujet : [`projet.pdf`](projet.pdf)