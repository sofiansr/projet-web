# Le dîner des philosophes en microservices

Projet Spring Boot : philosophes en microservices coordonnés par un superviseur, par un protocole à
jetons ou par ZooKeeper, observés via Kafka, plus un calcul distribué Master–Worker sur un graphe.

- Sujet : [`docs/projet.pdf`](docs/projet.pdf)
- Rapport technique : [`docs/rapport.md`](docs/rapport.md)

Une seule application et une seule image Docker : le rôle d'une instance est choisi par son profil
Spring (`monitor`, `supervisor`, `naive`, `supervisor-client`, `token`, `zookeeper`, `master`, `worker`).

## Prérequis

- Java 21
- Docker et Docker Compose
- Pour Kubernetes : minikube ou kind (Kubernetes ≥ 1.28) et kubectl

## Tests

```bash
bash mvnw verify
```

Sous Windows : `mvnw.cmd verify`. Aucun service externe n'est nécessaire (Kafka et ZooKeeper sont embarqués dans les tests).

## Lancer avec Docker Compose

```bash
docker compose up --build
```

Variables (en ligne de commande ou dans un fichier `.env`) :

| Variable | Valeurs | Défaut |
|---|---|---|
| `PHILOSOPHER_MODE` | `naive`, `supervisor-client`, `token`, `zookeeper` | `token` |
| `SUPERVISOR_MODE` | `ONE_BY_ONE`, `NO_LOCK`, `WITH_LOCK` | `WITH_LOCK` |
| `CHECK_NEIGHBORS` | `true` (fourchettes voisines), `false` (mode `token`) | `false` |

Exemple avec le superviseur :

```bash
PHILOSOPHER_MODE=supervisor-client CHECK_NEIGHBORS=true docker compose up --build
```

Pour ajouter le Master et deux Workers :

```bash
docker compose --profile graph up --build
```

| Service | Adresse |
|---|---|
| monitor | http://localhost:8080/dashboard |
| superviseur | http://localhost:8089 |
| philosophes P0 à P4 | http://localhost:8081 à 8085 |
| master | http://localhost:8090 |

## Déployer sur Kubernetes

```bash
docker build -t projet-web:latest .
```

```bash
minikube image load projet-web:latest
```

Avec kind, remplacer la commande précédente par `kind load docker-image projet-web:latest`.

```bash
kubectl apply -f k8s/
```

```bash
bash k8s/smoke-test.sh
```

Le monitor est exposé sur le NodePort 30080 et le master sur le NodePort 30081.

Pour changer de stratégie, modifier `PHILOSOPHER_PROFILES` (et `CHECK_NEIGHBORS`) dans la ConfigMap
de `k8s/deployment.yaml`, puis :

```bash
kubectl apply -f k8s/
```

```bash
kubectl rollout restart statefulset/philosopher deployment/monitor
```

## API principale

| Service | Endpoints |
|---|---|
| monitor | `GET /dashboard`, `GET /dashboard/violations` |
| superviseur | `POST /forks/acquire?philosopherId=i`, `POST /forks/release?philosopherId=i` |
| philosophe `token` | `POST /token/request`, `POST /token/grant`, `GET /token/status` |
| master | `POST /graph/degree`, `POST /graph/reachable?s=0&t=3`, `POST /graph/benchmark`, `GET /graph/generate` |

Exemple :

```bash
curl -X POST http://localhost:8090/graph/degree -H 'Content-Type: application/json' -d '{"nodes":[],"edges":[{"from":0,"to":1},{"from":1,"to":2}]}'
```
