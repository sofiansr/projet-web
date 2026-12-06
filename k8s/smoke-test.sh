#!/usr/bin/env bash
# Tests de fumée après « kubectl apply -f k8s/ » : les services répondent-ils vraiment ?
# Utilisé par la CI (cluster kind) et en local (minikube, kind, Docker Desktop).
set -euo pipefail

TIMEOUT=${TIMEOUT:-300s}

echo "== Attente des déploiements (max $TIMEOUT)"
for d in zookeeper kafka monitor supervisor master; do
  kubectl rollout status deployment/$d --timeout="$TIMEOUT"
done
for s in philosopher worker; do
  kubectl rollout status statefulset/$s --timeout="$TIMEOUT"
done

# Accès aux services depuis la machine, sans dépendre d'un NodePort ou d'un Ingress
kubectl port-forward svc/master 18080:8080 >/dev/null 2>&1 &
PF_MASTER=$!
kubectl port-forward svc/monitor 18081:8080 >/dev/null 2>&1 &
PF_MONITOR=$!
trap 'kill $PF_MASTER $PF_MONITOR 2>/dev/null || true' EXIT
sleep 3

# Réponse stockée avant le grep : avec pipefail, « curl | grep -q » peut échouer à tort (SIGPIPE).
post() { curl -fsS -X POST -H 'Content-Type: application/json' -d "$GRAPH" "$1"; }

GRAPH='{"nodes":[],"edges":[{"from":0,"to":1},{"from":1,"to":2},{"from":2,"to":3},{"from":3,"to":0},{"from":1,"to":3}]}'

echo "== Master-Worker : degré distribué sur les 3 workers"
R=$(post http://localhost:18080/graph/degree)
grep -q '"consistent":true' <<<"$R"
echo "   OK"

echo "== Master-Worker : accessibilité 0 -> 3"
R=$(post "http://localhost:18080/graph/reachable?s=0&t=3")
grep -q '"reachable":true' <<<"$R"
echo "   OK"

echo "== Philosophes -> Kafka -> monitor : un repas doit apparaître sur le dashboard"
for i in $(seq 1 60); do
  R=$(curl -fsS http://localhost:18081/dashboard || true)
  if grep -q '"EATING"' <<<"$R"; then
    echo "   OK (après ${i}x5 s)"
    break
  fi
  if [ "$i" = 60 ]; then echo "   ÉCHEC : aucun événement EATING en 5 min"; exit 1; fi
  sleep 5
done

echo "== Monitor : aucune violation d'exclusion mutuelle (superviseur WITH_LOCK)"
R=$(curl -fsS http://localhost:18081/dashboard/violations)
[ "$R" = "[]" ] || { echo "   ÉCHEC : $R"; exit 1; }
echo "   OK"

echo "== Résilience : suppression du pod worker-1 puis nouveau calcul"
# On attend la disparition du pod : son remplaçant n'est pas encore prêt pendant le calcul.
kubectl delete pod worker-1
R=$(post http://localhost:18080/graph/degree)
grep -q '"consistent":true' <<<"$R"
echo "   OK : résultat exact malgré la panne"

echo "Tous les tests de fumée sont passés."
