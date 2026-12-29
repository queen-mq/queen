# Two sub-clusters with Docker Compose

A cluster with two leaders on one machine: sub-cluster 0 with three nodes, then sub-cluster 1 with
three more, added while the first one works. Use it to move a namespace, to send a transaction over
two logs, and to see what stops when nodes die. The walkthrough with the output to expect is on the
docs site: [Scale out with sub-clusters](https://queenmq.com/manage/sub-clusters/#try-it-on-your-laptop).

```bash
cd deploy/compose/sub-clusters
echo "QUEEN_RAFT_TOKEN=$(openssl rand -hex 32)" > .env
docker compose up -d --wait                  # sub-cluster 0
docker compose --profile sc1 up -d --wait    # and sub-cluster 1
```

Node M of sub-cluster N answers on `localhost:70NM`: 7001, 7002 and 7003, then 7011, 7012 and 7013,
API and dashboard alike. Any of the six takes any call. The ports are bound to 127.0.0.1 because the
broker port has no authentication of its own, and the raft port (7400) is not published at all.

`queenctl` is in the image:

```bash
queenctl() { docker compose exec sc0-1 queenctl "$@"; }
queenctl cluster status
```

## Move a namespace

```bash
queenctl queue configure scans --namespace tracking
queenctl push scans --partition parcel-9 --data '{"scan":1}'
queenctl cluster move tracking --to 1 --wait
curl -sD- -o /dev/null localhost:7001/api/v1/resources/queues/scans | grep x-queen-sub-cluster
```

The last line prints `x-queen-sub-cluster: 1`: you asked a node of sub-cluster 0, and sub-cluster 1
answered. `queenctl cluster moves` lists the move, and `queenctl cluster move-undo <id>` takes the
namespace back for an hour.

## Stop a sub-cluster

```bash
docker compose --profile sc1 stop sc1-1 sc1-2 sc1-3     # all of sub-cluster 1
docker compose --profile sc1 up -d --wait               # start it again
```

While it's down, `tracking` returns 503 and every namespace in sub-cluster 0 works as before.

## Clean up

```bash
docker compose --profile sc1 down -v     # removes the containers and the six volumes
```

Six containers on one host survive a process dying, not the host dying, so this file is for trying
sub-clusters out. For servers, see [step 1 to 3](https://queenmq.com/manage/sub-clusters/#1-make-your-cluster-sub-cluster-0)
of the docs page, or the [operator](https://queenmq.com/manage/operator/).
