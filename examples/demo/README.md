# reconcause demo

A small controller to see reconcause on a real cluster. It runs on your machine with your
kubeconfig; nothing is deployed.

**Scope.** The cache only covers one namespace (`-namespace`, default `reconcause-demo`), and the
controller only acts on Deployments labeled `reconcause-demo=true`. For each one it keeps a child
ConfigMap `<name>-demo`. Your kubeconfig user needs get/list/watch on Deployments and
get/list/watch/create/update on ConfigMaps and Events in that namespace.

```sh
kubectl create namespace reconcause-demo
go run ./examples/demo --zap-log-level=debug     # from the repository root
# another kubeconfig: add --kubeconfig ~/.kube/other
```

Each run logs a `reconcile causes` line. Try:

| Do | Expect in the log |
|---|---|
| start the demo | existing labeled Deployments as `InitialList` |
| `kubectl -n reconcause-demo create deploy web --image=nginx`<br>`kubectl -n reconcause-demo label deploy web reconcause-demo=true` | `Update labels`, then the child ConfigMap `Create … self=true` |
| (a few seconds later) | `Update status by=kube-controller-manager` as the Deployment rolls out (some without `by=`: a second write in the same second, see Limits) |
| `kubectl -n reconcause-demo scale deploy web --replicas=2` | `Update spec`, then more status updates |
| `kubectl -n reconcause-demo create configmap cfg --from-literal=a=1`<br>`kubectl -n reconcause-demo label configmap cfg reconcause-demo/target=web` | a `ConfigMap/cfg Update labels` cause through `Watches` |
| `kubectl -n reconcause-demo annotate deploy web reconcause-demo/loop=true` | ten runs caused only by `ConfigMap/web-demo Update … self=true`; `reconcile loop detected` at the fifth (later if another controller's write lands in one of the runs: that run restarts the count) |
| `kubectl -n reconcause-demo get events --field-selector reason=ReconcileLoop` | a Warning on `configmap/web-demo` (the object whose writes loop), after a few seconds |
| loop again | `kubectl -n reconcause-demo delete configmap web-demo` resets the counter |
| `curl -s localhost:8080/metrics \| grep ^reconcause_` | `causes_total`, `self_triggered_total`, `loops_detected_total` |

Clean up: `kubectl delete namespace reconcause-demo`.
