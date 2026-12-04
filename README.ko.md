# reconcause

[![CI](https://github.com/spro1/reconcause/actions/workflows/ci.yml/badge.svg)](https://github.com/spro1/reconcause/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/spro1/reconcause.svg)](https://pkg.go.dev/github.com/spro1/reconcause)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

[English](README.md) | **한국어**

[controller-runtime](https://github.com/kubernetes-sigs/controller-runtime) Reconciler에게 **왜 불렸는지** 알려 줍니다. 어떤 오브젝트의 어떤 이벤트였는지, 어느 부분이 바뀌었는지, 누가 바꿨는지, 컨트롤러 자신의 쓰기가 되돌아온 것인지를 로그, Prometheus 메트릭, 테스트 단언으로 보여 줍니다. Reconcile 코드는 고치지 않습니다.

```
reconcile causes  count=2 self=2 causes=[
  "ConfigMap/web-child Create by=my-operator self=true (reconcileID 1254…)",
  "Deployment/web Update status by=my-operator self=true (reconcileID 1254…)"]
reconcile loop detected: each reconcile was triggered only by the previous one's writes
```

원인은 관측용입니다. 원인에 따라 Reconcile 로직을 분기하지 마세요. Reconcile은 레벨 트리거로 남아야 합니다.

내부 동작은 [docs/architecture.ko.md](docs/architecture.ko.md)에 있습니다.

## 설치

```sh
go get github.com/spro1/reconcause
```

OpenTelemetry 트레이싱은 별도 모듈이다: `go get github.com/spro1/reconcause/otel`.

## 사용법

```go
tr := reconcause.New(reconcause.Options{
    Controller: "widget",
    Scheme:     mgr.GetScheme(),
    RESTMapper: mgr.GetRESTMapper(), // Owns에 필요
})

err := ctrl.NewControllerManagedBy(mgr).
    Named("widget").
    For(&appv1.Widget{}, tr.For( /* 직접 쓰는 predicate */ )).
    Owns(&appsv1.Deployment{}, tr.Owns(&appv1.Widget{})).
    Watches(&corev1.ConfigMap{}, tr.Handler(handler.EnqueueRequestsFromMapFunc(mapConfigMap))).
    Complete(tr.Reconciler(&WidgetReconciler{
        Client: tr.Client(mgr.GetClient()), // 선택: 자기 유발을 정확히 판별
    }))
```

- 직접 쓰는 predicate는 별도의 `WithPredicates`가 아니라 `tr.For(...)` / `tr.Owns(...)`에 넘기세요. 빌더는 마지막 `WithPredicates`만 남깁니다.
- Reconcile 안에서 `reconcause.From(ctx)`로 원인을 읽을 수 있습니다.
- Reconcile마다 남는 로그는 `V(1)`, 루프 경고는 `V(0)`입니다.
- 배포 없이 실제 클러스터에서 확인하려면 [examples/demo](examples/demo)를 실행하세요.

## 원인

| Kind | 뜻 |
|---|---|
| `Event` | Create / Update / Delete / Generic. Update에는 바뀐 부분(`Changed`)이 붙습니다: spec, status, labels, annotations, finalizers, ownerRefs, deleting |
| `InitialList` | watch가 시작될 때 이미 있던 오브젝트 (매니저 재시작) |
| `Resync` | informer resync. 바뀐 것은 없음 |
| `RequeueAfter`, `Requeue`, `ErrorRetry` | 직전 Reconcile의 반환값 |
| `Unknown` | 추적하지 않는 경로로 큐에 들어옴 (채널 소스, 감싸지 않은 Watch) |

이벤트의 resourceVersion이 Reconcile 안에서 `tr.Client`로 한 쓰기의 결과와 같으면 `Self`가 true입니다. 그 resourceVersion을 이번 쓰기가 만들었다고 증명할 수 있는 쓰기만 셉니다: `Create`, 그리고 resourceVersion을 가진 오브젝트의 `Update`/`Patch`. resourceVersion 없이 한 쓰기(server-side apply, 무조건 Update)는 아무것도 바꾸지 않은 쓰기와 구별할 수 없어서 기록하지 않습니다. 이런 쓰기를 쓰거나 client 래퍼를 쓰지 않는다면 `Options.FieldManager`를 지정하세요. 그 manager 혼자 바꾼 변경을 `Self`로 표시하고 `SelfGuess`를 붙입니다.

**루프**는 각 Reconcile이 직전 Reconcile의 쓰기만으로 불린 사슬입니다. status 쓰기가 한 번 되돌아오는 것은 정상이라 세지 않습니다. 한 run에서 나온 쓰기 두 개의 메아리가 각각 따로 도는 것도 루프가 아닙니다. 다른 원인이 함께 섞인 run(예: 다른 컨트롤러의 status 갱신이 합쳐진 run)은 사슬을 끊고, 다음 자기 유발 run부터 다시 셉니다.

## 메트릭

`metrics.Registry`에 등록됩니다. 오브젝트 이름은 라벨에 넣지 않습니다.

| 메트릭 | 라벨 |
|---|---|
| `reconcause_causes_total` | controller, kind, source_kind, event, changed |
| `reconcause_self_triggered_total` | controller |
| `reconcause_coalesced_events` (히스토그램) | controller |
| `reconcause_loops_detected_total` | controller |
| `reconcause_dropped_total` | controller, reason |

## 테스트

```go
rec := reconcausetest.NewRecorder(tr) // mgr.Start 전에
// ... 오브젝트 생성, 수정 ...
rec.EventuallySettled(t, key, 5*time.Second)
rec.ExpectReconciles(t, key, reconcausetest.AtMost(2))
rec.ExpectNoSelfLoop(t, key)
```

충돌 재시도(원인이 `ErrorRetry`, `Requeue`, `Unknown`뿐인 run)를 `ExpectReconciles` 횟수에서 빼려면 `rec.IgnoreRetries = true`로 두세요.

## 한계

- `Managers`는 `metadata.managedFields`의 시각으로 알아내는데, 이 시각은 초 단위입니다. 같은 manager가 1초 안에 다시 쓰면 그 쓰기는 귀속되지 않습니다. Deployment 롤아웃 중에는 흔히 일어납니다. `TransformStripManagedFields`를 건 캐시에서는 manager 정보가 없습니다.
- `metadata.generation`이 없는 오브젝트(예: ConfigMap)는 데이터가 바뀌어도 `Changed`가 비어 있습니다. spec과 status를 싸게 구분할 방법이 없습니다.
- 낙관적 잠금 없이 오래된 오브젝트로 한 `Patch`가 아무것도 바꾸지 않았다면, 현재 resourceVersion을 돌려받는데 이 값은 다른 쓴 쪽의 것일 수 있습니다. 그 이벤트의 변경 manager에 이 컨트롤러의 이름이 없으면 일치를 무시합니다. 컨트롤러의 manager 이름은 쓰기에 넘긴 `client.FieldOwner`, `Options.FieldManager`, 또는 컨트롤러 자신의 `Create` 응답에서 얻습니다. 이름을 모르거나, 다른 쪽 쓰기가 managedFields 변화를 남기지 않았다면(1초 안의 반복 쓰기) 이 확인이 소용없습니다. `client.MergeFromWithOptimisticLock`을 쓰면 이 경우가 아예 생기지 않습니다.
- `AddAfter`로 큐에 넣는 핸들러는 원인을 즉시 기록합니다. 지연 시간 전에 돈 run이 그 원인을 소비하고, 지연된 run은 `Unknown`으로 보입니다.
- `tr.Client`를 거친 `Apply`(server-side apply configuration)와 `Delete`는 기록하지 않습니다. 그 메아리는 `FieldManager` 추정에 걸리지 않으면 `Self`가 아닙니다. 감싼 client는 `client.WithWatch`를 구현하지 않습니다.
- `tr.Client` 없이는, 추정된 자기 유발 run을 같은 키의 직전 run에 이어 붙여 루프를 판정합니다.
- 워커가 키를 꺼내는 순간에 기록된 이벤트는 그 run에 들어갈 수 있고, 그 이벤트 때문에 한 번 더 도는 run은 `Unknown`으로 보입니다.
- 기록된 원인은 키의 마지막 Reconcile로부터 TTL이 지나면 사라집니다(재시도 시각을 모르는 에러 재시도와 `Requeue`는 TTL을 한 번 더 받습니다). 그래서 대기 복제본(`EnableWarmup`)이나 한 번도 reconcile되지 않는 키가 TTL 분량을 넘어 메모리를 키우지 않습니다.
- 우선순위 큐(v0.23부터 기본값)에서는 requeue 대기 중에 온 이벤트가 대기 항목과 합쳐지므로, 그 requeue는 목록에 나오지 않습니다. 옛 큐에서는 requeue(`RequeueAfter`, 에러 재시도, `Requeue`)가 나중에 따로 돌고 `Unknown`으로 보입니다.
- `Owns`는 controller ownerReference만 따릅니다. `builder.MatchEveryOwner`를 쓴다면 `Watches(obj, tr.Handler(handler.EnqueueRequestForOwner(...)))`로 쓰세요.
- 메모리에는 상한이 있습니다: 키당 원인 16개, 키 10만 개, TTL 10분, 기억하는 쓰기 4096개 (모두 설정 가능). `Options.Disabled`를 켜면 모든 래퍼가 그대로 통과시킵니다.

controller-runtime v0.22 ~ v0.25에서 테스트했습니다. 라이브러리는 v0.21부터 컴파일됩니다.

## 트레이싱

`github.com/spro1/reconcause/otel` 모듈은 Reconcile마다 `reconcile` span을 시작하고 원인마다 이벤트를 하나씩 붙입니다. 별도 `go.mod`라서 본체 모듈은 OpenTelemetry에 의존하지 않습니다.

```go
import reconcauseotel "github.com/spro1/reconcause/otel"

Complete(tr.Reconciler(reconcauseotel.Reconciler(r, nil))) // nil = 전역 TracerProvider
```

## whyreconcile과 비교

[whyreconcile](https://github.com/arsenalzp/whyreconcile)도 같은 기본 문제를 풉니다. 2026-08 코드 기준입니다.

| | whyreconcile | reconcause |
|---|---|---|
| 이벤트, 바뀐 필드, requeue/에러 원인 | 예 | 예 |
| `Requeue`, resync, 초기 목록을 별도 원인으로 구분 | 아니오 | 예 |
| 누가 바꿨는지 (field manager) | 아니오 | 예 |
| 자기 유발 판별과 루프 경고 | 아니오 | 예 |
| Prometheus 메트릭, OpenTelemetry span | 아니오 | 예 |
| 테스트 단언 (`reconcausetest`) | 아니오 | 예 |
| 메모리 상한과 TTL | 아니오 | 예 |
| `Watches`에서 우선순위 큐의 우선순위 유지 | 아니오 (래퍼가 `AddWithOpts`를 가림) | 예 |

## 라이선스

Apache License 2.0. [LICENSE](LICENSE)를 보세요.
