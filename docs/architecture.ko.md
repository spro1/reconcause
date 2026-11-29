# 아키텍처

[English](architecture.md) | **한국어**

reconcause가 안에서 어떻게 동작하는지 설명합니다. 원인을 어디서 잡는지, 원인이 그것을 소비하는 Reconcile까지 어떻게 전달되는지, 설계를 왜 그렇게 정했는지를 다룹니다. 사용법은 [README](../README.ko.md)를 보세요.

## 1. 문제를 그림 하나로

controller-runtime은 Reconciler에 `reconcile.Request`(네임스페이스와 이름)만 넘깁니다. 이 요청을 큐에 넣은 이벤트는 일부러 버리고, 같은 키에 대한 이벤트 여러 개는 workqueue에서 하나로 합칩니다. reconcause는 원인을 큐 **옆에** 같은 요청 키로 기록해 두었다가, 그 키를 꺼낸 Reconcile에 모은 목록을 넘깁니다.

```mermaid
flowchart LR
    subgraph informers["Informer 고루틴"]
        E[Watch 이벤트]
    end
    subgraph capture["캡처 (informer 고루틴)"]
        P["기록 predicate<br/>For / Owns"]
        H["watchHandler + 기록 큐<br/>Watches"]
    end
    S[("store<br/>키별 원인, 대기 중인 requeue,<br/>자기 유발 체인")]
    Q[[workqueue<br/>우선순위 큐]]
    subgraph worker["워커 고루틴"]
        W["Reconciler 래퍼<br/>begin / finish"]
        U[사용자 Reconciler]
    end
    C["client 래퍼"] --> SW[("selfWrites<br/>(uid, rv) → reconcileID")]

    E --> P --> S
    P -.->|빌더의 핸들러| Q
    E --> H --> S
    H --> Q
    Q --> W
    S <--> W
    SW --> W
    W --> U
    U --> C
    W --> O["로그 · 메트릭 · From(ctx)<br/>Subscribe → reconcausetest, otel"]
```

## 2. 구성 요소

| 파일 | 구성 요소 | 실행 위치 | 역할 |
|---|---|---|---|
| `cause.go` | `Cause`, `Kind`, `ChangeSet`, `From` | – | 데이터 모델. `ChangeSet`은 비트마스크라서 `changed` 메트릭 라벨 값의 종류가 제한됨 |
| `classify.go` | `classify` | informer | 순수 함수: 이벤트 하나 → `Cause` 하나. 얕은 비교만 함 |
| `predicate.go` | `Tracker.For`, `Tracker.Owns` | informer | 기록만 하고 항상 true를 돌려주는 predicate. 사용자 predicate 뒤에 붙음 |
| `handler.go` | `TypedTracker.Handler` | informer | `Watches` 핸들러를 감싸고, 실제로 Add된 요청마다 기록하는 큐를 안쪽 핸들러에 넘김 |
| `store.go` | `store` | 양쪽 | 요청 → 항목의 상한 있는 맵. 뮤텍스 하나, 고루틴 없음 |
| `tracker.go` | `TypedTracker.Reconciler`, `Options`, `Record` | 워커 | 원인을 꺼내고, 자기 유발을 판정하고, 보고하고, 반환값으로 다음 원인을 기록 |
| `client.go` | `TypedTracker.Client`, `selfWrites` | 워커 | Reconcile 안에서 일어난 쓰기를 기억 |
| `metrics.go` | Prometheus 수집기 | 워커 | controller-runtime의 `metrics.Registry`에 등록 |
| `reconcausetest/` | `Recorder` | 테스트 | `Record`를 구독해 횟수와 루프를 단언 |
| `otel/` | `otel.Reconciler` | 워커 | 별도 모듈. Reconcile마다 span 하나, 원인마다 이벤트 하나 |

`TypedTracker[R]`은 어떤 요청 타입이든 다룹니다(`reconcile.TypedReconciler[R]`, 예: 멀티클러스터). `Tracker`는 `reconcile.Request` 전용이고, `For`와 `Owns`는 오브젝트에서 요청을 계산해야 해서 여기에만 있습니다.

## 3. 원인 하나의 일생

```mermaid
sequenceDiagram
    participant I as Informer
    participant R as 기록 predicate / 핸들러
    participant S as store
    participant Q as workqueue
    participant W as Reconciler 래퍼
    participant U as 사용자 Reconciler
    participant C as client 래퍼

    I->>R: Update(old, new)
    R->>R: classify → Cause{Event, Changed, Managers, uid, rv}
    R->>S: add(key, cause)
    R->>Q: Add(key)   (항상 저장 뒤에)
    Q->>W: Reconcile(key)
    W->>S: take(key) → 원인 목록 (+ 대기 중인 requeue)
    W->>W: resolveSelf: (uid, rv)가 selfWrites에 있는가?
    W->>S: selfDepth(key, reconcileID, causes)
    W->>W: report: V(1) 로그, 메트릭, 루프 경고
    W->>U: Reconcile(원인이 든 ctx)
    U->>C: Status().Update(obj)
    C->>C: rv가 바뀜 → selfWrites[(uid, rv)] = reconcileID
    U-->>W: Result / error / panic
    W->>S: setPending(다음 원인, 예정 시각)
    W->>W: 구독자에게 Record 전달
```

### 3.1 캡처 지점

| 빌더 호출 | 캡처 방법 | 이유 |
|---|---|---|
| `For(obj, tr.For(...))` | 기록 predicate, 키 = 그 오브젝트 | 빌더가 핸들러를 안에서 만들어 감쌀 수 없음 |
| `Owns(obj, tr.Owns(owner, ...))` | 기록 predicate, 키 = controller 소유자 (old와 new 양쪽) | 같은 이유. 키는 `handler.EnqueueRequestForOwner`와 똑같이 계산하며, 소유자가 클러스터 범위면 네임스페이스를 비움 (`Options.RESTMapper`로 확인) |
| `Watches(obj, tr.Handler(h))` | 핸들러 래퍼 + 기록 큐 | `h`가 실제로 넣은 요청만 기록하므로 map 함수를 다시 돌리지 않음 |

빌더는 전역 predicate를 먼저, watch별 predicate를 뒤에 두고, 처음 `false`가 나오면 멈춥니다. 기록 predicate는 맨 뒤에 붙으므로 실제로 큐에 들어갈 이벤트만 봅니다.

### 3.2 큐에 넣기 전에 기록

모든 캡처 경로는 요청이 큐에 닿기 **전에** store에 씁니다. 순서가 반대면 `Add`와 store 쓰기 사이에 워커가 키를 꺼내 원인을 못 볼 수 있습니다. Reconcile이 도는 중에 도착한 원인은 store에 남아 다음 run의 몫이 됩니다.

### 3.3 우선순위 큐 유지

controller-runtime(v0.23 이상)은 기본으로 우선순위 큐를 씁니다. 본체 핸들러는 큐를 `priorityqueue.PriorityQueue`로 타입 단언해서 초기 목록과 resync 이벤트의 우선순위를 낮추고, 단언이 실패하면 조용히 일반 `Add`로 내려갑니다. 그래서 핸들러 래퍼는 실제 큐가 우선순위 큐면 `recordingPQ`(`AddWithOpts`와 `GetWithPriority` 구현)를, 아니면 `recordingQueue`를 돌려줍니다.

## 4. 분류

`classify`는 다음 규칙을 차례로 적용합니다(`classify_test.go`의 표가 규칙마다 한 줄씩 확인합니다).

1. `IsInInitialList`인 Create → `InitialList`
2. resourceVersion이 같은 Update → `Resync`
3. 그 밖의 Update → `Event`, `Changed` 비트는 `spec`(generation 변경), `labels`, `annotations`, `finalizers`, `ownerRefs`, `deleting`(deletionTimestamp가 새로 생김). 비트가 하나도 없고 `generation > 0`이면 `status`. generation이 없으면 비워 둠(구분 불가).
4. Create, Delete, Generic → `Event`

`Managers`는 managedFields 항목 중 새로 생겼거나 시각이 바뀐 것의 manager 이름입니다. `FieldsV1`은 비교하지 않습니다. GVK는 Go 타입마다 한 번 scheme으로 계산해 `sync.Map`에 둡니다.

## 5. 자기 유발 판별

client 래퍼는 `Create`, `Update`, `Patch`(`Status()`, `SubResource()` 경유 포함)가 성공하면 `(uid, resourceVersion) → reconcileID`를 기록합니다. 단, 그 resourceVersion을 이번 쓰기가 만들었다고 **증명할 수 있을 때만** 기록합니다. 아무것도 바꾸지 않은 쓰기는 현재 resourceVersion을 돌려받는데, 그 값은 마지막으로 쓴 쪽의 것이라, 기록하면 그 쓰기의 이벤트를 이번 쓰기가 만든 것으로 잘못 표시하게 됩니다. 그래서 규칙은 다음과 같습니다.

| 쓰기 | 기록하는 경우 |
|---|---|
| `Create` | 성공하면 항상 |
| resourceVersion을 가진 오브젝트의 `Update` / `Patch` | 돌려받은 resourceVersion이 보낸 값과 다를 때 |
| resourceVersion 없는 `Update` / `Patch` (server-side apply, 무조건 Update) | 기록하지 않음. 아무것도 바꾸지 않은 쓰기와 구별할 수 없으므로 `FieldManager` 추정에 맡김 |

resourceVersion을 가진 `Update`는 오브젝트가 아직 그 버전일 때만 API 서버가 받아 주므로 안전합니다. 일반 `MergeFrom` 패치는 잠금이 없습니다. 캐시의 오브젝트가 오래됐고 패치가 아무것도 바꾸지 않았다면, 다른 쓴 쪽의 resourceVersion을 돌려받아 기록하게 됩니다.

그래서 Reconcile이 일치를 판정할 때 이벤트의 변경 manager로 한 번 더 확인합니다. 다른 쓴 쪽의 이벤트에는 그쪽 manager 이름이 찍힙니다. 이벤트에 manager가 있는데 이 컨트롤러의 이름이 없으면 우리 쓰기가 아닙니다. 컨트롤러의 manager 이름은 다음 순서로 정합니다.

1. 그 쓰기에 넘긴 `client.FieldOwner`
2. `Options.FieldManager`
3. `Create` 응답에 찍힌 유일한 manager (API 서버가 이 client에 기본으로 붙이는 이름)

이름을 모르거나 이벤트에 manager가 없으면(managedFields 시각은 초 단위라 1초 안의 반복 쓰기는 변화가 안 보임) 일치를 믿습니다. `MergeFromWithOptimisticLock`을 쓰면 이 경우가 아예 생기지 않습니다. envtest 시나리오 `stale no-op patch is not self`가 실제 API 서버에서 이 경쟁을 재현합니다.

대조는 이벤트가 도착할 때가 아니라 Reconcile이 **시작할 때** 합니다. watch 이벤트가 그것을 만든 쓰기 호출의 응답보다 먼저 informer에 도착할 수 있기 때문입니다.

client 래퍼가 없으면 `Options.FieldManager`로 추정합니다. 그 이름의 manager 혼자 바꾼 변경을 `Self`로 표시하고 `SelfGuess`를 붙입니다.

`selfWrites`는 크기가 고정된 원형 버퍼(기본 4096)와 맵입니다. 가장 먼저 넣은 쓰기부터 지웁니다.

## 6. 루프 감지

"자기 유발만으로 된 run이 연달아 몇 번"으로 세면 틀립니다. 자식 생성과 status 갱신을 같이 한 run 하나가 메아리를 두 개 만들고, 그 둘이 따로 돌 수 있기 때문입니다. 그래서 reconcause는 **체인 깊이**를 씁니다.

```mermaid
flowchart LR
    A["run A<br/>사용자 수정<br/>깊이 0"] -->|status 씀| B["run B<br/>self<br/>깊이 1"]
    A -->|자식 생성| B2["run B'<br/>self<br/>깊이 1"]
    B -->|또 씀| C["run C<br/>self<br/>깊이 2"]
    C -->|또 씀| D["run D<br/>self<br/>깊이 3 = LoopThreshold<br/>(여기서는 3, 기본 5) → 경고"]
```

- 원인이 전부 `Self`인 run의 깊이는 그 쓰기를 한 run 중 가장 깊은 것 + 1입니다(그 키의 최근 8개 run에서 `SelfReconcileID`로 찾음). 추정된 원인은 쓴 run의 ID가 없어서, 그 키의 직전 run에 이어 붙입니다.
- 자기 유발이 아닌 원인이 하나라도 있으면 깊이는 0으로 돌아갑니다.
- `LoopWindow`(1분)보다 오래된 체인은 처음부터 다시 셉니다. 느린 주기적 쓰기는 루프가 아닙니다.
- 깊이가 `LoopThreshold`(기본 5, 최소 2)에 닿으면 경고 로그를 남기고 `reconcause_loops_detected_total`을 올립니다. `Options.Recorder`가 있으면 reconcile 대상 오브젝트에 Warning Event를 남깁니다.

`reconcausetest.ExpectNoSelfLoop`는 `SelfDepth >= 2`인 run이 하나라도 있으면 실패합니다.

## 7. requeue 원인

사용자 Reconcile이 끝나면 래퍼가 그 키에 **대기 원인** 하나를 저장합니다.

| 결과 | 대기 원인 | 예정 시각 |
|---|---|---|
| 종료가 아닌 에러, 또는 panic | `ErrorRetry` | 모름 (rate limiter가 정함) |
| `RequeueAfter: d` | `RequeueAfter` | 지금 + d |
| `Requeue: true` | `Requeue` | 모름 |
| `TerminalError`, 또는 아무것도 없음 | 없음 | – |

우선순위 큐는 키마다 항목을 하나만 두고 가장 이른 준비 시각을 씁니다. 그래서 `RequeueAfter` 대기 중에 온 이벤트는 대기 항목과 합쳐집니다. 그러므로 다음 Reconcile이 대기 원인을 항상 소비하되, 예정 시각이 지났거나 다른 원인이 없을 때만 목록에 넣습니다. 이 마무리 처리는 `defer`로 실행되므로 Reconcile이 panic해도 빠지지 않습니다. controller-runtime은 panic을 복구한 뒤 rate limit을 걸어 다시 넣으므로, 이 경우 `ErrorRetry`로 기록합니다.

## 8. 메모리 상한

| 상한 | 기본값 | 넘쳤을 때 |
|---|---|---|
| 키당 원인 | 16 | 가장 오래된 것을 버림, `dropped_total{reason="max_causes"}`, 버린 수를 로그에 표시 |
| 큐 대기 | TTL | TTL이 지나도록 큐에서 기다린 키의 원인은 버림, `dropped_total{reason="ttl"}`. TTL은 최악의 큐 대기 시간보다 길게 두세요 |
| 키 수 | 100,000 | 새 키는 기록하지 않음, `dropped_total{reason="max_keys"}` |
| TTL | 키의 마지막 Reconcile로부터 10분. 대기 중인 requeue가 있으면 그 예정 시각까지, 시각을 모르면(에러 재시도, `Requeue`) TTL을 한 번 더 | 항목 삭제 |
| 기억하는 쓰기 | 4096 | 가장 오래된 것부터 지움 |
| 체인 기억 | 키당 8개 run | 가장 오래된 것부터 잊음 |

TTL은 마지막 이벤트가 아니라 마지막 Reconcile(또는 대기 중인 requeue의 예정 시각)부터 잽니다. warmup을 켠 대기 복제본처럼 아무도 reconcile하지 않는 키는 이벤트가 계속 와도 만료됩니다. 만료 처리는 store 호출 안에서 최대 TTL/2마다 한 번 돌므로, 멈춰야 할 백그라운드 고루틴이 없습니다.

## 9. 동시성

- predicate와 핸들러는 informer 고루틴에서, Reconciler 래퍼와 client 래퍼는 워커에서 돕니다.
- `store`와 `selfWrites`는 각각 뮤텍스 하나를 씁니다. 잠그는 구간은 맵 조회와 작은 슬라이스 연산뿐입니다.
- GVK 캐시는 `sync.Map`입니다. 구독자 목록은 뮤텍스 안에서 복사한 뒤 호출합니다.
- context에는 원인 목록의 얕은 복사본이 들어가므로, Reconciler가 구독자에게 가는 목록의 순서나 항목을 바꿀 수 없습니다. `Managers` 슬라이스는 공유되므로 읽기 전용으로 다루세요.
- 동시성 store 테스트를 포함해 모든 테스트를 `-race`로 돌립니다.

## 10. 성능

informer 고루틴은 매니저 안의 모든 컨트롤러가 같이 쓰므로 캡처 경로는 가벼워야 합니다. Apple silicon, Go 1.27에서 잰 값입니다(`go test -bench .`).

| 경로 | 시간 | 할당 |
|---|---|---|
| `classify` (status 갱신) | 약 85 ns | 0 |
| `store.add` | 약 20 ns | 0 |
| `For` predicate 전체, Update 이벤트 | 약 200 ns | 1 |

Reconcile마다 남기는 로그 문자열은 `V(1)`이 켜졌을 때만 만듭니다. `Options.Disabled`를 켜면 모든 래퍼가 인자를 그대로 돌려줍니다.

## 11. 테스트와 호환성

| 층 | 방법 |
|---|---|
| 분류 | 규칙마다 한 줄인 테이블 테스트 |
| store | 상한, TTL, 대기 requeue 규칙, 체인 깊이, `-race` 동시성 |
| 래퍼 | `Watches`에서 우선순위 유지, 큐에 넣기 전 기록, 소유자 키(네임스페이스 범위와 클러스터 범위), panic 경로, 아무것도 바꾸지 않은 쓰기, 서브리소스 쓰기 |
| 통합 | 실제 API 서버를 띄우는 envtest: 생성, spec 변경, 자식 변경, `Watches`, `RequeueAfter`, 자기 루프, 오래된 사본의 무변경 패치, 재시작(초기 목록) |
| OTel | `tracetest`로 Reconcile마다 span과 원인 이벤트 확인 |

CI는 controller-runtime v0.22, v0.23, v0.24, v0.25에서 전체 테스트를 돌립니다. v0.22는 옛 큐가 기본값이라 그 작업이 우선순위 큐가 아닌 경로도 확인합니다. 그보다 옛 버전은 `CreateEvent.IsInInitialList`가 없거나(v0.20), 테스트에서 `AddOpts.Priority` 타입이 맞지 않습니다(v0.21).

## 12. 알려진 한계

README의 [한계](../README.ko.md#한계) 절을 보세요. 그중 구조에서 나오는 두 가지는 다음과 같습니다.

- `AddAfter`를 부르는 핸들러는 원인을 호출 시점에 기록하므로, 지연 시간 전에 돈 run이 그 원인을 소비하고 지연된 run은 `Unknown`으로 보입니다.
- 원인은 큐 항목이 아니라 키로 run에 대응됩니다. store 쓰기와 `Add` 사이에 워커가 키를 꺼내면 그 이벤트는 그 run에 들어가고, 그 이벤트 때문에 한 번 더 도는 run은 `Unknown`으로 보입니다.
- 옛(우선순위가 아닌) 큐에서는, 먼저 이벤트로 돈 run 뒤에 따로 도는 requeue(`RequeueAfter`, 에러 재시도, `Requeue`) run이 `Unknown`으로 보입니다. `AddWithOpts`를 보는 큐 래퍼로 고칠 수 있지만, 컨트롤러의 큐를 통째로 바꾸지 않으려고 넣지 않았습니다.

배경과 결정 기록: [reconcause-design.md](reconcause-design.md)(최초 설계)와 [reconcause-impl.md](reconcause-impl.md)(구현 설계와 리뷰 기록).
