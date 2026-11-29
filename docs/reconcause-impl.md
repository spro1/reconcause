# reconcause 구현 설계

- 작성일: 2026-11-29
- 기준 문서: `reconcause-design.md` (같은 폴더). 절 번호는 그 문서를 가리킵니다.
- 확인한 소스: controller-runtime v0.25.3, `arsenalzp/whyreconcile` HEAD (2026-08-18 푸시)
- 범위: 첫 공개분(v0.1 + v0.2)을 코드로 옮길 수 있는 수준의 타입, 알고리즘, 작업 순서

## 1. 소스를 읽고 확정한 것

### 1.1 controller-runtime v0.25.3

| 설계 문서의 가정 | 확인 결과 | 위치 |
|---|---|---|
| For 수준 predicate는 전역 predicate 뒤에 붙는다 | 맞음. `globalPredicates` 다음에 `forInput.predicates`를 붙임. Owns, Watches도 같음 | `pkg/builder/controller.go:321-322, 349-350, 366-367` |
| Create 이벤트에 초기 목록 표시가 있다 | 맞음. `TypedCreateEvent.IsInInitialList` | `pkg/event/event.go:45` |
| resync는 old와 new의 resourceVersion이 같다 | 맞음. 본체도 같은 조건으로 낮은 우선순위를 줌 | `pkg/handler/eventhandler.go:164` |
| 핸들러가 큐를 `PriorityQueue`로 타입 단언한다 | 맞음. 단언이 실패하면 조용히 일반 `Add`로 내려감 | `pkg/handler/eventhandler.go:118-135, 219, 235` |
| 우선순위 큐는 선택 사항이다 | **틀림. 기본값이 켜짐**(`ptr.Deref(UsePriorityQueue, true)`). 컨트롤러 내부 큐 타입도 항상 `PriorityQueue`이고, 일반 큐는 내부 래퍼로 감쌈 | `pkg/controller/controller.go:272-281`, `pkg/internal/controller/controller.go:119, 341` |
| reconcileID를 context에서 읽을 수 있다 | 맞음. `controller.ReconcileIDFromContext` | `pkg/controller/controller.go:310` |
| requeue 경로 | 에러와 `Requeue`는 `AddWithOpts{RateLimited: true}`, `RequeueAfter`는 `AddWithOpts{After: d}`. `TerminalError`는 다시 넣지 않음 | `pkg/internal/controller/controller.go:487-515` |

우선순위 큐가 기본값이므로 큐를 감싸는 타입은 처음부터 `PriorityQueue`를 구현해야 합니다. 설계 문서 5.3의 "주의"는 선택 사항이 아니라 필수 조건입니다.

### 1.2 whyreconcile

스타 8개, 마지막 푸시 2026-08-18, 테스트를 뺀 코드 약 1,300줄, controller-runtime v0.24.1 기준입니다.

설계 문서 0절의 "하지 않는 것" 여섯 가지 중 두 가지는 사실과 다릅니다.

| 0절의 주장 | 실제 |
|---|---|
| requeue, 에러 재시도를 원인으로 구분하지 않는다 | `ReconcileErrorRetry`와 `ReconcileRequeueAfter`는 기록함. `Requeue: true`, resync, 초기 목록은 구분하지 않음 |
| 어떤 필드가 바뀌었는지 모른다 | spec, status, metadata 항목 수준의 `ChangedFields`는 있음. field manager는 없음 |

나머지 넷(자기 유발 판별, 메트릭, 테스트 단언, 메모리 상한)은 실제로 없습니다. 저장소는 상한과 TTL이 없는 `map`입니다.

코드에서 찾은 결함: `QueueWrapper`가 `AddWithOpts`를 구현하지 않습니다(`analyzer/analyzer.go:36-131`). 이 래퍼를 안쪽 핸들러에 넘기므로(`analyzer/secondary_resource.go:40`) 본체의 타입 단언이 실패하고, 초기 목록과 resync 이벤트의 낮은 우선순위가 사라집니다. 실행해서 재현한 것은 아니고 코드를 읽고 판단한 것입니다.

## 2. 12절 결정 항목에 대한 권고

| # | 항목 | 권고 | 이유 |
|---|---|---|---|
| 1 | 새로 만들지, 기여할지 | **새로 만든다** | 원인 종류가 "Primary/Secondary/External × 이벤트" 조합으로 타입에 박혀 있고, 저장소 인터페이스가 `Add`/`Take`뿐이라 자기 유발 판별, 지연 원인, 루프 상태를 넣으려면 공개 API를 대부분 바꿔야 함. 우선순위 큐 결함은 이슈로 알려 주면 됨 |
| 2 | 이름 | `reconcause` | 바꿀 이유를 찾지 못함 |
| 3 | client 래퍼 필수 여부 | 선택으로 둔다 | 없으면 field manager 이름으로 추정하고 `SelfGuess`로 표시 |
| 4 | 첫 공개 범위 | **v0.2** | v0.1 범위는 whyreconcile과 거의 겹침. 자기 유발 판별과 메트릭이 있어야 따로 존재할 이유가 생김 |

아래 설계는 이 권고를 전제로 합니다. 1번을 "기여"로 정하면 4~7절은 쓸 수 없습니다.

## 3. 설계 문서에서 바꾸는 것

| # | 설계 문서 | 구현 | 이유 |
|---|---|---|---|
| A | `tr.NewQueue()` 큐 래퍼 (5.3) | **첫 공개분에서 뺀다** | 큐 래퍼가 주는 것은 Unknown 판정과 합쳐진 수인데, 둘 다 Reconciler 래퍼에서 "꺼낸 원인이 0개"와 "꺼낸 원인 수"로 얻을 수 있음. 컨트롤러의 큐를 통째로 바꾸는 위험을 지지 않아도 됨. 5.4절의 한계가 문제가 되면 그때 넣음 |
| B | 자기 유발을 이벤트 수신 시점에 판정 (4.3) | **Reconcile 시작 시점에 판정** | watch 이벤트가 쓰기 호출의 응답보다 먼저 도착할 수 있음. 수신 시점에 판정하면 이 경우 `Self=false`가 됨. 원인에는 resourceVersion만 적어 두고, 꺼낼 때 대조함 |
| C | `New(Options{Controller})` (3절) | `Options.Scheme`을 추가 | 캐시에서 온 타입 오브젝트는 `TypeMeta`가 비어 있어 GVK를 알려면 scheme이 필요함. `Owns()`가 부모 종류를 대조할 때도 필요함 |
| D | `tr.For()` (3절) | `tr.For(preds ...predicate.Predicate)` | 사용자가 같은 `For()` 호출에 자기 predicate를 함께 넣으면 순서가 인자 순서로 정해짐. 기록 predicate가 마지막에 오도록 직접 받아서 뒤에 붙임. `Owns`도 같음 |
| E | 자기 유발은 Update 이벤트만 (4.3) | Create 이벤트도 포함 | 컨트롤러가 만든 자식의 Create 이벤트도 같은 방법으로 판별됨. 추가 비용 없음 |
| F | `Cause` 필드 (4절) | `After time.Duration`, `SelfGuess bool` 추가 | 3절 로그 예시의 "RequeueAfter 30s"와 4.3의 "추정임을 표시"를 담을 자리가 없음 |

## 4. 공개 API

```go
package reconcause

type Options struct {
    Controller   string          // 필수. 메트릭 라벨과 로그에 사용
    Scheme       *runtime.Scheme // 필수. mgr.GetScheme()
    FieldManager string          // 선택. client 래퍼 없이 자기 유발을 추정할 때 대조할 이름
    Disabled     bool            // true면 모든 래퍼가 인자를 그대로 돌려줌

    MaxCausesPerKey int           // 기본 16
    MaxKeys         int           // 기본 100_000
    TTL             time.Duration // 기본 10분
    SelfWrites      int           // 기본 4096
    LoopThreshold   int           // 기본 5
    LoopWindow      time.Duration // 기본 1분
    Recorder        record.EventRecorder // 선택. 루프 감지 시 Kubernetes Event
}

// 제네릭 본체. 저장소, 핸들러, Reconciler 래퍼가 여기에 있음
type TypedTracker[request comparable] struct{ /* ... */ }

func NewTyped[request comparable](o Options) *TypedTracker[request]
func (t *TypedTracker[request]) Handler(h handler.TypedEventHandler[client.Object, request]) handler.TypedEventHandler[client.Object, request]
func (t *TypedTracker[request]) Reconciler(r reconcile.TypedReconciler[request]) reconcile.TypedReconciler[request]
func (t *TypedTracker[request]) Client(c client.Client) client.Client
func (t *TypedTracker[request]) Subscribe(fn func(request, []Cause)) // 테스트 헬퍼가 사용

// reconcile.Request 전용. 오브젝트에서 키를 계산해야 하는 For, Owns는 여기에만 있음
type Tracker struct{ *TypedTracker[reconcile.Request] }

func New(o Options) *Tracker
func (t *Tracker) For(preds ...predicate.Predicate) builder.ForOption
func (t *Tracker) Owns(owner client.Object, preds ...predicate.Predicate) builder.OwnsOption

func From(ctx context.Context) []Cause
```

`Cause`는 설계 문서 4절 그대로이고 3절 F의 두 필드와 비공개 필드 `rv string`, `uid types.UID`(자기 유발 대조용)를 더합니다. `ChangeSet`은 `uint16` 비트마스크이고 `String()`이 `"status"`, `"labels+annotations"`처럼 돌려줍니다. 이 문자열이 메트릭의 `changed` 라벨 값입니다.

`Owns()`는 controller ownerReference만 봅니다. `builder.MatchEveryOwner`를 쓰는 컨트롤러는 `Watches(obj, tr.Handler(handler.EnqueueRequestForOwner(...)))` 형태로 써야 하고, README에 적습니다.

## 5. 내부 설계

### 5.1 저장소 (`store.go`)

```go
type store[request comparable] struct {
    mu        sync.Mutex
    keys      map[request]*entry
    lastSweep time.Time
    // 상한 값들
}

type entry struct {
    causes  []Cause   // 이벤트 원인. 상한 MaxCausesPerKey, 넘치면 가장 오래된 것을 버림
    delayed []delayed // requeue 원인. 5.4절
    dropped int       // 넘쳐서 버린 수. 꺼낼 때 함께 돌려주고 0으로 되돌림
    streak  int       // 자기 유발만으로 이어진 reconcile 수
    streakStart time.Time
    touched time.Time
}

func (s *store[R]) add(key R, c Cause)
func (s *store[R]) addDelayed(key R, c Cause, due time.Time) // due가 zero면 시점을 모름
func (s *store[R]) take(key R, now time.Time) (causes []Cause, dropped int)
func (s *store[R]) streakUpdate(key R, selfOnly bool, now time.Time) (fire bool)
```

- `take` 뒤에도 `entry`는 남깁니다. 루프 상태와 지연 원인이 들어 있기 때문입니다. 정리는 TTL이 합니다.
- TTL 정리는 고루틴 없이 합니다. `add`나 `take`가 불릴 때 마지막 정리로부터 `TTL/2`가 지났으면 맵을 한 번 훑어 `touched + TTL`이 지난 키를 지웁니다. 지연 원인이 남아 있는 키는 그 예정 시각에 TTL을 더한 때까지 남깁니다.
- 키 수가 `MaxKeys`에 닿으면 새 키의 원인은 기록하지 않고 `reconcause_dropped_total{reason="max_keys"}`를 올립니다.
- 뮤텍스는 하나입니다. 벤치마크에서 경합이 보이면 키 해시로 나눕니다. 코드에 `shortcut:` 주석으로 남깁니다.

### 5.2 캡처

**For, Owns (`predicate.go`)** — `predicate.Funcs` 하나가 네 이벤트에서 `classify`를 부르고 `store.add`를 한 뒤 항상 `true`를 돌려줍니다.

- For: 키는 오브젝트 자신의 이름과 네임스페이스. Update는 new 기준입니다.
- Owns: 오브젝트의 controller ownerReference가 `owner`의 Group, Kind와 같을 때만 부모 키로 기록합니다. Update는 old와 new 양쪽 부모에 기록합니다(본체의 `EnqueueRequestForOwner`와 같은 동작). 종류를 대조하지 않으면 이름이 같은 다른 종류의 부모가 있을 때 엉뚱한 키에 원인이 쌓입니다.

**Watches (`handler.go`)** — 핸들러 래퍼가 이벤트마다 `classify`로 원인을 만들고, 큐를 감싼 값을 안쪽 핸들러에 넘깁니다. 감싼 큐는 `Add`류가 불릴 때마다 그 요청 키로 `store.add`를 한 뒤 안쪽 큐로 넘깁니다.

```go
type causeQueue[R comparable] struct {
    workqueue.TypedRateLimitingInterface[R] // 나머지 메서드는 임베딩으로 통과
    rec func(R)
}
// Add, AddAfter, AddRateLimited 재정의

type causePriorityQueue[R comparable] struct {
    priorityqueue.PriorityQueue[R]
    rec func(R)
}
// 위 셋 + AddWithOpts 재정의
```

핸들러 래퍼는 받은 큐가 `PriorityQueue`면 `causePriorityQueue`를, 아니면 `causeQueue`를 만듭니다. v0.25에서는 항상 앞쪽입니다. 뒤쪽은 우선순위 큐가 없던 버전을 위한 것입니다.

### 5.3 분류 (`classify.go`)

순수 함수 `classify(kind EventType, old, new client.Object, initial bool) Cause`입니다. 설계 문서 4.1의 표를 위에서부터 차례로 적용합니다.

1. Create이고 `initial` → `InitialList`
2. Update이고 old, new의 resourceVersion이 같음 → `Resync`
3. 그 외 Update → `Event`. `Changed` 비트를 다음으로 채웁니다.
   - generation이 다름 → `Spec`
   - 라벨, 어노테이션, 파이널라이저, ownerReferences가 다름 → 해당 비트 (`maps.Equal`, `slices.Equal`)
   - deletionTimestamp가 새로 생김 → `Deleting`
   - 위 비트가 하나도 없고 `new.GetGeneration() > 0` → `Status`
   - 위 비트가 하나도 없고 generation이 0 → 비워 둠 (구분 불가)
4. Create, Delete, Generic → `Event`, `Changed` 없음

`Managers`: old와 new의 `managedFields`를 (manager, operation, subresource)로 짝지어, new에만 있거나 `Time`이 달라진 항목의 manager 이름을 모읍니다. `FieldsV1`은 비교하지 않습니다.

GVK: 오브젝트의 `GetObjectKind()`에 값이 있으면 그것을 쓰고, 없으면 `apiutil.GVKForObject` 결과를 `reflect.Type`별로 `sync.Map`에 넣어 두고 씁니다.

### 5.4 Reconciler 래퍼 (`reconciler.go`)

```
Reconcile(ctx, req):
  1. causes, dropped = store.take(req, now)
       - 이벤트 원인 전부
       - 지연 원인 중 due <= now 인 것
       - 이벤트 원인이 하나도 없으면, due를 모르는 지연 원인(Requeue, ErrorRetry)도 꺼냄
  2. 각 원인의 (uid, rv)를 자기 쓰기 기록과 대조해 Self, SelfReconcileID를 채움
     기록에 없고 Options.FieldManager가 Managers에 있으면 Self=true, SelfGuess=true
  3. causes가 비었으면 Unknown 원인 하나를 넣음
  4. 메트릭 갱신, V(1) 로그, store.streakUpdate → 루프면 경고 로그와 메트릭, Recorder가 있으면 Event
  5. ctx에 causes를 넣고 안쪽 Reconcile 호출
  6. 반환값을 다음 원인으로 기록 (큐에 다시 들어가기 전)
       err != nil 이고 TerminalError가 아님 → ErrorRetry, due 모름
       RequeueAfter > 0                     → RequeueAfter, due = now + d, After = d
       Requeue                              → Requeue, due 모름
  7. Subscribe로 등록된 함수 호출
```

지연 원인을 이벤트 원인과 따로 두는 이유: `RequeueAfter: 30s`를 돌려준 뒤 10초 만에 다른 이벤트로 Reconcile이 돌면, 그 실행의 원인에 RequeueAfter가 섞이면 안 됩니다. 20초 뒤 타이머가 실제로 울렸을 때 꺼내야 합니다.

한계: 에러 재시도의 backoff 시간은 큐 안의 rate limiter만 압니다. 그래서 "이벤트 원인이 없을 때만 꺼낸다"는 규칙으로 대신합니다. backoff 중에 이벤트가 와서 먼저 돌고, 그 뒤 backoff 타이머가 울리면 그 실행은 ErrorRetry로 맞게 표시됩니다. 다만 타이머가 울릴 때 같은 키가 이미 큐에 있어 합쳐지면 지연 원인이 남아, 나중의 Unknown 실행 하나가 ErrorRetry로 잘못 표시될 수 있습니다. 정확히 하려면 3절 A의 큐 래퍼로 `AddWithOpts`를 직접 봐야 합니다.

로그는 `log.FromContext(ctx).V(1)`에 한 줄로 냅니다. 본체가 controller, 오브젝트 키, reconcileID를 이미 붙여 주므로 `count`, `self`, `causes`(문자열 목록)만 더합니다. 문자열은 `V(1).Enabled()`일 때만 만듭니다.

### 5.5 자기 유발 판별 (`client.go`)

`client.Client`를 임베딩하고 `Create`, `Update`, `Patch`, `Status()`만 재정의합니다. `Status()`는 `Create`, `Update`, `Patch`를 재정의한 `SubResourceWriter`를 돌려줍니다.

- 호출이 성공하면 ctx에서 `controller.ReconcileIDFromContext`를 읽고, 값이 있으면 `(obj.GetUID(), obj.GetResourceVersion()) → reconcileID`를 기록합니다. Reconcile 밖에서 일어난 쓰기는 reconcileID가 없으므로 기록되지 않습니다.
- 기록은 크기가 고정된 원형 버퍼와 맵입니다. 가득 차면 가장 오래 전에 넣은 것을 지웁니다. 설계 문서는 LRU라고 했지만 조회가 순서를 바꿀 이유가 없어 넣은 순서로 지웁니다.
- `Apply`(apply configuration을 받는 쓰기)는 결과 resourceVersion을 꺼내는 방법을 확인하지 못해 첫 공개분에서는 기록하지 않습니다. 이 쓰기는 `FieldManager` 추정으로만 잡힙니다.

### 5.6 루프 감지

`store.streakUpdate`가 키별로 셉니다. 이번 실행의 원인이 하나 이상이고 전부 `Self`면 `streak`을 올리고, 아니면 0으로 되돌립니다. `streakStart`로부터 `LoopWindow`가 지났으면 1부터 다시 셉니다. `streak`이 `LoopThreshold`와 같아지는 순간에만 한 번 알립니다.

### 5.7 메트릭 (`metrics.go`)

설계 문서 6.1의 다섯 개를 그대로 `metrics.Registry`에 `init()`에서 등록합니다. `changed` 라벨 값은 `ChangeSet.String()`이고 비트가 7개라 조합 수에 상한이 있습니다.

### 5.8 테스트 헬퍼 (`reconcausetest/`)

`NewRecorder(tr)`가 `tr.Subscribe`로 키별 실행 기록(시각, 원인 목록)을 모읍니다.

- `EventuallySettled(t, key, timeout)`: 마지막 실행 뒤 조용한 구간(기본 500ms)이 지나면 통과, `timeout`까지 안 지나면 실패. 주기적 `RequeueAfter`를 쓰는 컨트롤러는 끝나지 않으므로, 원인이 `RequeueAfter`뿐인 실행은 세지 않는 옵션을 둡니다.
- `ExpectReconciles(t, key, AtMost(n))`, `ExpectNoSelfLoop(t, key)`: 모은 기록에 대한 단언입니다.

## 6. 파일과 작업 순서

각 단계는 앞 단계만 있으면 테스트할 수 있습니다.

| # | 파일 | 내용 | 검증 |
|---|---|---|---|
| 1 | `cause.go`, `classify.go` | `Cause`, `Kind`, `ChangeSet`, 분류 함수 | 5.3절의 줄마다 old/new 쌍을 둔 테이블 테스트. 벤치마크 |
| 2 | `store.go` | 5.1절 | 상한, TTL, 지연 원인 꺼내기 규칙. `-race` 동시성 테스트 |
| 3 | `tracker.go`, `predicate.go`, `handler.go` | `Options`, `New`, For/Owns/Handler | 가짜 큐로 "기록이 `Add`보다 먼저", "우선순위 큐면 `AddWithOpts`가 그대로 전달됨" 확인 |
| 4 | `reconciler.go`, `context.go` | 5.4절, `From(ctx)` | 가짜 Reconciler로 반환값별 다음 원인 확인 |
| 5 | envtest 통합 | 예제 컨트롤러로 시나리오 5종 (설계 문서 9절) | 여기까지가 v0.1 |
| 6 | `client.go` | 5.5절 | envtest: 자기 status 쓰기가 `Self=true`로 나오는지 |
| 7 | 루프 감지, `metrics.go` | 5.6, 5.7절 | envtest: 일부러 만든 status 루프가 감지되는지. `testutil.ToFloat64`로 메트릭 값 |
| 8 | `reconcausetest/` | 5.8절 | 5, 6, 7단계의 envtest를 이 헬퍼로 다시 씀 |
| 9 | CI | controller-runtime 최근 4개 마이너 매트릭스, 벤치마크 | 여기까지가 첫 공개분 |

설계 문서 7절 구조에서 빠지는 것은 `queue.go`(3절 A)이고, `reconcause/otel/`과 `examples/`는 v0.3으로 그대로 둡니다. 테스트 헬퍼는 v0.3에서 8단계로 당겼습니다. envtest 시나리오를 쓰는 데 필요하고, 0절에서 가장 분명한 차별점으로 꼽은 부분이기 때문입니다.

## 7. 구현하면서 확인해야 하는 것

| 항목 | 왜 불확실한가 | 확인 방법 |
|---|---|---|
| `managedFields`의 `Time`이 값만 바뀐 쓰기에도 갱신되는가 | API 서버 동작을 소스로 확인하지 않음. 갱신되지 않으면 `Managers`가 비는 경우가 생김. 시간 단위가 초라서 같은 manager가 1초 안에 두 번 쓰면 어차피 구분하지 못함 | 6단계 envtest에서 같은 필드 값을 두 번 바꿔 봄 |
| 지원 버전 하한 | v0.25.3만 읽음. `IsInInitialList`와 `priorityqueue` 패키지가 없는 버전에서는 컴파일되지 않음 | 9단계 매트릭스. 컴파일되는 가장 낮은 버전을 하한으로 정함 |
| 이벤트당 1µs, 할당 2회 | `Managers` 슬라이스와 키의 첫 `entry` 할당이 있음. 목표를 "이미 있는 키, managedFields 변화 없음" 경로로 좁혀야 할 수 있음 | 1, 2단계 벤치마크 |
| whyreconcile의 우선순위 결함 | 코드를 읽고 판단함 | 이슈를 올리기 전에 v0.24 이상에서 재현 |

## 8. 구현에서 바뀐 것 (2026-11-29)

위 설계에서 아래 항목은 구현하면서 바꿨습니다. 코드가 기준입니다.

| 절 | 설계 | 구현 | 이유 |
|---|---|---|---|
| 5.1, 5.4 | 지연 원인을 목록으로 두고 예정 시각에 꺼냄 | 키마다 지연 원인 하나(`pending`). 다음 Reconcile이 항상 소비하고, 예정 시각이 지났거나 다른 원인이 없을 때만 목록에 넣음 | 기본인 우선순위 큐는 같은 키를 하나로 합치고 대기 시간은 짧은 쪽을 씀(`priorityqueue.go` `lockedAddWithOpts`). RequeueAfter 대기 중에 이벤트가 오면 타이머가 사라짐. 옛 큐에서는 나중에 울린 타이머가 Unknown으로 보임(`store.go`의 `shortcut:` 주석) |
| 5.6 | 자기 유발만으로 된 reconcile이 연달아 N번이면 루프 | **체인 깊이**. 자기 유발 run의 깊이는 그 쓰기를 한 run의 깊이 + 1이고, 깊이가 `LoopThreshold`에 닿으면 루프. 키마다 최근 8개 run을 기억 | 한 run이 자식 생성과 status 쓰기를 같이 하면 그 메아리가 두 번 따로 도는데, 연속 횟수로 세면 이것이 루프로 잡힘 |
| 4 | `Subscribe(fn func(R, []Cause))` | `Subscribe(fn func(R, Record))`. `Record`에 `ReconcileID`, `Causes`, `SelfDepth` | 테스트 헬퍼의 `ExpectNoSelfLoop`가 같은 체인 깊이(`SelfDepth >= 2`)를 씀 |
| 4 | `For()`는 `builder.ForOption` 반환 | `builder.Predicates` 반환 | For와 Owns 양쪽 옵션을 구현하는 구체 타입이라 따로 둘 이유가 없음 |
| 5.5 | `FieldManager` 이름이 `Managers`에 있으면 추정 | `Managers`가 정확히 그 이름 하나일 때만 추정 | 다른 manager가 함께 바꾼 경우까지 자기 유발로 치지 않기 위함 |
| 7 | 지원 버전 하한 미정 | 라이브러리는 v0.21부터 컴파일(v0.20에는 `IsInInitialList`가 없음). 테스트는 v0.22~v0.25 통과 | v0.21은 `AddOpts.Priority`가 `int`라 테스트 코드만 컴파일되지 않음 |

7절의 확인 항목 결과:

- `managedFields` 시간은 초 단위라, 같은 manager가 1초 안에 다시 쓰면 `Managers`가 빕니다. envtest에서 재현했고 README 한계에 적었습니다.
- 성능: For 경로 Update 이벤트 1건에 약 300ns, 할당 1회(Apple M 계열, `BenchmarkPredicateUpdate`). 목표 안입니다.
- whyreconcile의 우선순위 결함은 아직 재현하지 않았습니다.

## 9. 리뷰 반영 (2026-11-29)

별도 코드 리뷰에서 나온 지적을 모두 반영했습니다. 1번과 2번은 리뷰어가 직접 실행해 재현했습니다.

| # | 문제 | 수정 |
|---|---|---|
| 1 | 아무것도 바꾸지 않은 쓰기가 기존 resourceVersion을 돌려받아, 직전에 다른 사람이 한 변경을 `Self`로 표시함 | 쓰기 전후로 resourceVersion이 바뀐 경우만 기록 |
| 2 | 소유자가 클러스터 범위면 `Owns`가 `ns/name` 키에 기록해 실행마다 원인이 Unknown으로 보임 | `Options.RESTMapper`(Owns에 필수)로 범위를 확인. 클러스터 범위면 네임스페이스를 비움. 본체 `EnqueueRequestForOwner`와 같은 동작 |
| 3 | `FieldManager` 추정만 쓰면 루프 감지가 동작하지 않음 | 추정된 자기 유발은 같은 키의 직전 run에 이어 붙임 |
| 4 | warmup 중인 대기 복제본처럼 Reconcile이 돌지 않는 키가 TTL을 계속 갱신하며 쌓임 | TTL 기준을 "마지막 Reconcile"로 바꿈. 이벤트만으로는 항목이 연장되지 않음 |
| 5 | `SubResource(name)`을 통한 쓰기가 기록되지 않음 | `Status()`와 `SubResource()`가 같은 기록 래퍼를 돌려줌. Delete, Apply, `client.WithWatch`는 README 한계에 적음 |
| 6 | Reconcile이 panic하면 다음 원인 기록과 구독자 호출을 건너뜀 | `defer`로 옮기고 panic은 ErrorRetry로 기록 |
| 7 | 에러 재시도 대기(최대 1000초)가 TTL(10분)보다 길면 원인이 사라짐 | 대기 시간을 모르는 지연 원인은 TTL을 한 번 더 줌 |
| 8 | 기록과 실제 `Add` 사이에 워커가 키를 꺼내면, 추가로 도는 run이 Unknown으로 보임 | 싸게 고칠 방법이 없어 README 한계에 적음 |
| 9 | `From(ctx)`가 구독자와 같은 슬라이스를 공유함. 루프 Event가 자식 오브젝트에 붙음. `LoopThreshold: 1`이면 정상적인 메아리도 루프로 봄. OTel 이벤트 시각이 span 시작보다 앞섬 | 복사해서 넘김. 가능하면 reconcile 대상에 Event를 붙이고 GVK가 없으면 건너뜀. 최솟값 2. 이벤트는 span 시각에 두고 원래 시각은 속성으로 남기며, reconcileID를 속성으로 추가 |

그 밖의 변경:

- 의존성: `golang.org/x/net` v0.62.0, `golang.org/x/text` v0.43.0. govulncheck 기준 두 모듈 모두 취약점 0건(Go 1.27.4).
- staticcheck과 gosec 지적 0건. 일부러 쓰는 `Result.Requeue`에는 무시 지시를 달았음.
- 리팩토링: Reconciler 래퍼를 `begin`/`finish`로, 저장소 정리를 `sweep`으로 나눔.

## 10. 문서 정정 (2026-11-29)

위 절 중 구현과 맞지 않는 서술입니다. 코드와 [architecture.ko.md](architecture.ko.md)가 기준입니다.

- 4절 `Recorder`의 타입은 `record.EventRecorder`가 아니라 `k8s.io/client-go/tools/events`의 `events.EventRecorder`입니다.
- 6절의 `reconciler.go`, `context.go`는 따로 만들지 않았습니다. 그 코드는 `tracker.go`와 `cause.go`에 있습니다.
- 5.1절: TTL 정리는 `take`가 아니라 `add`, `setPending`, `selfDepth`가 부를 때 돕니다.
- 8절의 성능 값(약 300ns)은 리팩토링 전 측정입니다. 현재는 약 200ns, 할당 1회입니다.
- 최초 설계 문서의 "깊은 비교(JSON 경로) 옵션"과 "managedFields가 제거된 캐시에서 한 번만 안내" 기능은 만들지 않았습니다. OTel은 "현재 span에 붙이기"가 아니라 자체 `reconcile` span을 시작합니다.

## 11. 2차 리뷰 반영 (2026-11-29)

| 문제 | 수정 |
|---|---|
| resourceVersion 없이 한 쓰기(server-side apply 등)가 아무것도 바꾸지 않았을 때, 돌려받은 남의 resourceVersion을 자기 쓰기로 기록함. 9절 1번 수정의 빈틈 | Create, 그리고 resourceVersion을 가진 오브젝트의 Update/Patch만 기록. 나머지는 `FieldManager` 추정에 맡김. 잠금 없는 MergeFrom 패치의 드문 경쟁은 `shortcut:` 주석과 README 한계로 남김 |
| OTel 모듈이 `replace ../`로 본체를 참조해 외부에서 받을 수 없음 | 본체의 실제 커밋 버전을 require하고, 저장소 안 개발은 `go.work`로 |
| CI 토큰 권한, 액션과 도구가 태그나 브랜치로만 지정됨 | `permissions: contents: read`, 액션 SHA 고정, setup-envtest 의사 버전 고정, `persist-credentials: false`, Go는 go.mod의 최소 버전 |
| 큐에서 TTL보다 오래 기다린 키의 원인이 소리 없이 사라짐 | `dropped_total{reason="ttl"}`로 셈 |
| `AddAfter`는 호출 시점에 기록함 | `shortcut:` 주석과 문서 한계로 남김 |

## 12. 잠금 없는 패치의 경쟁 조건 (2026-11-29)

11절에서 한계로 남긴 경우를 좁혔습니다. 오래된 사본으로 보낸 잠금 없는 패치가 아무것도 바꾸지 않으면, 다른 쓴 쪽의 resourceVersion을 돌려받습니다. 이제 판정할 때 이벤트의 변경 manager에 이 컨트롤러의 이름이 없으면 일치를 무시합니다. 이름은 쓰기의 `client.FieldOwner`, `Options.FieldManager`, 자기 `Create` 응답 순서로 얻습니다. 이름을 모르거나 다른 쪽 쓰기가 1초 안의 반복이라 managedFields 변화가 없을 때만 남습니다. envtest로 재현했고, 이 확인을 끄면 그 테스트가 실패하는 것도 확인했습니다.
