# reconcause 설계 문서 (가칭)

- 작성일: 2026-11-29
- 상태: 초안 (코드 작성 전)
- 목표: controller-runtime 기반 오퍼레이터에서 "이 Reconcile이 왜 불렸는가"를 로그, 메트릭, 테스트 단언으로 알려주는 Go 라이브러리
- 진행 중인 다른 프로젝트와는 독립된 새 저장소
- 이 문서는 코드 작성 전 초안입니다. 구현과 달라진 점은 [reconcause-impl.md](reconcause-impl.md) 3, 8, 9, 10절에, 현재 구조는 [architecture.ko.md](architecture.ko.md)에 있습니다.

## 0. 먼저 알아야 할 것: 직접 경쟁자가 있습니다

1차 확인에서는 "비어 있다"고 봤지만, 더 깊게 찾으니 같은 문제를 푸는 패키지가 약 40일 전에 공개되어 있었습니다.

| 대상 | 위치 | 하는 일 | 겹치는 정도 |
|---|---|---|---|
| `arsenalzp/whyreconcile` | GitHub, dev.to 소개 글 (2026-10) | `For()`에는 predicate, `Watches()`에는 핸들러 래퍼, `Complete()`에는 Reconciler 래퍼를 끼워 원인을 메모리에 모았다가 Reconcile 직전에 로그 한 줄로 출력 | **높음**. 기본 구조가 같음 |
| controller-runtime 이슈 #1186 | kubernetes-sigs | "reconcile을 부른 이벤트를 로그로 남기자"는 요청. 본체에는 들어가지 않음 | 수요의 근거 |
| kube-rs `ReconcileReason` | Rust | 프레임워크가 reconcile 사유를 타입으로 제공 | 언어가 다름 |
| reddit/achilles-sdk `ObservedEventHandler` | Go | 이벤트 핸들러를 로깅과 메트릭으로 감쌈. achilles 프레임워크 전용 | 낮음 |

whyreconcile이 소개 글 기준으로 **하지 않는 것**:

- 어떤 필드가, 누구(field manager)에 의해 바뀌었는지
- 내 컨트롤러가 직전에 쓴 것이 다시 나를 부른 것인지(자기 유발) 판별
- 메트릭, 트레이스
- requeue, RequeueAfter, 에러 재시도, 주기적 resync를 원인으로 구분
- 테스트에서 "이 동작은 reconcile을 N번 이하로 일으켜야 한다"는 단언
- 운영 환경용 메모리 상한 (소개 글은 개발·테스트 용도로 설명)

이 문서는 위 여섯 가지를 차별점으로 삼아 설계합니다. 다만 12절의 첫 번째 결정 항목이 "새로 만들지, whyreconcile에 기여할지"입니다.

확인하지 못한 것: whyreconcile 저장소 코드를 직접 읽은 것이 아니라 소개 글 기준입니다. 스타 수와 최근 커밋도 확인하지 못했습니다. 구현 직전에 저장소를 직접 읽어야 합니다.

## 1. 배경과 문제

controller-runtime의 `reconcile.Request`에는 이름과 네임스페이스만 있고, 어떤 이벤트가 불렀는지는 일부러 빠져 있습니다. 레벨 트리거 설계로는 옳지만 디버깅할 때는 다음이 반복됩니다.

- 필드 하나를 고쳤는데 Reconcile이 4~5번 연달아 돈다. 어느 것이 내 status 갱신 때문이고 어느 것이 자식 Deployment 때문인지 모른다.
- 아무도 건드리지 않았는데 주기적으로 전체 CR이 reconcile된다 (informer resync).
- 오퍼레이터가 자기 status를 쓰고 그 이벤트로 다시 불리는 루프에 빠져 CPU와 API 호출을 태운다.
- `GenerationChangedPredicate`를 넣었더니 이번에는 필요한 이벤트가 걸러진다. 무엇이 걸러졌는지 보이지 않는다.

지금의 대처는 핸들러마다 로그를 손으로 넣거나 디버그 레벨을 올려 로그를 뒤지는 것입니다.

## 2. 목표와 비목표

### 목표

1. Reconcile 한 번에 대해 원인 목록을 준다: 어떤 종류의 오브젝트, 어떤 이벤트, 어떤 부분 변경, 누가 바꿨는지.
2. 자기 유발 reconcile을 판별하고 루프를 감지한다.
3. 이벤트가 아닌 원인(requeue, RequeueAfter, 에러 재시도, resync, 시작 시 초기 목록)도 구분한다.
4. 로그 외에 Prometheus 메트릭과 context API, 테스트 헬퍼를 제공한다.
5. Reconcile 본문은 고치지 않는다. 빌더에 옵션 몇 개를 끼우는 것으로 끝난다.
6. 운영 환경에 켜 둘 수 있을 만큼 가볍고 메모리 상한이 있다.

### 비목표

- 이벤트 내용에 따라 Reconcile 동작을 바꾸게 하는 것. 원인은 관측용이고, 엣지 트리거 로직을 권하지 않습니다. README에 명시합니다.
- 오퍼레이터 프레임워크. reconciler.io나 achilles-sdk처럼 Reconcile 작성 방식을 바꾸지 않습니다.
- 장애 주입. operator-chaos의 영역입니다.
- client-go만 쓰는 컨트롤러 지원. controller-runtime 전용입니다.

## 3. 사용 모습

```go
tr := reconcause.New(reconcause.Options{Controller: "widget"})

err := ctrl.NewControllerManagedBy(mgr).
    Named("widget").
    For(&appv1.Widget{}, tr.For()).
    Owns(&appsv1.Deployment{}, tr.Owns(&appv1.Widget{})).
    Watches(&corev1.ConfigMap{},
        tr.Handler(handler.EnqueueRequestsFromMapFunc(mapConfigMap))).
    WithOptions(controller.Options{NewQueue: tr.NewQueue()}).
    Complete(tr.Reconciler(&WidgetReconciler{
        Client: tr.Client(mgr.GetClient()), // 자기 유발 판별용. 선택
    }))
```

Reconcile 안에서 필요하면 읽습니다.

```go
for _, c := range reconcause.From(ctx) {
    // c.Kind, c.Source, c.Event, c.Changed, c.Managers, c.Self
}
```

기본 로그 출력 (logr, V(1)):

```
reconcile causes controller=widget object=default/web count=3 self=1
  [1] Deployment/web Update status by=kube-controller-manager
  [2] Widget/web Update status self=true (reconcileID 7f3a…)
  [3] RequeueAfter 30s
```

## 4. 원인 모델

```go
type Cause struct {
    Kind     Kind            // Event, InitialList, Resync, Requeue, RequeueAfter, ErrorRetry, Unknown
    Source   schema.GroupVersionKind
    Object   types.NamespacedName
    Event    EventType       // Create, Update, Delete, Generic
    Changed  ChangeSet       // Spec, Status, Labels, Annotations, Finalizers, OwnerRefs, Deleting
    Managers []string        // 변경된 managedFields 항목의 manager 이름
    Self     bool            // 이 컨트롤러의 직전 쓰기가 만든 이벤트
    SelfReconcileID string
    At       time.Time
}
```

### 4.1 분류 규칙

| 판정 | 조건 |
|---|---|
| InitialList | Create 이벤트이고 초기 목록 표시가 있음 (controller-runtime의 CreateEvent 초기 목록 필드. 지원 버전 확인 필요) |
| Resync | Update 이벤트인데 old와 new의 resourceVersion이 같음 |
| Event / Spec | `metadata.generation`이 바뀜 |
| Event / Status | generation은 같고 resourceVersion만 바뀌었으며 metadata 항목 변화가 없음 |
| Event / Labels, Annotations, Finalizers, OwnerRefs | 해당 맵이나 목록이 다름 |
| Event / Deleting | deletionTimestamp가 새로 생김 |
| Requeue, RequeueAfter, ErrorRetry | 직전 Reconcile의 반환값에서 기록 |
| Unknown | 큐에 들어왔는데 기록된 원인이 없음 (채널 소스, 추적하지 않은 Watch 등) |

generation을 올리지 않는 리소스(일부 내장 타입, status 서브리소스가 없는 CRD)는 Spec과 Status를 구분하지 못합니다. 이 경우 `Changed`를 비워 두고 "구분 불가"로 표시합니다. 옵션으로 깊은 비교(JSON 경로 최대 N개)를 켤 수 있지만 기본은 끕니다.

### 4.2 누가 바꿨는가

old와 new의 `metadata.managedFields`를 비교해 시간이나 필드 집합이 바뀐 항목의 manager 이름을 적습니다. 깊은 diff 없이 "kubectl-edit이 바꿨다", "kube-controller-manager가 status를 바꿨다"를 알 수 있습니다.

한계: 캐시에 `TransformStripManagedFields`를 걸어 둔 매니저에서는 정보가 없습니다. 이때는 `Managers`를 비우고 로그에 한 번만 안내합니다.

### 4.3 자기 유발 판별

`tr.Client()`가 돌려주는 래퍼가 Reconcile 안에서 일어난 쓰기(Create, Update, Patch, Status().Update, Status().Patch)의 결과 resourceVersion을 reconcileID와 함께 기억합니다. 이후 들어온 Update 이벤트의 new resourceVersion이 그 값과 같으면 `Self=true`입니다.

- 기억하는 양은 LRU로 제한합니다 (기본 4096개).
- 래퍼를 쓰지 않으면 4.2의 manager 이름이 컨트롤러의 field manager와 같은지로 대신 추정하고, 추정임을 표시합니다.

### 4.4 루프 감지

같은 키에 대해 자기 유발만으로 이루어진 reconcile이 창(기본 1분) 안에 N번(기본 5번) 이어지면 경고 로그와 메트릭을 냅니다. 옵션으로 해당 오브젝트에 Kubernetes Event를 남깁니다.

## 5. 동작 원리

```
informer 이벤트
   → predicate들 → [기록 predicate]      For(), Owns() 경로
   → 핸들러      → [큐 가로채기]          Watches() 경로
   → workqueue (같은 키는 합쳐짐)
   → [Reconciler 래퍼] 원인 꺼내기 → 로그/메트릭/context → 사용자 Reconcile
                       반환값을 다음 원인으로 기록
```

### 5.1 캡처 지점 세 곳

| 경로 | 방법 | 이유 |
|---|---|---|
| `For()` | 마지막 순서에 붙는 기록용 predicate. 오브젝트 자신의 키로 기록 | 빌더가 핸들러를 내부에서 만들기 때문에 감쌀 수 없음 |
| `Owns()` | 기록용 predicate가 controller ownerReference를 따라 부모 키를 계산 | 같은 이유 |
| `Watches()` | 핸들러 래퍼가 큐를 가로채는 래퍼를 안쪽 핸들러에 넘겨, 실제로 Add된 요청마다 기록 | MapFunc 결과를 다시 계산하지 않고 정확히 알 수 있음 |

기록 predicate는 항상 true를 돌려줍니다. 빌더가 전역 predicate 뒤에 For 수준 predicate를 붙이므로, 앞선 predicate를 통과한 이벤트만 기록됩니다.

### 5.2 순서 보장

원인은 **큐에 넣기 전에** 저장합니다. 반대로 하면 워커가 먼저 꺼내 원인이 비어 보일 수 있습니다. Reconciler 래퍼는 시작 시점에 해당 키의 원인을 모두 꺼내므로, Reconcile 실행 중에 도착한 이벤트는 자연히 다음 Reconcile의 원인이 됩니다.

### 5.3 큐 래퍼

`controller.Options.NewQueue`로 큐를 감싸 두 가지를 잡습니다.

- 기록된 원인 없이 들어온 Add → Unknown
- 합쳐진 이벤트 수 (coalesced)

주의: 최근 controller-runtime은 우선순위 큐를 쓰고, 핸들러가 큐를 `priorityqueue.PriorityQueue`로 타입 단언해 우선순위를 줍니다. 래퍼가 이 인터페이스를 가리면 우선순위 동작이 조용히 사라집니다. 안쪽 큐가 구현하면 래퍼도 구현하도록 두 가지 래퍼 타입을 둡니다. 이 부분은 버전별 통합 테스트가 필요합니다.

### 5.4 저장소와 상한

- 키별 원인 최대 16개. 넘치면 가장 오래된 것을 버리고 넘친 수를 셉니다.
- 전체 키 수 상한과 TTL(기본 10분). 삭제되어 다시는 reconcile되지 않는 키가 남지 않게 합니다.
- 버린 수는 메트릭으로 노출합니다.

### 5.5 제네릭 요청 타입

`TypedReconciler[request]`를 쓰는 컨트롤러(멀티클러스터 등)도 지원하도록 저장소 키를 `request comparable`로 둡니다. 기본 타입 별칭으로 `reconcile.Request` 버전을 제공합니다.

## 6. 출력

### 6.1 메트릭

controller-runtime의 `metrics.Registry`에 등록합니다. 오브젝트 이름은 라벨에 넣지 않습니다.

| 메트릭 | 라벨 | 뜻 |
|---|---|---|
| `reconcause_causes_total` | controller, kind, source_kind, event, changed | 원인별 누적 수 |
| `reconcause_self_triggered_total` | controller | 자기 유발 reconcile 수 |
| `reconcause_coalesced_events` (히스토그램) | controller | reconcile 한 번에 합쳐진 원인 수 |
| `reconcause_loops_detected_total` | controller | 루프 감지 횟수 |
| `reconcause_dropped_total` | controller, reason | 상한 때문에 버린 원인 수 |

"reconcile의 60%가 자기 status 쓰기 때문"이라는 것을 대시보드에서 바로 볼 수 있게 하는 것이 목적입니다.

### 6.2 트레이스

OpenTelemetry 의존성을 본체에 넣지 않도록 `reconcause/otel` 하위 모듈로 분리합니다. 현재 span에 원인을 이벤트로 붙입니다.

### 6.3 테스트 헬퍼 (`reconcausetest`)

envtest와 fake client 테스트에서 씁니다.

```go
rec := reconcausetest.NewRecorder(tr)
// ... 오브젝트 생성, 수정 ...
rec.EventuallySettled(t, key, 5*time.Second)   // 더 이상 reconcile이 안 돌 때까지
rec.ExpectReconciles(t, key, reconcausetest.AtMost(3))
rec.ExpectNoSelfLoop(t, key)
```

"status를 쓸 때마다 한 번씩 더 돈다" 같은 회귀를 CI에서 잡는 용도입니다. whyreconcile과 가장 분명하게 갈리는 부분입니다.

## 7. 패키지 구조

```
reconcause/            Tracker, Options, Cause, From(ctx)
  predicate.go         For(), Owns()용 기록 predicate
  handler.go           Watches()용 핸들러와 큐 가로채기
  queue.go             NewQueue 래퍼 (일반, 우선순위)
  reconciler.go        Reconciler 래퍼
  client.go            자기 유발 판별용 client 래퍼
  classify.go          4.1 분류 (순수 함수)
  store.go             상한 있는 저장소
  metrics.go
reconcause/otel/       별도 go.mod
reconcausetest/        테스트 헬퍼
examples/              kubebuilder 스캐폴드에 끼운 예제
```

- 의존성: controller-runtime, client-go, apimachinery, logr, prometheus client. 그 외 없음.
- 지원 버전: Typed API가 들어온 controller-runtime v0.19 이상을 목표로 하되, CI 매트릭스로 최근 4개 마이너 버전을 돌립니다. 정확한 하한은 구현하면서 확정합니다.

## 8. 성능

- predicate와 핸들러는 informer 고루틴에서 돌기 때문에 느리면 전체 이벤트 처리가 밀립니다. 기본 경로는 얕은 비교만 합니다: generation, resourceVersion, 라벨과 어노테이션 맵 비교, managedFields 항목의 시간 비교.
- 벤치마크 목표: 이벤트당 추가 비용 1µs 미만, 할당 2회 이하. `go test -bench`로 릴리스마다 확인합니다.
- `Options.Disabled`로 완전히 끌 수 있고, 이때 래퍼는 그대로 통과시킵니다.

## 9. 테스트

| 층 | 방법 |
|---|---|
| 분류 | 4.1의 행마다 old/new 오브젝트 쌍과 기대 결과를 둔 테이블 테스트 |
| 저장소 | 동시성 테스트(`-race`), 상한과 TTL |
| 통합 | envtest에서 예제 오퍼레이터를 돌려 시나리오 확인: spec 변경, 자식 status 변경, 자기 status 쓰기 루프, RequeueAfter, 재시작 시 초기 목록 |
| 호환성 | controller-runtime 버전 매트릭스. 우선순위 큐 켠 경우와 끈 경우 |
| 성능 | 벤치마크 회귀 검사 |

## 10. 단계

| 단계 | 범위 | 완료 기준 |
|---|---|---|
| v0.1 | For/Owns/Watches 캡처, 분류, Reconciler 래퍼, 로그, context API | envtest 시나리오 5종 통과 |
| v0.2 | 자기 유발 판별, managedFields 귀속, 메트릭, 루프 감지, 큐 래퍼 | 벤치마크 목표 충족 |
| v0.3 | 테스트 헬퍼, OTel 하위 모듈, kubebuilder 예제, 문서 | README에 비교표 |
| 이후 | 걸러진 이벤트 집계, 깊은 diff 옵션, Grafana 대시보드 예시 | - |

## 11. 위험

| 위험 | 대응 |
|---|---|
| whyreconcile이 먼저 자리를 잡음 | v0.1은 겹치는 범위라 의미가 작음. v0.2(자기 유발, 메트릭)까지를 첫 공개 범위로 잡거나, 12절 1번에서 기여로 방향을 바꿈 |
| controller-runtime 본체가 같은 기능을 넣음 | 이슈 #1186이 오래 열려 있었고 본체에 들어가지 않았음. 들어가더라도 자기 유발 판별과 테스트 헬퍼는 남음 |
| 내부 동작 의존 (predicate 순서, 우선순위 큐 타입 단언) | 공개 API만 쓰고, 버전 매트릭스 통합 테스트로 감시 |
| "이벤트로 분기하는 Reconcile"을 부추김 | context API 문서에 관측 전용임을 명시하고, 예제는 로그와 메트릭만 보여줌 |
| 수요가 좁음. 오퍼레이터 개발자만 대상 | 대상은 좁지만 겪는 사람은 반복해서 겪는 문제. kubebuilder 문서나 슬랙에 소개 |

## 12. 결정이 필요한 것

1. **새로 만들지, whyreconcile에 기여할지.** 기본 구조가 같아서 가장 먼저 정해야 합니다. 기여는 빠르지만 방향을 정할 수 없고, 새로 만들면 v0.2 범위까지 가야 차별점이 생깁니다. 저장소를 직접 읽어 본 뒤 정하는 것을 권합니다.
2. 이름. `reconcause`(기본안), `whytrigger`, `recause`.
3. 자기 유발 판별에 client 래퍼를 필수로 할지. 필수로 하면 정확하지만 도입 단계가 하나 늘어납니다. 이 문서는 선택으로 두었습니다.
4. 첫 공개 범위를 v0.1로 할지 v0.2로 할지.

## 참고

- whyreconcile 소개 글 — https://dev.to/arsenalzp/why-did-reconcile-run-again-easy-event-tracing-in-controller-runtime-33gb
- controller-runtime 이슈 #1186, Log events that trigger reconciles — https://github.com/kubernetes-sigs/controller-runtime/issues/1186
- controller-runtime PR #2799, Add TypedReconciler — https://github.com/kubernetes-sigs/controller-runtime/pull/2799
- controller-runtime handler 패키지 — https://pkg.go.dev/sigs.k8s.io/controller-runtime/pkg/handler
- operator-chaos — https://opendatahub-io.github.io/operator-chaos/
