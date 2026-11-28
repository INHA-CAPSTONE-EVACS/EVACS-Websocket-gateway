# Gateway 경로 Stream 소비 구현 설계

상태: Gateway 구현 및 자동 테스트 반영. 클라이언트 연동은 별도 작업이며 자동 구독 기본값은 false다.
기준: `gateway-route-stream-consumer-guide.md`.

## 1. 목표와 범위

- `stream:evacs_route:update` 전용 소비자로 `ROUTE_UPDATE_REQUESTED`를 수신한다.
- `eventKey` 멱등성, dispatch별 `routeVersion` 역행 차단, PEL 회수를 구현한다.
- 대상 차량에 Socket.IO 경로 메시지를 전달한 뒤 완료 상태를 저장하고 ACK한다.
- 기존 양보 알림 소비/위치 발행 동작을 유지한다. 혼합 스트림 `evacs:stream:yield-alert`(작성 당시 명칭 `stream:alert:event`)는 경로 입력으로 사용하지 않는다.
- DB, 신규 브로커, 클라이언트 수신 ACK, 재접속 시 경로 자동 재전송, 다중 Gateway 실시간 라우팅은 이번 범위에서 제외한다.
- 1차 배포는 활성 Gateway 1개를 전제로 한다. 동일 그룹의 프로세스 교체 및 죽은 consumer 복구는 지원하되, 동시 활성 인스턴스의 차량 소유권 라우팅은 별도 과제다.

## 2. 현재 코드에서 확인한 차이

| 위치 | 현재 상태 | 설계 반영 |
| --- | --- | --- |
| `src/messaging/redis-event.subscriber.ts` | 양보 알림 전용, `fields.payload` 파싱, 새 메시지 `>`만 소비 | 그대로 유지하고 경로 전용 소비자 추가 |
| `src/messaging/redis.client.ts` | 명령용 1개 + 블로킹용 1개 연결 | 경로 전용 블로킹 연결을 추가하고 개별 종료 지원 |
| `src/alert/ws-message.sender.ts` | `yield.alert`만 전송, 알림 ID 중심 결과 타입 | 경로 전용 Sender를 추가해 기존 계약을 건드리지 않음 |
| `src/session/ws-session.registry.ts` | 프로세스 로컬 Map | 단일 활성 인스턴스 제약을 명시 |
| `src/contracts/messaging.contracts.ts` | Subscriber 인터페이스가 YieldAlertEvent에 결합 | 경로 소비자는 별도 클래스로 등록, 기존 인터페이스를 억지로 확장하지 않음 |

현재 추적 소스에서는 경로 Pub/Sub 구현이 확인되지 않았다. 따라서 신규 Pub/Sub 코드를 만들거나 제거할 대상은 없다. 이후 레거시가 추가되더라도 신규 경로 소비 시작 경로와 연결하지 않는다.

## 3. 구성과 의존성

추가할 파일(예정):

- `src/contracts/route.contracts.ts`: Stream envelope, payload, 클라이언트 메시지, 전달 결과.
- `src/route/route-event.parser.ts`: unknown 입력의 런타임 검증.
- `src/route/route-state.store.ts`: Redis 경로 상태와 완료 영수증 처리.
- `src/route/route-message.service.ts`: 버전 판단, 전송, 완료 처리 조정.
- `src/route/route-message.sender.ts`: SessionRegistry로 대상 Socket 조회 및 emit.
- `src/route/route.module.ts`: 경로 Sender 등록/export.
- `src/messaging/redis-route.subscriber.ts`: 그룹 생성, 새 메시지 소비, PEL 회수, ACK, 종료.

의존 방향:

    MessagingModule → RouteModule → SessionModule

순환 방지를 위해 Redis가 필요한 RouteStateStore와 조정 서비스는 MessagingModule provider로 등록한다. RouteModule은 Sender만 제공하고 export한다. 실제 조립 구조는 다음과 같다.

    MessagingModule providers:
      RedisClient / RouteStateStore / RouteMessageService / RedisRouteSubscriber
    RouteModule providers:
      RouteMessageSender
    MessagingModule imports:
      AlertModule / RouteModule
    RouteModule imports:
      SessionModule

즉 RouteModule은 Sender를 export하고, Redis와 조정 서비스는 MessagingModule 안에서 조립한다. 새 글로벌 모듈이나 모듈 간 역방향 import는 만들지 않는다.

## 4. 파싱 계약

Redis 엔트리 ID는 ACK/로그 전용이고 업무 멱등성 키로 쓰지 않는다.

검증 항목:

- 필드 배열 길이가 짝수이고 중복 필드가 없을 것.
- `eventKey`와 `event`가 비어 있지 않을 것. `payload` 평면 형식으로 fallback하지 않는다.
- 파싱 결과가 객체이고 `eventId === eventKey`일 것.
- `eventType === 'ROUTE_UPDATE_REQUESTED'`, `schemaVersion === 1`, `producer === 'emergency-worker'`.
- occurredAt은 유효한 밀리초 UTC ISO-8601 문자열이며 정규화 결과와 일치할 것.
- dispatchId/targetVehicleId는 공백만으로 이루어지지 않은 문자열.
- routeVersion은 양의 safe integer, estimatedTravelSeconds는 0 이상의 safe integer.
- destination/waypoints의 좌표는 유한수이고 위도 -90~90, 경도 -180~180 범위.
- waypoints는 비어 있지 않은 배열, congestedSegments는 문자열 배열.

형식 오류는 entryId/eventKey/사유를 구조화 로그로 기록한 뒤 ACK한다. 신규 DLQ 시스템은 만들지 않는다.

## 5. 상태와 ACK 경계

Redis 저장소를 사용한다. 프로세스 재시작 후에도 중복/버전 정보를 유지하며, Redis 자체 데이터 유실에 대한 내구성은 배포 Redis의 영속화 설정에 따른다.

제안 키:

- `evacs:route:state`: hash, field=dispatchId.
- `evacs:route:receipt`: hash, field=eventKey.

상태에는 최신 관측 경로의 version/eventKey/payload와 마지막 전달 완료 version/eventKey를 구분해 저장한다. receipt는 성공 완료 또는 최신 상태에 의해 안전하게 무시된 이벤트의 처리 결과다. 초기 구현에서는 임의 TTL을 두지 않는다. dispatch 종료/보존 기간 정책이 없으므로 정리 정책은 후속 결정이며, 메모리 사용을 운영 제약으로 명시한다.

핵심 원칙:

- '경로 저장됨'은 '소켓 전달 완료됨'이 아니다.
- 가이드 예시처럼 save(version) → send 실패 → 재시도 시 version 이하로 판정하여 ACK하면 미전송 경로가 유실된다. 저장 상태와 완료 상태를 반드시 분리한다.
- 최신 경로 전송이 실패한 상태에서도 그보다 낮은 버전은 전송하지 않는다.
- 같은 version/eventKey가 미완료이면 재시도한다. 같은 version의 다른 eventKey는 충돌로 로그 후 무시/ACK한다. 먼저 저장된 이벤트를 유지한다.

단일 직렬 처리 절차:

1. 파싱/검증한다. 영구 오류면 로그 후 ACK한다.
2. 완료 receipt가 있으면 emit 없이 ACK한다.
3. 최신 관측 상태와 비교한다. 더 낮은 버전이면 무시 결과를 기록하고 ACK한다. 같은 버전의 다른 eventKey도 충돌 결과를 기록하고 ACK한다.
4. 더 높은 버전이면 최신 관측 상태를 저장한다. 같은 version/eventKey의 미완료 이벤트면 이 단계를 통과해 재시도한다.
5. 대상 세션/connected 여부를 확인하고 경로 메시지를 emit한다.
6. Lua 명령으로 완료 상태와 receipt를 함께 저장한다. 현재 관측 version/eventKey를 재검증하여 역행 저장을 막는다.
7. 완료 저장 성공 후 XACK한다.

Redis 상태 접근/저장 실패, 세션 없음, 소켓 비활성, emit 예외에는 ACK하지 않는다. 기존 양보 알림의 NO_SESSION 폐기 정책을 경로에 재사용하지 않는다. 신규 경로에는 만료 계약이 없으므로 영구 오프라인 차량의 최신 경로가 PEL에 남을 수 있다. 무기한 보류 대신 폐기하려면 dispatch 종료/만료 계약부터 정해야 한다.

emit 성공 후 완료 저장 전에 프로세스가 죽으면 중복 emit이 가능하다. 이는 허용하는 at-least-once 경계다. 소켓 emit과 Redis 저장을 하나의 원자 작업으로 만들 수 없으므로 exactly-once나 실제 차량 수신을 보장한다고 표현하지 않는다. ACK만 실패했다면 재시도 시 receipt로 재전송을 막는다.

'최신만 전달'은 이미 관측/저장한 버전보다 오래된 경로를 전달하지 않는 의미다. 아직 읽지 않은 미래 엔트리까지 예측하거나, 이미 소켓에 전달한 이전 경로를 철회하는 의미는 아니다.

## 6. 소비 루프와 연결 수명주기

- 그룹: XGROUP CREATE <stream> <group> $ MKSTREAM. BUSYGROUP만 정상 처리한다.
- 일반 연결은 상태 접근/XACK/XAUTOCLAIM에 사용한다.
- 양보 알림용과 다른 경로 전용 연결에서 XREADGROUP COUNT 10 BLOCK <blockMs> STREAMS <stream> >를 실행한다.
- 새 메시지와 회수 메시지는 동일한 processEntry로 직렬 처리한다.
- 주기마다 XAUTOCLAIM을 수행하고 커서를 유지한다. 0-0이면 스윕 완료로 처리한다.
- 한 번에 처리할 회수 페이지에 상한을 두고 새 메시지 읽기와 교차 실행해 큰 PEL이 신규 경로 소비를 무기한 막지 않게 한다.
- 개별 메시지 실패는 다음 엔트리 처리를 막지 않는다. 읽기 오류에는 제한된 backoff를 적용한다.
- claimIdleMs는 정상 처리 최대 시간보다 크게 설정한다. Redis 무응답으로 작업이 무한 대기하지 않도록 경로 명령의 timeout/실패 경계를 구현 시 테스트한다.
- stop은 경로 전용 블로킹 연결만 disconnect한 뒤 loop를 기다린다. 재시작 시 끊긴 연결을 재사용하지 않는다.
- 종료 순서는 모든 소비자 stop → Redis close → app close로 맞춘다.
- XAUTOCLAIM 지원 Redis 버전을 배포 이미지/실제 서버에서 확인한다. 미지원이면 기능 시작을 실패시키며 PEL 복구를 조용히 생략하지 않는다.

이 설계는 다중 활성 소비자의 동일 dispatch 동시 emit 순서를 보장하지 않는다. 이를 지원하려면 세션 소유 인스턴스 라우팅, dispatch 단위 직렬화/펜싱까지 설계해야 한다. Redis 버전 CAS만으로 소켓 전송 순서 문제를 해결했다고 간주하지 않는다.

## 7. 클라이언트 메시지 제안과 연동 선행 조건

구현한 Socket.IO 이벤트: `emergency.route.updated`. README의 와이어 프로토콜을 계약으로 사용한다.

메시지 제안:

- type: EMERGENCY_ROUTE_UPDATED
- dispatchId, eventId, routeVersion
- details: destination, waypoints, congestedSegments, estimatedTravelSeconds

`client-core/src/contracts.ts:39`의 기존 메시지는 type/routeVersion/details만 정의하며 dispatchId가 없다. `client-core/src/AlertHandler.ts:38`는 dispatch별이 아니라 전역 routeVersion 하나로 걸러서, 새 dispatch의 version=1이 이전 dispatch의 큰 버전에 가려질 수 있다.

또한 `evacs-sumo-adapter/client-adapter/src/EvacsWsTransport.ts:87`에는 경로 이벤트 리스너가 없다. 따라서 Gateway E2E 성공과 실제 adapter 수신 성공은 별개다.

실제 클라이언트 연결 전 필요한 별도 변경:

1. client-core 메시지 계약에 dispatchId/eventId를 명시하고 dispatch별 버전 필터로 변경한다.
2. adapter가 새 Socket.IO 이벤트를 ServerEvent로 전달하도록 리스너를 추가한다.
3. dispatch 전환 시 낮은 버전이 정상 수신되는 통합 테스트를 작성한다.

현재 작업에서는 다른 레포를 수정하지 않는다. 이 wire 이벤트명/메시지로 Gateway 구현과 E2E를 완료했으며, 실제 클라이언트는 이 계약을 수용하는 별도 변경이 필요하다.

## 8. 설정

configuration.ts에서만 환경 변수를 읽고 ConfigService로 사용한다.

| 변수 | 기본값 |
| --- | --- |
| EVACS_ROUTE_UPDATE_STREAM | stream:evacs_route:update |
| EVACS_ROUTE_UPDATE_GROUP | ws-gateway-route |
| EVACS_ROUTE_UPDATE_CONSUMER_NAME | ws-route-<hostname>-<pid> |
| EVACS_ROUTE_UPDATE_BLOCK_MS | 5000 |
| EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS | 30000 |
| EVACS_ROUTE_UPDATE_AUTOSTART | false: 클라이언트 연동 후 배포에서 명시적으로 활성화 |
| EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS | 5000: 명령 연결 준비 및 응답 대기 각각의 상한 |
| EVACS_ROUTE_UPDATE_STATE_KEY | evacs:route:state |
| EVACS_ROUTE_UPDATE_RECEIPT_KEY | evacs:route:receipt |

스트림/그룹/소비자 이름은 빈 값 처리, 시간은 양의 정수 검증을 적용한다. 새 설정과 키 이름은 .env.example/README에도 반영한다. 기존 .env는 수정하지 않는다.

## 9. 구현 순서와 수용 테스트

1. 계약/파서 및 검증 단위 테스트.
2. RouteStateStore와 실제 Redis 테스트: 중복, 버전 역행, 동일 버전 충돌, 미완료 재시도, 상태+receipt 완료 저장.
3. Sender/조정 서비스 테스트: 올바른 차량만 전송, 세션 없음/closed/emit 예외의 ACK 보류.
4. 경로 소비자와 연결 수명주기: 그룹 생성, BUSYGROUP, 전용 연결, XAUTOCLAIM 커서/반복 스윕/공정성, stop/start.
5. Socket.IO + 실제 Redis E2E 및 README/.env.example 반영.

필수 회귀/장애 시나리오:

- 정상 이벤트가 대상 차량에 제안한 wire 계약으로 도달하고 PEL이 비워진다.
- 동일 eventKey를 다른 Redis 엔트리 ID로 두 번 발행해도 완료 후 재전송하지 않는다.
- v3 처리 후 v2가 와도 최신 상태와 전송이 역행하지 않는다.
- v3 저장 후 전송 실패 시 같은 v3 재시도가 실제 전송되며, 그 사이 v2는 전송하지 않는다.
- v3 실패 후 v4 성공 시 뒤늦은 v3 회수는 전송 없이 ACK한다.
- emit 성공/완료 저장 실패 시 ACK하지 않고 재시도를 허용한다.
- 완료 저장 성공/XACK 실패 후 재시도는 emit 없이 ACK한다.
- 손상 JSON, null envelope, 홀수/중복 필드, 키 불일치, 미지원 스키마, 잘못된 좌표/정수는 ACK하고 다음 정상 이벤트를 처리한다.
- 죽은 consumer가 읽기만 한 엔트리를 새 consumer가 XAUTOCLAIM으로 회수해 전달/ACK한다.
- 앱 재생성 후에도 완료 receipt/버전이 유지되어 과거 이벤트를 재전송하지 않는다.
- 큰 PEL 회수 중에도 새 이벤트가 처리된다.
- 경로 블로킹 중 위치 발행/알림 전달이 막히지 않고 경로 stop이 알림 소비자를 끊지 않는다.
- 기존 연결/위치/양보 알림 E2E를 유지한다. 테스트 키/그룹은 운영 키와 분리하고 모든 소비자 종료 후 테스트 데이터만 정리한다.

구현 완료 검증 명령: npm run test, npm run typecheck, npm run build.
실제 Redis 7.4 + Socket.IO를 사용하는 통합/E2E와 파서/설정 테스트를 추가했다. 전체 테스트는 `REDIS_PORT=63790 npm test`로 실행한다. 명령 실패/무응답, 재시작, PEL 회수, wire 필드 제한까지 테스트 범위에 포함한다.

## 10. 채택한 결정과 남은 범위

권장 기본안:

- 단일 활성 Gateway + Redis 영속 상태 + 로컬 emit 성공을 전달 경계로 채택.
- 세션 없는 최신 경로는 PEL 보류. 종료/만료 계약은 후속으로 정의.
- 신규 wire 이벤트 `emergency.route.updated`와 dispatchId/eventId를 포함한 메시지로 통일.
- 클라이언트 연동 변경 전에는 경로 autostart 비활성화.

이 기본안으로 Gateway 구현을 진행할 수 있지만, 다중 활성 인스턴스 운영 또는 실제 adapter 수신까지 완료 조건에 포함한다면 범위를 먼저 확장해야 한다.
