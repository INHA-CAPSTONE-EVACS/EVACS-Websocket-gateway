# EVACS WS Server

`ws-server.pdf`(상세설계서 2.4 WebSocket Gateway)의 NestJS 구현.
차량 클라이언트와의 실시간 연결을 유지하고, 위치 이벤트를 메시지 브로커로 발행하며,
브로커에서 받은 알림 이벤트(양보 발령/해제, 긴급차량 경로 업데이트)를 대상 차량으로 전송한다.

## 스택

- NestJS 11 + `@nestjs/websockets` / `@nestjs/platform-socket.io` (Socket.IO)
- Redis Streams (소비자 그룹 기반, ack 지원)
- Jest e2e (실제 Redis 사용)

## 구조 (설계서 클래스 1:1)

```
src/
  contracts/            계층 간 계약(인터페이스/DTO)만 모아 둔 곳
    vehicle.contracts.ts    VehicleContext
    location.contracts.ts   LocationUpdatePayload / LocationAck / LocationUpdatedEvent / LocationProcessResult
    alert.contracts.ts      YieldAlertEvent / YieldAlertMessage / DeliveryResult
    messaging.contracts.ts  EventPublisher / EventSubscriber / PublishReceipt + DI 토큰
  ws/
    ws.gateway.ts         WsGateway          handleConnection / handleLocation / handleDisconnect
  session/
    session-registry.interface.ts  SessionRegistry (interface)
    ws-session.registry.ts         WsSessionRegistry  register / find / isCurrent / remove
  location/
    location-message.service.ts    LocationMessageService  handleLocation
    location.validator.ts          validateLocationDto
  alert/
    alert-message.service.ts       AlertMessageService  deliver / createAlertMessage
    ws-message.sender.ts           WsMessageSender      sendToVehicle
  messaging/
    redis.client.ts                RedisClient          connect / close
    redis-event.publisher.ts       RedisEventPublisher  publish (XADD)
    redis-event.subscriber.ts      RedisEventSubscriber start / onMessage / acknowledge / stop
    redis-route.subscriber.ts      RedisRouteSubscriber 경로 소비 / PEL 회수 / ACK / stop
  route/
    route-event.parser.ts          envelope 및 payload 런타임 검증
    route-state.store.ts           Redis 최신 관측 상태 / 완료 영수증 (Lua)
    route-message.service.ts       버전 판단 / 전송 / 완료 기록 조정
    route-message.sender.ts        대상 차량 경로 메시지 emit
```

의존 방향: `WsModule → LocationModule → MessagingModule → AlertModule → SessionModule`.
Gateway와 Sender는 구현체가 아니라 `SessionRegistry` / `EventPublisher` 인터페이스에만 의존한다.

## 와이어 프로토콜 (Socket.IO)

연결: `ws://host:8080?vehicleId=<id>&vehicleType=<type>` (handshake `auth`도 허용)

| 방향 | 이벤트 | payload |
|---|---|---|
| S→C | `connection.ready` | `{ vehicleId, vehicleType, connectedAt }` |
| C→S | `location.update` (ack) | `{ vehicleId, latitude, longitude, speedMps, headingDegrees, measuredAt, sequence, laneIndex?, laneCount? }` |
| S→C | ack 응답 | `{ status: 'ACCEPTED' \| 'REJECTED', sequence, reason? }` |
| S→C | `yield.alert` | Worker가 만든 `YIELD_ALERT_REQUESTED` payload + `type` |
| S→C | `yield.alert.cleared` | Worker가 만든 `YIELD_ALERT_CLEAR_REQUESTED` payload + `type` |
| S→C | `emergency.route.updated` | 경로 전용 스트림 소비자의 `{ type: 'EMERGENCY_ROUTE_UPDATED', dispatchId, eventId, routeVersion, details }` (이 모양은 Gateway 소유다) |

`laneIndex`는 진행방향 기준 가장 오른쪽이 0이며, 실제 GPS 소스에서는 생략된다
(`@evacs/client-core`의 `VehicleLocation` 계약과 동일).

## 브로커 계약 (Redis Streams)

| 용도 | 기본 키 | 방식 |
|---|---|---|
| 위치 이벤트 발행 | `evacs:stream:location-updated` | `XADD MAXLEN ~ 10000 ... eventId <id> vehicleId <id> payload <json>` |
| 차량별 최신 위치 | `evacs:vehicle:location` | `HSET <key> <vehicleId> <json>` — `occurredAt`이 더 새로울 때만 갱신 |
| 알림 이벤트 수신 | `stream:alert:event` | 그룹 `ws-server`, `eventKey` + `event` envelope, `XREADGROUP` → 처리 후 `XACK` |
| 경로 업데이트 수신 | `stream:evacs_route:update` | 그룹 `ws-gateway-route`, `eventKey` + `event` envelope, `XREADGROUP`/`XAUTOCLAIM` → 완료 후 `XACK` |
| dispatch별 경로 상태 | `evacs:route:state` | hash: dispatchId → 최신 관측/전달 완료 이벤트 |
| 경로 처리 영수증 | `evacs:route:receipt` | hash: eventKey → SENT / STALE / CONFLICT |

위치 보고는 스트림 추가와 스냅샷 해시 갱신을 파이프라인으로 묶어 1왕복에 처리한다.
스트림은 "무슨 일이 있었나"를 소비자에게 밀어 주는 이벤트 로그이고, 해시는 "지금 어디 있나"를
차량당 필드 1개로 들고 있는 현재 상태다. 같은 차량이 다시 보고하면 해시는 덮어쓰이므로
메모리가 보고 횟수가 아니라 차량 수에 비례한다. 특정 차량 위치만 알고 싶은 쪽은 스트림을
되감지 않고 `HGET evacs:vehicle:location <vehicleId>`, 전체는 `HGETALL`로 읽으면 된다.

스트림에는 `MAXLEN ~` 근사 트림 상한을 둔다. 트림이 없으면 소비자가 붙기 전까지 무한히 쌓인다.
단, **소비자 워커가 붙으면 길이 기준 트림은 쓸 수 없다** — `XADD MAXLEN`은 소비자 그룹의
PEL/lag을 보지 않고 자르므로, 워커가 아직 읽지 않은 엔트리가 조용히 사라진다. 더 나쁜 것은
그 유실이 관측되지 않는다는 점이다(`XINFO GROUPS`가 `lag 0`으로 보고한다). 워커를 붙일 때는
보존 시간 기준(`XTRIM MINID`)으로 바꾸거나, "최근 N초만 보관하고 놓친 건 건너뛴다"를 정책으로
명시해야 한다.

스냅샷 해시는 `occurredAt`(서버가 찍는 시각)이 저장된 값보다 새로울 때만 덮어쓴다(Lua CAS).
`handleLocation`이 동시에 실행되면 Redis 도달 순서가 뒤바뀔 수 있고, 그냥 `HSET`하면 늦게
도착한 오래된 위치가 최신을 덮어 스냅샷이 역행한다. 클라이언트의 `measuredAt`은 기기 시계를
믿어야 해서 쓸 수 없고, `sequence`는 클라이언트가 재시작하면 0으로 리셋되어 가드로 쓸 수 없다.

해시 필드는 자동으로 지워지지 않으므로, 차량이 떠난 뒤에도 마지막 위치가 남는다. 소비 측은
payload의 `occurredAt`으로 신선도를 판단해야 한다.

Pub/Sub이 아니라 소비자 그룹을 쓰는 이유는 ack이 필요해서다. 전송이 일시적으로 실패하면
(`SOCKET_CLOSED`) ack하지 않아 PEL에 남고 재전달된다. 영구 실패(`NO_SESSION`,
`INVALID_EVENT`)는 재시도해도 결과가 같으므로 ack하고 버린다.

알림 발행 예시:

```sh
redis-cli -p 6401 XADD stream:alert:event '*' \
  eventKey "DSP-001:1:YIELD_ALERT_REQUESTED:CAR_001" \
  event '{"eventId":"DSP-001:1:YIELD_ALERT_REQUESTED:CAR_001","eventType":"YIELD_ALERT_REQUESTED","schemaVersion":1,"occurredAt":"2026-11-24T09:30:00.000Z","producer":"emergency-worker","payload":{"alertId":"yield-abc123","emergencyId":"EMG-001","dispatchId":"DSP-001","emergencyVehicleId":"AMB-001","targetVehicleId":"CAR_001","approachDirection":"REAR","estimatedArrivalSeconds":15,"recommendedAction":"YIELD_WHEN_SAFE","reason":"SAME_ROUTE_AHEAD","decisionVersion":1,"expiresAt":"2026-11-24T09:30:20.000Z"}}'
```

## 알림 이벤트 소비 (`stream:alert:event`)

계약의 SoT는 **Emergency-Worker 구현**(`Emergency-Worker/src/domain/contracts.ts`)이다.
Worker가 세 가지 이벤트를 **이 스트림 하나로** 발행하고 Gateway가 소비한다.
`YIELD_ALERT_REQUESTED` / `YIELD_ALERT_CLEAR_REQUESTED` / `ROUTE_UPDATE_REQUESTED`.
이름을 Gateway 쪽에서 바꿔 부르면(`...ISSUED`/`...CLEARED`) 해제 이벤트가 조용히 버려진다.

- 엔트리 필드는 `eventKey`(업무 멱등성 키 `{dispatchId}:{decisionVersion}:{eventType}:{targetVehicleId}`)와
  `event`(표준 Envelope JSON) 쌍이다. Redis entry ID는 ACK/로그 전용이다.
- Envelope은 `{eventId, eventType, schemaVersion, occurredAt, producer, payload}`다.
  `eventType`으로 소켓 이벤트를 고르고, `schemaVersion`이 1이 아니면 로그 후 ACK한다.
  Worker는 `eventId`에 `eventKey`와 같은 값을 쓰지만, 같은지 검사하지는 않는다.
- 클라이언트로는 `{ type: eventType, ...payload }`를 보낸다. **payload 필드를 골라 재조립하지
  않는다** — `approachDirection`, `recommendedAction`, `reason` 등은 Worker가 만든다.
  Gateway가 고르면 Worker가 필드를 추가할 때마다 조용히 유실된다.
- 라우팅 키는 `payload.targetVehicleId`다. Worker는 세 이벤트 모두 이 필드를 싣는다. 없으면 폐기한다.
- **`expiresAt`으로 폐기하지 않는다.** 알림을 끄는 것은 `YIELD_ALERT_CLEAR_REQUESTED`
  하나뿐이고(클라이언트도 해제 수신 전까지 알림을 유지한다), Worker는 결정이 바뀌지 않으면
  재발행하지 않는다. 만료를 이유로 버리면 재전달이 TTL보다 늦어진 알림이 영구히 사라진다.
- ACK 정책: 전송 성공과 영구 실패(`NO_SESSION`, `INVALID_EVENT`, 해석 불가)는 ACK,
  `SOCKET_CLOSED`와 예외만 ACK 보류로 재전달한다.
- `eventKey` 기반 중복 제거는 하지 않는다. 재전달 시 같은 알림이 다시 갈 수 있고(at-least-once),
  `ROUTE_UPDATE_REQUESTED`에도 dispatch별 `routeVersion` 역행 차단이 없다 — 그 가드는 아래
  경로 전용 스트림 소비자에만 있다. 이 스트림으로 온 `ROUTE_UPDATE_REQUESTED`는 Worker payload를
  그대로(`{ type, ...payload }`) 내보내므로, 경로 전용 소비자가 보내는 `details` 모양과 다르다 —
  차량 클라이언트(`@evacs/client-core`)는 경로 전용 소비자 쪽 모양만 처리한다.

## 경로 업데이트 소비

`gateway-route-stream-consumer-guide.md`의 전용 Stream 계약을 사용한다. 평면 `payload`나
혼합 알림 스트림 `stream:alert:event`를 경로 입력으로 사용하지 않는다. 기본 자동 시작은
비활성화이며, 연동 준비 후 `EVACS_ROUTE_UPDATE_AUTOSTART=true`로 켠다.

- 최초 그룹은 `$ MKSTREAM`으로 생성하므로 기존 보관 이벤트는 재생하지 않는다. 이미 존재하는 그룹의 PEL은 복구한다.
- `eventKey === event.eventId`를 검증하고 eventKey로 중복을 제거한다. Redis entry ID는 ACK/로그 전용이다.
- dispatch별 최신 관측 버전보다 낮은 버전은 전송하지 않는다. 같은 버전의 다른 eventKey는 충돌로 기록/ACK하며 먼저 관측한 이벤트를 유지한다.
- 최신 관측 상태와 전달 완료 상태를 분리한다. 상태 저장 후 전송에 실패해도 동일 eventKey 재시도는 계속 전달을 시도한다.
- 소켓 emit 성공 → Lua로 완료 상태/영수증 저장 → XACK 순서다. emit 이후 저장 실패 시 중복 전송은 가능하다. 클라이언트 실제 수신을 보장하지 않는다.
- 세션 없음/소켓 비활성/Redis 오류/emit 예외는 ACK하지 않는다. 손상 메시지와 미지원 스키마는 로그 후 ACK한다. 알림의 NO_SESSION 폐기 정책과 다르다.
- 경로 전용 명령/블로킹 연결을 사용한다. 명령은 준비 대기와 응답 대기를 각각 COMMAND_TIMEOUT_MS 이내로 제한하고, 오프라인 쓰기 큐/미완료 명령 자동 재전송을 끈다.
- 회수는 XAUTOCLAIM 한 페이지(COUNT 10)와 신규 읽기를 교차 수행하며 커서를 유지한다. Redis 6.2+가 필요하며 지원하지 않으면 경로 소비 시작을 실패시킨다.
- 상태는 `latest`/`completed`에 원본 이벤트 JSON을 문자열로 담는다(`completed` 초기값 false). Lua 재인코딩으로 버전/좌표 정밀도가 달라지지 않게 하기 위함이다.
- 상태/영수증에 임의 TTL은 없다. dispatch 종료 및 보존 기간에 따른 정리는 별도 정책이 필요하다. 재시작 이후 유지하려면 Redis 영속화가 필요하며, 로컬 compose는 영속화를 끈 테스트용이다.
- `XPENDING <stream> <group>`으로 적체/가장 오래된 pending을 관찰한다. 만료 계약이 없어 영구 오프라인 차량의 최신 경로는 계속 PEL에 남을 수 있다.

단일 활성 Gateway만 지원한다. 소비자 그룹을 공유한다고 로컬 소켓 세션의 인스턴스 간
라우팅이나 같은 dispatch의 동시 emit 순서가 해결되는 것은 아니다.

클라이언트 연동은 별도다. `client-core`는 dispatchId/eventId 계약 및 dispatch별 버전 비교가
필요하고, SUMO adapter는 `emergency.route.updated` 리스너를 추가해야 한다. 이 레포의
테스트는 실제 Redis + Socket.IO 클라이언트까지 검증하며 다른 레포는 수정하지 않는다.

## 환경 변수

`@nestjs/config`의 `ConfigModule`로 관리한다. 앱 시작 시 레포 루트의 `.env`를 자동으로
읽으며, 셸에 export된 값이 `.env`보다 우선한다. `cp .env.example .env`로 시작하면 된다.

읽기·기본값·형 변환은 `src/config/configuration.ts` 한 곳에 모여 있고, 애플리케이션 코드는
`process.env`를 직접 보지 않고 `ConfigService`로만 접근한다. `X=`(빈 값)은 "설정하지 않음"으로
취급해 기본값이 적용되며, 숫자/불리언에 잘못된 값이 들어오면 부팅 시 예외로 막는다.

| 이름 | 기본값 |
|---|---|
| `PORT` | `8080` |
| `REDIS_HOST` / `REDIS_PORT` | `127.0.0.1` / `6379` |
| `REDIS_USERNAME` / `REDIS_PASSWORD` | (없음) |
| `EVACS_LOCATION_STREAM` | `evacs:stream:location-updated` |
| `EVACS_LOCATION_SNAPSHOT_KEY` | `evacs:vehicle:location` |
| `EVACS_LOCATION_STREAM_MAXLEN` | `10000` |
| `EVACS_ALERT_STREAM` | `stream:alert:event` |
| `EVACS_ALERT_GROUP` | `ws-server` |
| `EVACS_CONSUMER_NAME` | `ws-<pid>` |
| `EVACS_BLOCK_MS` | `5000` |
| `EVACS_SUBSCRIBER_AUTOSTART` | `true` (`false`면 수동 `start()`) |
| `EVACS_ROUTE_UPDATE_AUTOSTART` | `false` |
| `EVACS_ROUTE_UPDATE_STREAM` | `stream:evacs_route:update` |
| `EVACS_ROUTE_UPDATE_GROUP` | `ws-gateway-route` |
| `EVACS_ROUTE_UPDATE_CONSUMER_NAME` | `ws-route-<hostname>-<pid>` |
| `EVACS_ROUTE_UPDATE_BLOCK_MS` | `5000` |
| `EVACS_ROUTE_UPDATE_CLAIM_IDLE_MS` | `30000` |
| `EVACS_ROUTE_UPDATE_COMMAND_TIMEOUT_MS` | `5000` |
| `EVACS_ROUTE_UPDATE_STATE_KEY` | `evacs:route:state` |
| `EVACS_ROUTE_UPDATE_RECEIPT_KEY` | `evacs:route:receipt` |

경로 시간 설정은 양의 safe integer이며 CLAIM_IDLE_MS는 COMMAND_TIMEOUT_MS보다 커야 한다.
실제 CLAIM_IDLE_MS는 준비/저장/전송/완료를 포함한 정상 처리 최대 지연보다 충분히 크게 둔다.

## 실행

로컬(소스 직접 실행):

```sh
docker compose -f docker/compose.yml up -d --wait   # Redis (호스트 6401)
npm install
npm run build && npm start                          # .env의 PORT/REDIS_* 사용
```

컨테이너로:

```sh
docker compose -f docker/compose.yml     up -d --wait    # Redis
docker compose -f docker/compose.app.yml up -d --build    # 앱
```

앱 컨테이너는 `network_mode: host`라 포트 매핑이 없다. `PORT`가 호스트에 직접 바인딩되고
`REDIS_HOST=127.0.0.1`로 호스트의 Redis에 붙으므로 `.env`를 그대로 주입하면 된다.
Docker Desktop(macOS/Windows)에서는 Settings > Resources > Network의 호스트 네트워킹을
켜야 하고, 그때도 호스트가 아니라 내부 VM의 네트워크 namespace를 공유한다.

## 테스트

```sh
npm test   # 실제 Redis(기본 63790) 필요
```

e2e가 검증하는 것 — 연결 수립/식별정보 누락 시 종료/중복 연결 시 이전 소켓 종료,
유효 위치의 ACCEPTED ack과 스트림 발행, 잘못된 위치의 REJECTED와 미발행,
알림 전달과 XACK, 세션 없는 차량 알림의 적체 없음, 만료 알림 미전송,
세 이벤트 타입이 각자의 소켓 이벤트로 전달되는 것과 해석 불가 엔트리의 ACK.
추가 경로 테스트는 envelope 검증, 멱등성/버전 충돌, 전송·저장·ACK 실패 복구,
중단 consumer PEL 회수, 큰 PEL 처리 중 신규 메시지 소비, 재시작 후 상태 유지 및 연결 분리를 검증한다.
테스트 Redis 포트는 `REDIS_PORT=63790 npm test`처럼 명시할 수 있다.

## 알려진 제약

- **단일 인스턴스 전제.** `WsSessionRegistry`가 메모리 Map이라 수평 확장 시 알림이 소켓을
  보유하지 않은 인스턴스로 갈 수 있다. 확장할 때는 같은 인터페이스로 공유 저장소 구현을 추가하고
  소유 인스턴스로 라우팅해야 한다.
- **인증 없음.** 핸드셰이크의 `vehicleId`를 그대로 신뢰한다. 토큰 검증은 미구현.
  단, 위치 payload의 `vehicleId`는 무시하고 세션 컨텍스트 값을 쓴다.
- **경로 클라이언트 연동 미완료.** SUMO adapter는 Socket.IO 기반이지만 경로 이벤트 리스너와
  client-core의 dispatch별 버전 처리는 별도 변경이 필요하다. 위 경로 소비 절을 참고한다.
- `YIELD_ALERT_ACKNOWLEDGED`(클라이언트 수신 확인)는 미구현.
