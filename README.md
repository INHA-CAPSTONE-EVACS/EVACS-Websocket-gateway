# EVACS WS Server

`ws-server.pdf`(상세설계서 2.4 WebSocket Gateway)의 NestJS 구현.
차량 클라이언트와의 실시간 연결을 유지하고, 위치 이벤트를 메시지 브로커로 발행하며,
브로커에서 받은 양보 알림을 대상 차량으로 전송한다.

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
| S→C | `yield.alert` | `{ type: 'YIELD_ALERT_ISSUED', alertId, alertVersion, expiresAt, details? }` |

`laneIndex`는 진행방향 기준 가장 오른쪽이 0이며, 실제 GPS 소스에서는 생략된다
(`@evacs/client-core`의 `VehicleLocation` 계약과 동일).

## 브로커 계약 (Redis Streams)

| 용도 | 기본 키 | 방식 |
|---|---|---|
| 위치 이벤트 발행 | `evacs:stream:location-updated` | `XADD MAXLEN ~ 10000 ... eventId <id> vehicleId <id> payload <json>` |
| 차량별 최신 위치 | `evacs:vehicle:location` | `HSET <key> <vehicleId> <json>` — `occurredAt`이 더 새로울 때만 갱신 |
| 양보 알림 수신 | `evacs:stream:yield-alert` | 그룹 `ws-server`로 `XREADGROUP` → 처리 후 `XACK` |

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
(`SOCKET_CLOSED`) ack하지 않아 PEL에 남고 재전달된다. 영구 실패(`NO_SESSION`, `EXPIRED`,
`INVALID_EVENT`)는 재시도해도 결과가 같으므로 ack하고 버린다.

알림 발행 예시:

```sh
redis-cli -p 63790 XADD evacs:stream:yield-alert '*' payload \
  '{"alertId":"a1","alertVersion":1,"vehicleId":"CAR_001","issuedAt":"2026-11-09T01:00:00Z","expiresAt":"2026-11-09T01:00:30Z"}'
```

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
| `EVACS_ALERT_STREAM` | `evacs:stream:yield-alert` |
| `EVACS_ALERT_GROUP` | `ws-server` |
| `EVACS_CONSUMER_NAME` | `ws-<pid>` |
| `EVACS_BLOCK_MS` | `5000` |
| `EVACS_SUBSCRIBER_AUTOSTART` | `true` (`false`면 수동 `start()`) |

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
알림 전달과 XACK, 세션 없는 차량 알림의 적체 없음, 만료 알림 미전송.

## 알려진 제약

- **단일 인스턴스 전제.** `WsSessionRegistry`가 메모리 Map이라 수평 확장 시 알림이 소켓을
  보유하지 않은 인스턴스로 갈 수 있다. 확장할 때는 같은 인터페이스로 공유 저장소 구현을 추가하고
  소유 인스턴스로 라우팅해야 한다.
- **인증 없음.** 핸드셰이크의 `vehicleId`를 그대로 신뢰한다. 토큰 검증은 미구현.
  단, 위치 payload의 `vehicleId`는 무시하고 세션 컨텍스트 값을 쓴다.
- **클라이언트 전송 계층 불일치.** `evacs-sumo-adapter`의 `EvacsWsTransport.ts`는 raw `ws`에
  `{event, requestId, payload}` 봉투를 가정한 잠정 구현이다. 이 서버는 설계서대로 Socket.IO다.
  어댑터/RN 앱을 붙이려면 `EvacsWsTransport`를 `socket.io-client` 기반으로 교체해야 한다.
- `YIELD_ALERT_ACKNOWLEDGED`(클라이언트 수신 확인)와 `YIELD_ALERT_CLEARED` /
  `EMERGENCY_ROUTE_UPDATED`는 설계서 범위 밖이라 미구현.
