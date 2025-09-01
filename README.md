# DumQ MQTT Broker

DumQ MQTT 라이브러리를 사용한 간단하고 강력한 MQTT broker입니다. **MQTT 3.1.1과 5.0을 모두 지원**합니다.

## 기능

### MQTT 3.1.1 프로토콜 지원
- **표준 MQTT 프로토콜**: MQTT 3.1.1 완전 지원
- **QoS 레벨**: QoS 0, 1, 2 지원
- **와일드카드 지원**: `+` 및 `#` 와일드카드 토픽 지원
- **Retained 메시지**: 마지막 메시지 보존 및 전달
- **Will 메시지**: Last Will and Testament 지원

### MQTT 5.0 고급 기능
- **User Properties**: 사용자 정의 키-값 속성
- **Message Expiry Interval**: 메시지 자동 만료
- **Topic Alias**: 토픽 이름 별칭으로 대역폭 절약
- **Response Topic & Correlation Data**: 요청-응답 패턴 지원
- **Subscription Identifier**: 구독 식별자
- **Content Type**: 메시지 콘텐츠 타입 지정
- **Shared Subscriptions**: 로드 밸런싱을 위한 공유 구독
- **Enhanced Message Properties**: 확장된 메시지 속성
- **No Local & Retain As Published**: 고급 구독 옵션

### 공통 기능
- **클라이언트 관리**: 연결된 클라이언트 추적 및 관리
- **구독 관리**: 토픽 기반 구독 시스템
- **메시지 라우팅**: 효율적인 메시지 전달
- **인증**: 사용자명/비밀번호 기반 인증
- **HTTP API**: RESTful API를 통한 broker 모니터링
- **통계**: 실시간 broker 통계 정보

## 설치 및 실행

### 의존성

- Rust 1.70+
- dumq-mqtt 라이브러리 (../dumq-mqtt)

### 빌드

```bash
cargo build --release
```

### 실행

#### 기본 설정 (MQTT 5.0)
```bash
cargo run --release
```

#### MQTT 3.1.1 모드
```bash
cargo run --release -- --protocol-version 4
```

#### 사용자 정의 설정
```bash
cargo run --release -- \
  --host 0.0.0.0 \
  --port 1883 \
  --api-port 8080 \
  --max-connections 1000 \
  --protocol-version 5 \
  --enable-mqtt-v5
```

### 명령행 옵션

- `-h, --host`: MQTT broker 바인드 주소 (기본값: 127.0.0.1)
- `-p, --port`: MQTT broker 포트 (기본값: 1883)
- `--api-port`: HTTP API 포트 (기본값: 8080)
- `-c, --max-connections`: 최대 연결 수 (기본값: 100)
- `-s, --max-packet-size`: 최대 패킷 크기 (기본값: 1MB)
- `-a, --allow-anonymous`: 익명 연결 허용 (기본값: true)
- `--enable-auth`: 인증 활성화
- `--enable-api`: HTTP API 활성화 (기본값: true)
- `--protocol-version`: MQTT 프로토콜 버전 (4: 3.1.1, 5: 5.0, 기본값: 5)
- `--enable-mqtt-v5`: MQTT 5.0 기능 활성화 (기본값: true)

## 로깅

브로커는 `log4rs`를 사용하여 로그를 관리합니다. 로그는 콘솔과 파일에 동시에 출력됩니다.

### 로그 파일 위치
- 현재 로그: `logs/dumq-broker.log`
- 로그 롤링: `logs/dumq-broker-1.log`, `logs/dumq-broker-2.log`, ...

### 로그 설정
- 로그 레벨: INFO
- 파일 크기 제한: 10MB
- 보관 파일 수: 5개
- 로그 포맷: `{날짜} [{레벨}] {모듈} - {메시지}`

### 로그 설정 변경
`log4rs.yaml` 파일을 수정하여 로그 설정을 변경할 수 있습니다:

```yaml
refresh_rate: 30 seconds

appenders:
  stdout:
    kind: console
    encoder:
      pattern: "{d(%Y-%m-%d %H:%M:%S)} [{l}] {t} - {m}{n}"

  file:
    kind: rolling_file
    path: "logs/dumq-broker.log"
    encoder:
      pattern: "{d(%Y-%m-%d %H:%M:%S)} [{l}] {t} - {m}{n}"
    policy:
      trigger:
        kind: size
        limit: 10mb
      roller:
        kind: fixed_window
        pattern: logs/dumq-broker-{}.log
        base: 1
        count: 5

root:
  level: info
  appenders:
    - stdout
    - file
```

## MQTT 5.0 기능 사용법

### User Properties
```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "sensors/temperature",
    "payload": "22.5",
    "qos": 1,
    "user_properties": [
      {"key": "device_id", "value": "sensor_001"},
      {"key": "location", "value": "room_a"},
      {"key": "timestamp", "value": "2024-01-01T00:00:00Z"}
    ]
  }'
```

### Message Expiry
```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "alerts/temp_high",
    "payload": "Temperature too high!",
    "qos": 1,
    "message_expiry_interval": 300
  }'
```

### Response Topic & Correlation Data
```bash
curl -X POST http://localhost:8080/publish \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "api/request",
    "payload": "get_sensor_data",
    "qos": 1,
    "response_topic": "api/response",
    "correlation_data": "req_12345"
  }'
```

### Shared Subscriptions
```bash
# 구독
curl -X POST http://localhost:8080/subscribe \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "sensors/+/data",
    "qos": 1,
    "shared_name": "worker_group"
  }'

# MQTT 클라이언트에서 직접 구독
# $share/worker_group/sensors/+/data
```

## HTTP API

broker는 HTTP API를 통해 모니터링 및 제어가 가능합니다.

### 엔드포인트

#### 기본 엔드포인트
- `GET /health` - 헬스 체크
- `GET /stats` - broker 통계
- `GET /clients` - 연결된 클라이언트 목록
- `GET /subscriptions` - 활성 구독 목록
- `GET /retained` - 보존된 메시지 목록

#### MQTT 5.0 전용 엔드포인트
- `GET /shared-subscriptions` - 공유 구독 목록
- `GET /topic-aliases/:client_id` - 클라이언트별 토픽 별칭
- `POST /publish` - 메시지 발행 (MQTT 5.0 속성 지원)
- `POST /subscribe` - 토픽 구독 (MQTT 5.0 옵션 지원)

### 예시

#### 통계 조회
```bash
curl http://localhost:8080/stats
```

#### 클라이언트 목록 조회
```bash
curl http://localhost:8080/clients
```

#### 공유 구독 조회
```bash
curl http://localhost:8080/shared-subscriptions
```

#### 토픽 별칭 조회
```bash
curl http://localhost:8080/topic-aliases/my_client_id
```

## 테스트

### 기본 테스트 클라이언트
```bash
cargo run --example test_client
```

### MQTT 5.0 테스트 클라이언트
```bash
cargo run --example mqtt_v5_client
```

## 프로젝트 구조

```
src/
├── main.rs          # 메인 실행 파일
├── lib.rs           # 라이브러리 모듈 선언
├── broker.rs        # MQTT broker 핵심 로직 (MQTT 5.0 지원)
└── api.rs           # HTTP API 서버 (MQTT 5.0 기능 포함)

examples/
├── test_client.rs      # 기본 테스트 클라이언트
└── mqtt_v5_client.rs  # MQTT 5.0 기능 테스트 클라이언트

Cargo.toml           # 프로젝트 의존성
README.md            # 프로젝트 문서
```

## MQTT 클라이언트 연결

### 표준 MQTT 클라이언트

#### Mosquitto 클라이언트
```bash
# 구독
mosquitto_sub -h localhost -p 1883 -t "test/topic"

# 발행
mosquitto_pub -h localhost -p 1883 -t "test/topic" -m "Hello World"
```

#### Python Paho MQTT
```python
import paho.mqtt.client as mqtt

client = mqtt.Client(protocol=mqtt.MQTTv5)  # MQTT 5.0 사용
client.connect("localhost", 1883, 60)

# 구독
client.subscribe("test/topic")

# 발행
client.publish("test/topic", "Hello World")

client.loop_forever()
```

### MQTT 5.0 고급 기능 사용

#### Shared Subscriptions
```python
# 공유 구독으로 로드 밸런싱
client.subscribe("$share/worker_group/sensors/+/data")
```

#### User Properties
```python
# 사용자 속성과 함께 메시지 발행
properties = {
    'user_properties': [
        ('device_id', 'sensor_001'),
        ('location', 'room_a')
    ]
}
client.publish("sensors/temperature", "22.5", properties=properties)
```

## 인증

인증을 활성화하면 다음 계정을 사용할 수 있습니다:

- `admin/admin123`
- `user/password`

## 성능

- **동시 연결**: 최대 1000개 (설정 가능)
- **메시지 처리**: 비동기 처리로 높은 처리량
- **메모리 사용**: 효율적인 메모리 관리
- **확장성**: 수평 확장 가능한 아키텍처
- **MQTT 5.0 최적화**: Topic Alias로 대역폭 절약

## 로깅

broker는 구조화된 로깅을 제공합니다. 로그 레벨을 설정하려면:

```bash
RUST_LOG=info cargo run --release
```

## 라이센스

MIT License

## 기여

버그 리포트, 기능 요청, 풀 리퀘스트를 환영합니다!

## MQTT 5.0 참고 자료

- [MQTT 5.0 Specification](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)
- [MQTT 5.0 Features](https://mqtt.org/mqtt5/)
- [Shared Subscriptions](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901169)
