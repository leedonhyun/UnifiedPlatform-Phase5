# Unified Realtime & Distributed Event Platform (URDEP)

**.NET 10.0 이상 (C# 14, NativeAOT 및 `System.IO.Pipelines` / `Sequence<byte>` 지향)** 기반의 통합 실시간 통신 및 분산 이벤트 스트리밍 플랫폼입니다.  
Clean Architecture(`01.Core` / `02.Infrastructure` / `03.Presentation`)와 의존성 역전 원칙(DIP)을 기반으로 다중 디바이스 동기화, 하이브리드 파일 파이프라인, WebRTC 화상/화면 공유를 통합합니다.

---

## 1. 솔루션 구조 (`UnifiedPlatform.slnx`)

```text
UnifiedPlatform.slnx
├── src/
│   ├── 01.Core/
│   │   ├── UnifiedPlatform.Domain/               # 순수 도메인 모델 (DeviceSession, StreamEvent, ClusterEnvelope, FileUploadSession, WebRtcCallSession)
│   │   └── UnifiedPlatform.Application/          # 포트(Interface), NativeAOT JSON 컨텍스트, 라우터, 청크 업로드, TURN 자격 증명 유스케이스
│   ├── 02.Infrastructure/
│   │   ├── UnifiedPlatform.Persistence.InMemory/ # 인메모리 이벤트 로그, 오프셋 커밋, 청크 업로드 세션 저장소
│   │   ├── UnifiedPlatform.Persistence.Postgres/ # PostgreSQL COPY 바이너리 배치 워커 + 오프셋 커밋 + 업로드 세션 테이블
│   │   ├── UnifiedPlatform.Backplane.InMemory/   # 단일 노드 로컬 루프백 백플레인
│   │   ├── UnifiedPlatform.Backplane.Nats/       # NATS 와일드카드 Subject 초저지연 클러스터 백플레인
│   │   ├── UnifiedPlatform.Backplane.Redis/      # Redis Pub/Sub 분산 클러스터 백플레인
│   │   ├── UnifiedPlatform.Storage.Local/        # 로컬 디스크 / 공유 NAS 청크 이어올리기(SHA-256 검증) & Range 다운로드
│   │   └── UnifiedPlatform.Storage.S3/           # AWS S3 / MinIO / Garage 호환 Multipart Upload & Range 다운로드 (NativeAOT SigV4)
│   └── 03.Presentation/
│       ├── UnifiedPlatform.Transport.WebSocket/  # WebSocket + Nerdbank.Streams(Sequence<byte>) 연결 어댑터
│       └── UnifiedPlatform.Server.Host/          # .NET 10 Kestrel 실행 호스트, REST/Resumable/WebRTC API, 웹 클라이언트 UI
```

---

## 2. 현재까지 구현된 기능 상세 (Phase 1 ~ Phase 4 완료)

### Phase 1: Clean Architecture 기반 재구축 및 다중 디바이스 세션 엔진
* **계층 분리 및 DIP 적용:** `UnifiedPlatform.Domain`과 `UnifiedPlatform.Application`을 코어 계층으로 분리하고, 외부 의존성(Npgsql, StackExchange.Redis, NATS.Net, HTTP 스토리지 등)을 인프라 어댑터로 격리했습니다.
* **NativeAOT 직렬화(`PlatformJsonContext`):** `System.Text.Json` Source Generator 기반으로 리플렉션 없이 모든 제어/시그널링/업로드/백플레인 패킷을 직렬화·역직렬화합니다.
* **다중 디바이스 세션 레지스트리(`InMemoryConnectionRegistry`):** 한 사용자(`UserId`)가 PC, 노트북, 스마트폰 등 여러 기기에서 동시 접속할 수 있도록 `UserId -> { ConnectionId -> IClientConnection }` 이중 구조로 관리하며, 활성 기기 목록(`DEVICE_LIST`) 푸시 및 특정 기기 지정 전송(`DEVICE_DIRECT`)을 지원합니다.
* **다중 채널 바이너리 프레이밍(`0x01` ~ `0x04`):** 단일 소켓 위에서 1바이트 채널 프리픽스 규격으로 트래픽을 구분합니다.
  * `0x01` (**Control & Chat**): `PING`, `SUBSCRIBE`, `ACK_OFFSET`, `CHAT`, `CLIPBOARD`, `DEVICE_DIRECT`, `BINARY_RELAY_REDIRECT`
  * `0x02` (**Fast Binary Relay**): `[0x02][4B MetaLen][Meta JSON][Raw Bytes]` 기반 5MB 이하 소용량 파일/바이너리 즉시 릴레이
  * `0x03` (**WebRTC Signaling**): `CALL_INVITE`, `CALL_ACCEPT`, `CALL_REJECT`, `CALL_HANGUP`, `OFFER`, `ANSWER`, `ICE_CANDIDATE`
  * `0x04` (**MQ Stream / Job**): Phase 5 컨슈머 그룹(`PRODUCE` / `FETCH` / `ACK`) 확장 규격 예약

### Phase 2: 오프셋 기반 오프라인 동기화 및 유니버설 클립보드 & 분산 백플레인
* **원자적 오프셋 발급 및 PostgreSQL `COPY` 배치 영속화:**
  * 토픽/파티션별 마지막 `topic_offset`을 복구 및 증분 발급하고, `Channel<StreamEvent>` 큐와 PostgreSQL `COPY ... FROM STDIN (FORMAT BINARY)` 벌크 워커로 `stream_events` 테이블에 고성능 기록합니다.
* **오프라인 델타(Delta) 동기화 및 커서 복구:**
  * `SUBSCRIBE` 시 `lastSeenOffset` 또는 서버 커밋 오프셋(`consumer_offsets` / `IOffsetCommitStore`) 기준으로 `topic_offset > afterOffset` 누락 이벤트만 재전송하며, 클라이언트는 수신 후 `ACK_OFFSET`으로 커밋합니다.
* **유니버설 클립보드 동기화:** `0x01` 채널(`CLIPBOARD`)을 통해 텍스트·코드·스니펫을 연결된 모든 기기에 실시간 동기화합니다.
* **다중 노드 클러스터 백플레인(`IClusterBackplane`):** `LocalLoopback`(단일 노드), `Nats`(`urdep.cluster.>` 와일드카드 구독), `Redis` Pub/Sub 어댑터를 `appsettings.json` 또는 실행 인자로 교체할 수 있습니다.

### Phase 3: 하이브리드 파일 파이프라인 고도화 (청크 이어올리기, SHA-256 검증, 스토리지 추상화)
* **이원화 파일 전송 및 백프레셔 제어:**
  * 5MB 이하 파일은 `0x02` 바이너리 채널로 즉시 릴레이합니다.
  * `0x02` 채널로 5MB(`MaxFastBinaryRelayBytes`) 초과 패킷이 유입되면 메모리 적재 및 백플레인 전파를 즉시 차단하고, `0x01` 채널로 `BINARY_RELAY_REDIRECT`(`/api/files/resumable/init`) 제어 메시지를 반환합니다.
* **청크 단위 이어올리기(Resumable Upload) 및 Range 다운로드:**
  * `POST /api/files/resumable/init`: 업로드 세션(`UploadId`, 기본 `ChunkSize=4MB`, 선택적 `ExpectedFileSha256`) 생성 및 `IUploadSessionStore`(`InMemory` / `Postgres` `file_upload_sessions`) 저장
  * `GET /api/files/resumable/{uploadId}`: 중단된 업로드의 서버 누적 바이트(`UploadedBytes`) 조회
  * `PATCH /api/files/resumable/{uploadId}/chunk`: `Upload-Offset` 헤더 및 `X-Chunk-Sha256` 청크 해시 검증(불일치 시 롤백 및 HTTP `422`), 완료 시 전체 파일 SHA-256 검증 후 `FILE_LINK` 이벤트 저장 및 방 전체 브로드캐스트
  * `GET /api/files/download/{uploadId}`: `IFileStorageProvider` 기반 HTTP `Range` 이어받기 스트리밍 다운로드
* **플러그인 스토리지 어댑터(`Storage:Provider`):**
  * `Local` (`UnifiedPlatform.Storage.Local`): 로컬 디스크 및 공유 NAS(SMB/NFS)에 `FileStream.Seek` 및 `IncrementalHash` 기반으로 청크 병합·검증
  * `S3` (`UnifiedPlatform.Storage.S3`): 외부 리플렉션 SDK 없이 AWS SigV4 서명을 직접 구현한 경량 Multipart Upload 어댑터(AWS S3, MinIO, Garage 호환, NativeAOT 100% 호환)

### Phase 4: WebRTC 기반 화상채팅 및 원격 화면 공유
* **시그널링 상태 머신(`0x03` 채널 & `IWebRtcCallSessionStore`):**
  * `CALL_INVITE`(`Ringing`) → `CALL_ACCEPT` / `OFFER`(`Connected`) → `ANSWER` / `ICE_CANDIDATE` → `CALL_REJECT` / `CALL_HANGUP`(`Ended`) 상태 전이를 추적하며, 1:1 대상(`TargetUserId` / `TargetDeviceId`) 또는 방(`Room`) 단위로 시그널링을 라우팅합니다.
* **STUN/TURN 임시 자격 증명 발급 API:**
  * `HmacTurnCredentialProvider`가 Coturn 호환 HMAC-SHA1 단기 `username` / `password`를 생성하며, `GET /api/webrtc/ice-servers` 및 `GET /api/webrtc/calls/{roomId}` 엔드포인트를 제공합니다.
* **웹 클라이언트 WebRTC 미디어 & 화면 공유 UI (`wwwroot/index.html`):**
  * `getUserMedia`(카메라/마이크) 및 `getDisplayMedia`(화면/특정 창 공유) 스트림 획득, 통화 요청/수락/거절/종료 제어 및 로컬·원격 `<video>` P2P 스트림 렌더링을 지원합니다.

---

## 3. 인프라 Provider 구성 및 전체 조합 가이드

`UnifiedPlatform.Server.Host`는 **`Persistence`**, **`Backplane`**, **`Storage`** 세 가지 인프라 계층을 설정(`appsettings.json` 또는 CLI 인자)만으로 교체할 수 있습니다.  
각 `Provider` 키에는 연결 문자열 키 이름(`PostgresConnectionString` 등)이 아닌 **어댑터 식별자 이름**을 지정해야 합니다.

### 3.1 개별 Provider 허용 값 상세

#### 1) `Persistence:Provider` (이벤트 로그 · 오프셋 커밋 · 업로드 세션 영속화)
| Provider 값 | 구현 프로젝트 | 필수/연관 설정 키 | 설명 |
| :--- | :--- | :--- | :--- |
| `InMemory` *(기본값)* | `UnifiedPlatform.Persistence.InMemory` | 없음 | 프로세스 메모리 내 이벤트/오프셋/업로드 세션 관리. 재시작 시 데이터 초기화 |
| `Postgres` *(또는 `PostgreSql`)* | `UnifiedPlatform.Persistence.Postgres` | `Persistence:PostgresConnectionString` | PostgreSQL `COPY` 바이너리 배치 기록 + 영구 오프셋/세션 저장 (다중 노드 필수 권장) |

#### 2) `Backplane:Provider` (다중 노드 간 실시간 이벤트 브로드캐스트)
| Provider 값 | 구현 프로젝트 | 필수/연관 설정 키 | 설명 |
| :--- | :--- | :--- | :--- |
| `LocalLoopback` *(기본값)* | `UnifiedPlatform.Backplane.InMemory` | 없음 | 단일 노드 내부 루프백 전파. 다른 노드 인스턴스로는 이벤트가 전파되지 않음 |
| `Redis` | `UnifiedPlatform.Backplane.Redis` | `Backplane:RedisConnectionString` | Redis Pub/Sub 기반 다중 노드 클러스터 이벤트 전파 |
| `Nats` | `UnifiedPlatform.Backplane.Nats` | `Backplane:NatsUrl` | NATS(`urdep.cluster.>`) 기반 초저지연 다중 노드 클러스터 이벤트 전파 |

#### 3) `Storage:Provider` (5MB 초과 대용량 청크 파일 저장소)
| Provider 값 | 구현 프로젝트 | 필수/연관 설정 키 | 설명 |
| :--- | :--- | :--- | :--- |
| `Local` *(기본값)* | `UnifiedPlatform.Storage.Local` | `Storage:LocalRootPath` | 로컬 디스크 또는 공유 NAS(SMB/NFS) 경로에 청크 병합 저장 |
| `S3` | `UnifiedPlatform.Storage.S3` | `Storage:S3Endpoint`, `Storage:S3Bucket`, `Storage:S3Region`, `Storage:S3AccessKey`, `Storage:S3SecretKey` | AWS S3, MinIO, Garage 등 S3 호환 오브젝트 스토리지(Multipart Upload + SigV4) |

---

### 3.2 전체 Provider 조합 매트릭스 (총 12가지 조합: $2 \times 3 \times 2$)

| # | `Persistence:Provider` | `Backplane:Provider` | `Storage:Provider` | 권장 아키텍처 및 용도 | 다중 노드 지원 여부 |
| :-: | :--- | :--- | :--- | :--- | :--- |
| **1** | `InMemory` | `LocalLoopback` | `Local` | **로컬 개발 / 기능 검증 기본값** (외부 인프라 없이 즉시 실행) | 단일 노드 전용 |
| **2** | `InMemory` | `LocalLoopback` | `S3` | 단일 노드 개발 + S3/MinIO 오브젝트 스토리지 연동 검증 | 단일 노드 전용 |
| **3** | `InMemory` | `Redis` | `Local` | 휘발성 메시징 + Redis 다중 노드 전파 + 공유 NAS 파일 저장 | 다중 노드 *(오프셋 비영구)* |
| **4** | `InMemory` | `Redis` | `S3` | 휘발성 메시징 + Redis 다중 노드 전파 + S3 오브젝트 스토리지 | 다중 노드 *(오프셋 비영구)* |
| **5** | `InMemory` | `Nats` | `Local` | 휘발성 초저지연 메시징 + NATS 클러스터 + 공유 NAS 파일 저장 | 다중 노드 *(오프셋 비영구)* |
| **6** | `InMemory` | `Nats` | `S3` | 휘발성 초저지연 메시징 + NATS 클러스터 + S3 오브젝트 스토리지 | 다중 노드 *(오프셋 비영구)* |
| **7** | `Postgres` | `LocalLoopback` | `Local` | **단일 노드 운영형** (DB 영속화 및 재시작 후 오프셋 복구 보장) | 단일 노드 전용 |
| **8** | `Postgres` | `LocalLoopback` | `S3` | 단일 노드 운영형 + S3/MinIO 오브젝트 스토리지 영구 보관 | 단일 노드 전용 |
| **9** | `Postgres` | `Redis` | `Local` | **표준 온프레미스 다중 노드 운영** (PostgreSQL + Redis + 공유 NAS) | **완전 다중 노드 지원** *(NAS 공유 필수)* |
| **10** | `Postgres` | `Redis` | `S3` | **표준 클라우드/엔터프라이즈 다중 노드 운영** (PostgreSQL + Redis + S3/MinIO) | **완전 다중 노드 지원** |
| **11** | `Postgres` | `Nats` | `Local` | **고성능 온프레미스 다중 노드 운영** (PostgreSQL + NATS + 공유 NAS) | **완전 다중 노드 지원** *(NAS 공유 필수)* |
| **12** | `Postgres` | `Nats` | `S3` | **최고 사양 분산 클러스터 운영** (PostgreSQL + NATS + S3/MinIO) | **완전 다중 노드 지원** |

> **다중 노드(`Node-1`, `Node-2`, ...) 운영 시 주의사항:**
> * 여러 노드가 동일한 오프셋과 업로드 세션을 공유하려면 `Persistence:Provider`는 반드시 **`Postgres`**를 사용해야 합니다.
> * `Storage:Provider`를 `Local`로 두고 다중 노드를 구성할 때는 모든 노드가 동일한 공유 NAS(SMB/NFS) 경로를 바라보도록 `Storage:LocalRootPath`를 설정해야 어느 노드로 이어올리기/다운로드 요청이 라우팅되어도 파일을 찾을 수 있습니다.

---

### 3.3 `appsettings.json` 전체 설정 예시 (PostgreSQL + Redis + S3 기준)

```json
{
  "NodeId": "node-1",
  "Port": 80,
  "Persistence": {
    "Provider": "Postgres",
    "PostgresConnectionString": "Host=10.1.86.89;Port=5432;Database=unified_platform;Username=postgres;Password=your_password"
  },
  "Backplane": {
    "Provider": "Redis",
    "RedisConnectionString": "10.1.86.89:6379",
    "NatsUrl": "nats://10.1.86.89:4222"
  },
  "Storage": {
    "Provider": "S3",
    "LocalRootPath": "./data/uploads",
    "S3Endpoint": "http://10.1.86.89:9000",
    "S3Bucket": "unified-files",
    "S3Region": "us-east-1",
    "S3AccessKey": "minioadmin",
    "S3SecretKey": "minioadmin"
  }
}
```

---

## 4. 앞으로 구현할 항목 (Phase 5 ~ Phase 6 및 선택적 확장)

### Phase 5: Kafka급 분산 메시지 큐(MQ) 및 컨슈머 그룹 엔진
* **파티션 라우팅 및 컨슈머 그룹 코디네이터(`IConsumerGroupCoordinator`):**
  * 메시지 키(`PartitionKey`) 해싱(`XxHash64`)을 통한 동일 키 파티션 순서 보장
  * 동일 컨슈머 그룹 내 워커 노드의 접속/종료/하트비트 변화에 따른 파티션 소유권 자동 리밸런싱
* **At-Least-Once 전달 보장 및 DLQ(`0x04` 채널):**
  * `0x04` 바이너리 채널의 `PRODUCE` / `FETCH` / `ACK` 프로토콜 핸들러 구현
  * Visibility Timeout 내 미커밋(`ACK` 누락) 메시지의 타 워커 재할당 및 최대 재시도 횟수 초과 시 `{topic}.dlq` 격리
* **C# .NET 10 공용 클라이언트 SDK (`04.Clients/`):**
  * `UnifiedPlatform.Client.Sdk`(`IAsyncEnumerable<StreamEvent>` 구독 및 `AckAsync()` 지원) 및 컨슈머 그룹 워커 샘플(`UnifiedPlatform.Worker.Sample`) 추가

### Phase 6: 다중 노드 클러스터 검증, 관제 대시보드 및 운영 최적화
* **자동화 테스트 프로젝트 (`tests/`):**
  * `UnifiedPlatform.Domain.Tests`, `UnifiedPlatform.Application.Tests`, 및 `Node-1 ~ Node-3` 장애 복구(Failover), 오프셋 복구, 컨슈머 리밸런싱 통합 테스트(`UnifiedPlatform.Integration.Tests`) 구축
* **실시간 시스템 관제 대시보드:**
  * 노드별 동시 접속자 수, 초당 메시지 처리량(TPS), 컨슈머 그룹별 Lag(미처리 오프셋 지연량), DLQ 적재 현황 시각화 UI/API 제공

### 선택적 인프라 및 전송 확장 항목
* **QUIC / WebTransport 전송 어댑터 (`UnifiedPlatform.Transport.Quic`):** Kestrel QUIC / WebTransport 플러그인 어댑터 추가 및 WebSocket과 병행/교체 부팅 구성
* **PostgreSQL `LISTEN/NOTIFY` 백플레인 8KB 우회 폴백:** NATS/Redis 외에 PostgreSQL 단독 알림 백플레인 구성 시 8KB 페이로드 제한을 우회하기 위한 임시 BLOB 참조 ID 전달 폴백 구현

---

## 5. 실행 및 다중 노드 클러스터 테스트 방법 (.NET 10 SDK)

### 단일 노드 기본 실행 (조합 #1: `InMemory` + `LocalLoopback` + `Local`)
```bash
dotnet run --project src/03.Presentation/UnifiedPlatform.Server.Host
```

### 다중 노드 + PostgreSQL + Redis + Local/NAS 실행 예시 (조합 #9)
```bash
# 터미널 1: Node-1 (포트 5001)
dotnet run --project src/03.Presentation/UnifiedPlatform.Server.Host \
  --NodeId=node-1 --Port=5001 \
  --Persistence:Provider=Postgres \
  --Backplane:Provider=Redis \
  --Storage:Provider=Local

# 터미널 2: Node-2 (포트 5002)
dotnet run --project src/03.Presentation/UnifiedPlatform.Server.Host \
  --NodeId=node-2 --Port=5002 \
  --Persistence:Provider=Postgres \
  --Backplane:Provider=Redis \
  --Storage:Provider=Local
```

### 다중 노드 + PostgreSQL + NATS + S3(MinIO) 실행 예시 (조합 #12)
```bash
# 터미널 1: Node-1 (포트 5001)
dotnet run --project src/03.Presentation/UnifiedPlatform.Server.Host \
  --NodeId=node-1 --Port=5001 \
  --Persistence:Provider=Postgres \
  --Backplane:Provider=Nats \
  --Storage:Provider=S3

# 터미널 2: Node-2 (포트 5002)
dotnet run --project src/03.Presentation/UnifiedPlatform.Server.Host \
  --NodeId=node-2 --Port=5002 \
  --Persistence:Provider=Postgres \
  --Backplane:Provider=Nats \
  --Storage:Provider=S3
```
브라우저에서 `http://localhost:5001` 및 `http://localhost:5002`로 접속하여 다중 디바이스 동기화, 오프셋 복구, 5MB 초과 청크 이어올리기(SHA-256 검증), WebRTC 통화 및 화면 공유를 테스트할 수 있습니다.