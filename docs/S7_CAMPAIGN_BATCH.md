# S7: Spring Batch checkpoint와 Outbox 인계

2026-10-20. 특정 START_REQUESTED 캠페인 한 개를 명시적으로 실행해 가상 대상별 알림·발송 작업·Outbox를 만든다.
Spring Batch COMPLETED는 **모든 대상을 DB Outbox에 인계했다는 뜻**이다. Kafka 발행 완료, 공급자 수락,
단말 도착을 뜻하지 않는다. 기존 캠페인 상태는 시작 의도인 START_REQUESTED를 유지한다.

## 문제와 선택

대상 7명을 chunk 3개씩 처리한다고 가정한다. 1~3번 저장 후 4~6번 처리 중 실패하면,
재시작은 4번부터 시작해야 한다. checkpoint만 먼저 저장하면 작업을 잃고, 작업 저장과 checkpoint가
각각 커밋되면 같은 범위를 중복 저장할 수 있다.

| 대안 | 이점 | 실패 경계와 비용 |
| --- | --- | --- |
| Kafka 직접 발행 후 checkpoint | DB Outbox 적재가 필요 없음 | ACK 후 DB checkpoint 전 실패하면 재발행. 실패한 publish의 수락 여부도 불확실 |
| 대상마다 별도 트랜잭션 접수 API 호출 | 기존 단건 API 재사용 가능 | chunk와 별도 커밋되어 일부만 저장됨. 보상/중복 처리와 추적 필요 |
| chunk 내 알림·작업·Outbox·checkpoint 동시 저장 | MySQL 한 트랜잭션으로 인계와 재개 위치를 확정 | Outbox 저장량과 Relay 지연이 생김. Kafka 전송 자체는 별도 경계 |

세 번째 방식을 선택했다. 기존 IdempotentSubmissionService는 caller 트랜잭션을 중단하므로
Batch Writer에서 호출하지 않는다. Writer의 모든 DB 쓰기와 JobRepository는 같은 DataSource와
PlatformTransactionManager를 사용한다. 실제 checkpoint 저장 실패를 주입해 함께 롤백되는지 검증했다.

Spring Batch 5.2의 [chunk 설정](https://docs.spring.io/spring-batch/reference/5.2/step/chunk-oriented-processing/configuring.html)과
[ItemStream 계약](https://docs.spring.io/spring-batch/reference/5.2/readers-and-writers/item-stream.html)에 따라
Reader의 update에서 마지막 순번을 ExecutionContext에 넣으며, 커밋 전 저장한다.
[JobRepository](https://docs.spring.io/spring-batch/reference/5.2/job/configuring-repository.html)는 실행 이력과 재시작 상태를 영속화한다.

## 처리 흐름

1. 생성/시작 API로 정의와 시작 의도를 저장한다. 이 단계만으로 Batch를 실행하지 않는다.
2. 명령으로 캠페인 UUID 하나를 지정한다. DRAFT/없는 캠페인은 거절한다.
3. Reader가 마지막 커밋 순번 다음부터 가상 대상을 읽는다. 기본 chunk는 100, 허용 범위 1~1,000이다.
4. Writer가 notification, delivery_task, outbox_event, campaign_target을 저장한다.
5. 같은 트랜잭션에 `campaign.lastOrdinal` checkpoint를 저장하고 커밋한다. skip/자동 retry는 사용하지 않는다.
6. 별도 CAMPAIGN Relay가 Outbox를 읽어 Kafka에 전송한다. publish future 성공 뒤에만 PUBLISHED를 기록한다.
7. 기존 CAMPAIGN Worker가 발송 예산·회로·시도 제한·DB 완료/offset 정책으로 처리한다.

Batch 명령 자체는 Relay/Worker를 끈다. 명령 종료 시 그 프로세스의 미전송 메모리 작업에 의존하지 않는다.
예약 시각을 생략한 캠페인에서 Relay/Worker 앱을 따로 켜 두면 커밋된 앞 chunk부터 처리될 수 있으므로, **나중 chunk 실패가 이미 인계된 발송을 취소하지 않는다.**

### 캠페인 Outbox 100명 묶음

기본값은 대상당 Outbox 한 건이다. 새 캠페인의 Batch 명령에 `APP_CAMPAIGN_BATCH_GROUPED_OUTBOX=true`를 지정하면 최대 100명의 초기
발송을 Outbox 한 행에 담는다. 마지막 묶음은 남은 대상 수만 담는다. 묶음 모드는 저장과 체크포인트도
100명 단위로 커밋한다. 같은 캠페인을 재개할 때는 처음 실행에 기록한 발행 형식을 사용한다.
사용 전에 Flyway V10을 적용하고 Relay와 Worker를 묶음 이벤트를 읽을 수 있는 버전으로 실행한다.

마감 전에 대상 확장과 발송을 끝낼 여유가 있는 새 대형 캠페인은 [워커 2개 실행 절차](#마감에-여유-있는-대형-캠페인)로 시작한다. 캠페인 완료 시간과 발송 중 실시간 API 접수 p95가 각각 서비스 목표를 충족할 때 적용 범위를 넓힌다.

묶음은 캠페인 ID와 첫 대상 순번으로 식별하고, 대상별 알림·발송 작업은 같은 DB 트랜잭션에 저장한다.
Relay는 묶음 이벤트 ID를 Kafka 키로 쓴다. 워커는 묶음의 대상 매핑을 읽고 각 대상의 발송 예산,
시도 이력, 결과와 재시도를 개별 처리한다. 묶음 레코드의 오프셋은 모든 대상의 결과 또는
재시도 인계가 커밋된 뒤 반영된다. 다시 소비하면 완료되거나 재시도로 인계된 대상을 건너뛴다.
처리가 길어지면 대상 사이에서 같은 레코드를 보유한 채 잠시 소비를 미룬다.

1만 건 비교 조건과 발송 결과는 [HTTP 발송 사전 실험](S7_DELIVERY_PILOT.md)을 참고한다.
수신자 묶음을 Kafka 메시지로 만드는 사례는 [Grab 기술 블로그](https://engineering.grab.com/supporting-large-campaigns-at-scale)에 설명돼 있다.

### 마감에 여유 있는 대형 캠페인

하루 동안 유효한 일반 캠페인의 로컬 실험 목표는 다음과 같다.

- 대상 100만 명을 예약 전에 저장한다. 캠페인 워커 시작부터 마지막 대상의 HTTP Mock 수락을 DB에서 확인할 때까지 3시간 이내를 목표로 한다. 대상 준비 시간은 따로 기록한다.
- 같은 발송 구간에 시작하고 응답까지 끝난 실시간 접수 요청의 p95는 실험 기준 50ms 이하로 잡는다. DB 커밋 p95는 같은 요청에서 계산해 지연 원인을 살피는 데 쓴다.
- 발송 시간과 별도로 캠페인 고유 수락 및 DB 완료 각 100만 건, 중복 수락과 대상 매핑 오류 0건, 최종 Kafka 오프셋 일치를 확인한다. 이 실험은 직전 실시간 응답 후 200ms를 쉬는 로컬 혼합 부하에서 측정한다.

로컬 100만 건에서 캠페인 워커를 3개에서 2개로 조정하자 발송 시간은 2시간 15분에서 2시간 44분으로 늘었다. 같은 시간 구간의 실시간 접수 p95는 228.3ms에서 21.7ms로, JDBC 커밋 p95는 33.5ms에서 7.9ms로 낮아졌다. 마감 여유를 판단할 때는 사전 대상 확장 시간과 발송 시간, 재시도 여유를 합산한다. [적용 근거와 검증](PROGRESS.md#2026-11-23-마감-여유가-있는-캠페인의-선택-실행)

`campaign-flexible`은 캠페인 JVM의 Kafka 소비자 수와 동시 발송 상한을 각각 2로 설정한다. 같은 캠페인 토픽과 consumer group을 쓰므로 이미 큐에 들어간 작업도 그 기간에는 같은 상한을 공유한다. 이전 캠페인의 미발행 Outbox와 Kafka 요청·재시도를 소진한 뒤 선택한 캠페인 하나를 시작한다. 발송이 끝날 때까지 마감이 촉박한 캠페인의 실행을 겹치지 않는다.

1. [S6 역할 실행](S6_TRAFFIC_ISOLATION.md#실행과-전환)의 공용 DB·Kafka·Redis 설정을 사용한다. 캠페인 Relay와 Worker를 Flyway V10 및 묶음 이벤트를 지원하는 버전으로 올린다. 실시간 JVM은 소비자와 동시 발송 상한을 각각 3으로 유지한다.
2. 기존 캠페인 JVM을 정상 종료하고 `--spring.profiles.active=campaign-flexible`을 붙여 캠페인 JVM 한 대를 실행한다. `app.worker.consumers`와 `app.worker.max-active`를 덮어쓰는 실행 인자나 환경 설정이 있다면 그 JVM에서 빼서 프로필의 2가 적용되게 한다. 사용하던 연결, quota, 공급자 설정을 이어서 사용한다.
3. 대상 캠페인에 `/campaigns/{id}/start`를 호출한 뒤 해당 UUID를 지정해 Batch를 실행한다. 프로필은 캠페인 JVM과 아래 명령에만 지정한다.

```bash
SPRING_PROFILES_ACTIVE=campaign-flexible ./gradlew campaignBatch --args='선택한_캠페인_UUID'
```

MySQL의 내구성 설정은 기존 값을 사용한다. 실험에서 확인한 값은 `log_bin=1`, `sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`이었다. 캠페인의 대상별 완료, 미발행 Outbox, Kafka lag와 발송 중 실시간 접수 p95를 함께 확인한다. 이후 캠페인 JVM을 기존 워커 3개 인자로 재시작하면 같은 consumer group에서 이어받으며, 이미 저장된 발행 형식과 재개 위치는 유지된다.

#### 예약 전에 대상을 준비하고 예약 시각에 발송하기

1. CAMPAIGN API와 Batch 명령을 Flyway V11 및 예약 기능을 포함한 버전으로 맞춘다. 예약 캠페인의 생성 요청에 미래 시각을 넣는다. 아래 예시는 한국 시간 12월 1일 오전 9시다. 실제 실행 시 원하는 미래 날짜로 바꾼다.

   ```bash
   curl -i http://127.0.0.1:8082/campaigns \
     -H 'Content-Type: application/json' -H 'Idempotency-Key: winter-coupon-001' \
     -d '{"name":"겨울 쿠폰","title":"쿠폰 안내","body":"합성 대상용 안내","targetCount":1000000,"scheduledAt":"2026-12-01T09:00:00+09:00"}'
   ```

2. 예약 전에 생성 응답의 UUID로 `POST /campaigns/{id}/start`를 한 번 호출하고 위의 `campaignBatch` 명령을 실행한다. `GET /campaigns/{id}`의 `preparedAt`에 시각이 있으면 전체 대상 준비가 끝났다. 지난 100만 건 실험의 대상 준비에는 약 24~26분이 걸렸다. 예약 시각을 정할 때 실행 환경의 여유 시간을 포함한다.
3. 캠페인 Relay와 Worker를 켜 둔다. 준비한 100명 묶음의 이벤트는 MySQL 예약 시각에 도달한 뒤 Relay의 다음 조회부터 자동 발행된다. 예약 시각에 별도의 시작 요청이나 Batch 실행은 필요 없다. Relay가 내려가 있었다면 재가동 뒤 처리한다.
4. 준비 도중 일부만 저장되면 이벤트는 `HELD`로 남는다. 실패한 Batch는 같은 UUID로 재실행한다. 마지막 대상과 체크포인트를 커밋하는 트랜잭션이 해당 캠페인의 묶음을 `PENDING`으로 전환하고 `preparedAt`을 저장한다. 이미 예약 시각이 지났다면 그 커밋 직후부터 처리한다.

#### 캠페인 요청 묶음을 Kafka 파티션에 균등 배정하기

캠페인 Relay 프로세스에 `--app.async.relay.campaign-chunk-round-robin=true`를 지정한다. 기본값은 `false`이며 Kafka의 키 해시를 사용한다. 옵션을 켜면 `CAMPAIGN_CHUNK_REQUESTED`의 저장된 첫 대상 순번에서 0부터 시작하는 묶음 번호를 구해 현재 요청 토픽의 파티션 수로 나눈다. 4파티션에서 묶음 0~4는 각각 파티션 0·1·2·3·0에 배정된다. 마지막에 100명보다 작은 묶음이 생길 수 있어 대상 수 차이는 최대 한 묶음이다.

기존 묶음의 첫 대상 순번을 사용하므로 예약 준비 중에 이미 저장된 묶음도 처리할 수 있다. Kafka 키, 이벤트 ID, 재발행 시 원본 메시지는 그대로 사용한다. 개별 알림 요청·개별 재시도·DLQ는 키 해시 배정 경로를 사용한다. 같은 캠페인 토픽을 발행하는 Relay에는 같은 옵션을 적용하고, 파티션 수나 옵션을 바꾸려면 대기 중인 묶음을 먼저 처리한다. 고정된 설정에서 같은 묶음이 다시 선점되면 같은 파티션으로 배정된다.

캠페인 요청 토픽 4파티션에서 동시에 4개를 처리하려면 토픽의 파티션을 미리 구성한 뒤 캠페인 JVM에 `--app.worker.consumers=4 --app.worker.max-active=4`를 지정한다. 기본 토픽 생성은 3파티션이다. 실제 처리 병렬도는 Kafka consumer group에서 각 워커에 배정된 요청 파티션으로 확인한다.

#### HTTP Mock 수락 결과를 최대 5건씩 커밋하기

`campaign-flexible` 캠페인 워커가 `app.provider.mode=HTTP`로 프로젝트의 로컬 HTTP Mock을 사용할 때 적용한다. 하나의 Kafka 묶음에는 최대 100명이 들어간다. 수신자마다 한 번의 HTTP 요청을 보내고, 같은 레코드에서 성공한 결과를 한 MySQL 트랜잭션에 최대 5건씩 저장한다. 비교할 때는 `--app.worker.campaign-completion-batch-size=10`으로 설정할 수 있다. 지원 범위는 2~10건이다. 설정한 크기에 도달하거나 첫 성공 후 100ms 타이머가 실행되면 저장을 시작한다. 레코드 처리가 끝나거나 중간에 양보할 때도 남은 성공 결과를 저장한다. 실시간 알림, 단건 캠페인 이벤트, 실패와 개별 재시도, FCM은 각각 한 건씩 저장한다.

각 수신자의 선점 토큰을 확인한 뒤 알림 상태·공급자 수락 ID·시도 이력을 함께 갱신한다. 한 건이라도 토큰이 맞지 않거나 SQL 갱신이 실패하면 그 트랜잭션의 앞선 갱신도 롤백한다. 워커는 레코드 안의 결과 또는 재시도 인계가 모두 커밋된 뒤 Kafka 오프셋을 진행한다. DB 커밋 전에 워커가 종료되면 Mock이 먼저 수락한 대상도 다시 호출될 수 있다. 워커는 같은 알림 UUID로 재호출하며, Mock은 저장해 둔 최초 수락 ID를 돌려준다. 이 복구가 가능하도록 Mock 재시작 시에도 같은 수락 기록 파일(`mock.http.idempotency-file`)을 사용한다.

결과 커밋 횟수는 캠페인 워커의 `notification.worker.campaign.completion.commits`에서 `size=1`부터 설정한 최대 크기까지 확인한다. 커밋 단위만 단건으로 되돌리려면 같은 프로필의 **캠페인 워커**를 `--app.worker.campaign-completion-batch-enabled=false`로 정상 재시작한다. 해당 워커는 기존 Kafka 위치에서 100명 묶음을 이어받아 각 성공을 한 건씩 커밋한다. [1천 건 비교와 장애 복구 결과](PROGRESS.md#2026-11-26-마감-여유가-있는-캠페인의-http-mock-성공-결과-묶음-커밋)

## 실행과 조회

기존 [S6 역할 실행](S6_TRAFFIC_ISOLATION.md)과 [캠페인 API](S7_CAMPAIGN_API.md)를 따른다.
MySQL/Kafka 연결 환경을 설정하고, 생성 후 `/campaigns/{id}/start`를 호출한다.
로컬 .env의 DB 비밀번호는 기존과 같이 현재 셸의 환경변수로 로딩한다.

```bash
# 시작 요청을 저장한 캠페인 한 개만 실행
./gradlew campaignBatch --args='생성한_UUID'

# 새 캠페인 한 개의 첫 실행에만 묶음 옵션 지정
APP_CAMPAIGN_BATCH_GROUPED_OUTBOX=true ./gradlew campaignBatch --args='선택한_캠페인_UUID'

# 동일 명령: FAILED/STOPPED는 마지막 커밋에서 재시작, COMPLETED는 기존 결과 반환
./gradlew campaignBatch --args='같은_UUID'
```

성공 시 `CAMPAIGN_BATCH executionId=... status=COMPLETED`와 종료 코드 0을 반환한다.
실패/진행 중 충돌/잘못된 ID는 종료 코드 1이다. 명령의 최종 실패 요약은 예외 타입만 출력한다.
Spring Batch는 처리 실패를 로그/메타데이터에 남긴다. Writer의 SQL 예외는 본문 노출을 막도록 안전한 타입 메시지로 바꾼다.

`bootRun`/일반 실행 JAR는 여전히 HTTP 앱을 실행한다. `app.campaign.batch.enabled` 기본 false이며
설정만 켜도 예약 실행이나 전체 캠페인 순회는 발생하지 않는다. 명령이 CAMPAIGN/split/Batch를 명시적으로 켠다.
명령은 메타데이터의 LocalDateTime이 UTC로 저장되도록 전용 JVM 시간대를 UTC로 설정한다.
직접 Batch 인프라를 켜는 앱도 CAMPAIGN 역할과 UTC JVM이어야 한다. 일반 앱의 시간대는 변경하지 않는다.

Spring Batch 버전은 새 버전을 임의 고정하지 않고 기존 Boot 3.5.16 BOM의 **5.2.6**을 사용한다.
Flyway V9는 framework 메타데이터 테이블과 campaign_target만 추가한다. 기존 행과 V1~V8은 변경하지 않는다.
BATCH_* 테이블/컬럼 이름은 프레임워크가 요구하는 공식 MySQL 스키마를 유지한다.
업무 테이블 campaign_target은 기존 snake_case 규칙과 PK/unique/FK를 따른다.

실행 결과를 DB에서도 확인할 수 있다. 같은 JobInstance에 실행 이력이 누적되며 매번 새 인스턴스를 만들지 않는다.

```sql
SELECT i.JOB_INSTANCE_ID, e.JOB_EXECUTION_ID, e.STATUS, e.EXIT_CODE
FROM BATCH_JOB_INSTANCE i JOIN BATCH_JOB_EXECUTION e USING (JOB_INSTANCE_ID)
WHERE i.JOB_NAME = 'campaign-expand-v1'
ORDER BY e.JOB_EXECUTION_ID;

SELECT STEP_EXECUTION_ID, JOB_EXECUTION_ID, STATUS, READ_COUNT, WRITE_COUNT, COMMIT_COUNT, ROLLBACK_COUNT
FROM BATCH_STEP_EXECUTION ORDER BY STEP_EXECUTION_ID;

SELECT campaign_id, COUNT(*) AS durable_targets, MAX(target_ordinal) AS highest_target
FROM campaign_target GROUP BY campaign_id;
```

이 SQL의 대상 행 집계는 발송 완료 수가 아니다. 실제 결과는 연결된 notification/delivery_attempt과
Outbox 상태, Kafka lag를 구분해 조회한다. ExecutionContext는 Spring Batch가 직렬화하므로 수동 편집하지 않는다.

## 동일 캠페인과 대상의 식별

Job 이름은 `campaign-expand-v1`, 식별 JobParameter는 campaignId 하나다. 시간/run.id를 붙여 새 인스턴스로 우회하지 않는다.
재시작 때 대상 정의/ID 규칙과 발송 정책 설정을 유지한다. 직접 DB 정의 수정이나 실행 중 코드 교체는 지원 범위가 아니다.
프로세스당 실행 슬롯은 1개이며 추가 호출을 메모리 대기열에 쌓지 않는다. 서로 다른 프로세스의 같은 캠페인은
MySQL 세션 소유권과 JobRepository의 실행 상태/트랜잭션/유니크 제약으로 조율한다. 살아 있는 소유자가 있으면 거절한다.

대상별 고정 ID의 입력은 UTF-8 `notification-lab:campaign:v1:<campaignId>:<ordinal>:<kind>`이며,
Java UUID.nameUUIDFromBytes를 사용한다. kind는 notification/task/event로 나눠 이름 공간을 분리한다.
이는 보안 토큰이나 외부 공급자 멱등 키가 아니다. 기존 캠페인의 매핑 규칙을 바꾸지 않는다.

campaign_target의 `(campaign_id, target_ordinal)` PK와 notification/task/event unique/FK가 중복을 제한한다.
기존 매핑을 읽는 것은 재생 최적화이며 최종 경쟁은 DB 제약이 결정한다. 경쟁 INSERT는 조용히 무시하지 않고
chunk를 실패/롤백시킨다. 기존 매핑·정의가 맞으면 그대로 재생하고 발송 완료·시도 횟수·PUBLISHED를 초기화하지 않는다.

## 실패와 재시작의 의미

| 상황 | 결과/대응 |
| --- | --- |
| chunk Writer 실패 | 해당 chunk 전부 롤백, 이전 커밋 유지. 원인 제거 후 동일 UUID로 명시적 재시작 |
| checkpoint 저장 실패 | 업무 행과 checkpoint 함께 롤백. 실제 DB 트리거로 검증 |
| 완료 후 동일 명령 | 기존 COMPLETED 실행 반환. 대상/작업/Outbox 추가 없음 |
| Kafka ACK 확인 전 | Outbox는 PUBLISHED가 아님. Batch checkpoint는 DB 인계 기준이라 이미 앞설 수 있음 |
| Kafka 수락 후 ACK 결과 유실 | Relay가 재발행할 수 있음. 같은 알림/작업 ID를 유지해 Worker의 기존 중복 처리 적용 |
| JVM 강제 종료/DB 결과 불확실성 | 이 버전의 실행은 세션 소유권을 얻은 뒤 STARTED/UNKNOWN을 정리하고 같은 인스턴스에서 재개 |

FAILED/STOPPED는 기존 checkpoint에서 재시작한다. 강제 종료된 실행은
[세션 소유권·이전 쓰기 차단·복구 절차](S7_CAMPAIGN_RECOVERY.md)에 따라 같은 명령으로 복구한다.
구버전이 남긴 STARTED/UNKNOWN은 소유권을 증명할 수 없어 거절한다. 실행 상태를 임의 수정하지 않는다.

## 검증 범위

실제 MySQL 8.4.8/Kafka 4.0.2/Redis 7.4.11에서 다음을 확인한다.

- 대상 7명/chunk 3: 두 번째 chunk의 5번 저장 실패 후 3건/checkpoint 3만 남고, 새 앱에서 4건을 읽어 총 7건으로 완료.
- checkpoint 테이블 갱신 실패에서도 앞 chunk 3건만 보존.
- 두 앱이 같은 캠페인을 실행하면 진행 중 두 번째 실행 거절.
- 2개 대상의 Kafka 수락 뒤 ACK 불확실성을 주입하면 레코드는 3개가 되지만 PUBLISHED/공급자 시도는 각각 2건.
  완료된 대상 Writer 재생 후에도 작업/이력/Outbox 상태를 유지.
- 별도 JVM에서 명령 실행/완료 재요청 및 DRAFT 거절. 일반 앱은 자동 실행하지 않음.
- 고정 ID 기준값, 저장 checkpoint와 미커밋 읽기의 구분, 잘못된 checkpoint, 트랜잭션 없는 Writer 거절.

```bash
./gradlew --no-daemon --console=plain test --tests '*CampaignBatchTest' --tests '*CampaignCheckpointTest'
./gradlew --no-daemon --console=plain build
```

실제 통과 수와 명령 결과는 [PROGRESS](PROGRESS.md)에 기록한다. 전체 대상의 영속 인계 정합성을 검증한 작은 실험이며,
10만/100만 건 DB·발송 부하, 외부 FCM/APNs, 전역 처리량/정확히 한 번 단말 도착을 입증하지 않는다.
