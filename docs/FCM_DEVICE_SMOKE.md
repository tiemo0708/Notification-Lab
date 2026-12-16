# Android 기기 한 대의 FCM 수신 시험

시험 앱 한 인스턴스에 합성 메시지 한 건을 보내고 발송에 사용한 `smokeId`와 Android 앱이 수신한 값을 대조한다. Firebase 콘솔 방식은 앱 콜백을, Worker 방식은 API 접수부터 Kafka·FCM을 거친 앱 콜백까지 확인한다. OS 알림 배너 표시는 별도 검증 범위다. [FCM 메시지 전송](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages/send) · [Android 수신 처리](https://firebase.google.com/docs/cloud-messaging/android/receive-messages)

## 시험 환경 연결

1. 전용 Firebase 프로젝트를 Spark 요금제에 준비한다. Firebase 콘솔의 Android 앱 등록에 패키지 `dev.jinhyeon.notificationlab.fcmsmoke`를 입력한다. 다운로드한 `google-services.json`은 `tools/fcm-smoke/android/`에 둔다. 등록 토큰과 ADC 자격 증명은 작업 환경에 로컬 파일로 둔다. [Android 앱 등록](https://firebase.google.com/docs/android/setup) · [Firebase 요금제](https://firebase.google.com/docs/projects/billing/firebase-pricing-plans)
2. Google Play가 설치된 Android 8 이상 테스트 기기나 Google APIs 시스템 이미지의 에뮬레이터 한 대를 선택한다. 아래 `FCM_ANDROID_SERIAL`은 `adb devices`에서 선택한 기기의 값이다. [FCM과 Google Play 환경](https://firebase.google.com/docs/cloud-messaging/android/get-started)
3. HTTP v1 발송 도구를 사용할 경우 전용 프로젝트에서 FCM API를 사용하고, `cloudmessaging.messages.create` 권한이 있는 로컬 Google Application Default Credentials를 준비한다. 기존 서비스 계정을 사용할 때는 프로젝트의 IAM 설정과 실제 대상 프로젝트를 확인한다. [FCM HTTP v1 인증](https://firebase.google.com/docs/cloud-messaging/send/v1-api) · [FCM IAM 권한](https://docs.cloud.google.com/iam/docs/roles-permissions/firebasecloudmessaging)

```sh
./gradlew --no-daemon --console=plain -p tools/fcm-smoke/android :assembleDebug
adb -s "$FCM_ANDROID_SERIAL" install -r tools/fcm-smoke/android/build/outputs/apk/debug/notification-lab-fcm-smoke-debug.apk
adb -s "$FCM_ANDROID_SERIAL" shell am start -n dev.jinhyeon.notificationlab.fcmsmoke/.MainActivity
```

앱에 `기기 등록 완료`가 표시되면 등록 토큰을 앱의 비공개 파일에서 로컬 실험 디렉터리로 옮긴다. 발송기는 이 파일 경로를 읽는다.

```sh
umask 077
mkdir -p build/fcm-smoke-private build/reports/fcm-smoke
adb -s "$FCM_ANDROID_SERIAL" exec-out run-as dev.jinhyeon.notificationlab.fcmsmoke \
  cat files/fcm-token > build/fcm-smoke-private/device-token
python3 -m venv build/fcm-smoke-private/venv
build/fcm-smoke-private/venv/bin/python -m pip install -r tools/fcm-smoke/requirements.txt
```

## Firebase 콘솔에서 에뮬레이터 한 대로 보내기

1. Android 앱을 화면에 보이는 상태로 유지하고 `기기 등록 완료`를 확인한다. Firebase의 `Messaging`에서 알림을 작성하고 제목에 `Notification Lab FCM <smokeId>`를 입력한다. `smokeId`는 이번 시험에 사용할 새 UUID다.
2. `테스트 메시지 전송`을 열고 이 앱 인스턴스가 받은 등록 토큰 한 개를 선택한다. `캠페인 테스트`를 한 번 실행한다. 클릭 시각과 제목의 UUID를 실험 기록에 남긴다. [Firebase 콘솔 테스트 메시지](https://firebase.google.com/docs/cloud-messaging/android/get-started)
3. 에뮬레이터 앱의 `수신 ID`와 수신 횟수를 대조한다. 앱은 `smokeId` 데이터 필드가 없는 콘솔 알림에서 정해진 제목 형식의 UUID를 읽는다. 수신 기록에는 원문 대신 UUID, 시각, 횟수, ID 출처를 저장한다.

2026-11-19 서울 시간 11:56:31에 콘솔에서 전용 에뮬레이터 한 대에 발송을 한 번 요청했다. 앱은 11:56:33에 제목의 `4df21f11-d3f2-40fc-9c5f-0fe300f91ff3`을 1회 수신했다. 앱 저장 기록과 화면에서 같은 ID와 횟수를 확인했다.

## Notification-Lab Worker에서 FCM HTTP v1로 보내기

루프백에 바인딩한 비동기 앱과 실험 전용 MySQL·Kafka를 사용한다. 아래 `FCM_DEVICE_TOKEN_FILE`은 등록 토큰 하나를 담은 비공개 파일, `FCM_ACCESS_TOKEN_FILE`은 `firebase.messaging` 범위의 짧은 수명 토큰을 담은 비공개 파일이다. `FCM_SEND_MARKER`에는 부모 디렉터리가 있고 파일 자체는 아직 존재하지 않는 경로를 사용한다. Worker는 FCM 호출 전에 마커를 원자적으로 만들고, 결과가 불명확해도 그대로 둔다. 같은 마커 경로를 사용한 재실행에서도 두 번째 POST를 막는다. [FCM 접근 범위와 전송 요청](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages/send)

```sh
./gradlew --no-daemon --console=plain bootJar
java -jar build/libs/notification-lab-0.3.0-SNAPSHOT.jar \
  --server.address=127.0.0.1 --app.provider.mode=FCM --app.delivery.max-attempts=1 \
  --app.provider.fcm.project-id="$FCM_PROJECT_ID" \
  --app.provider.fcm.device-token-file="$FCM_DEVICE_TOKEN_FILE" \
  --app.provider.fcm.access-token-file="$FCM_ACCESS_TOKEN_FILE" \
  --app.provider.fcm.send-marker="$FCM_SEND_MARKER" \
  --logging.level.org.apache.hc.client5.http.headers=OFF \
  --logging.level.org.apache.hc.client5.http.wire=OFF
```

1. 등록이 끝난 전용 에뮬레이터의 시험 앱을 열어 둔다. 필요하면 발송 없는 `validate_only` 요청으로 권한과 기기 등록을 먼저 확인한다.
2. `POST /notifications`에 `recipientId`가 `fcm-smoke-emulator`인 합성 알림 한 건을 접수하고 `202` 응답의 `notificationId`를 기록한다. Worker는 그 UUID를 `data.smokeId`로 보낸다.
3. `GET /notifications/{id}`의 `PROVIDER_ACCEPTED`와 FCM 메시지 이름, `GET /notifications/{id}/delivery`의 시도 횟수, Kafka 커밋, 앱 화면의 동일한 수신 ID와 수신 횟수를 대조한다. 메시지 이름은 공급자가 부여하고 `smokeId`는 Notification-Lab에서 부여한다.

2026-11-19 실험에서 MySQL·Kafka를 거친 Worker의 실제 발송 1건이 수락됐다. Worker와 Android 앱의 ID는 `55c87392-71a7-4151-93d8-a649a301f830`으로 일치했다. 시도·수신·Kafka 커밋은 각각 1회였고 Kafka 미처리는 0건이었다. 대량 실험은 HTTP Mock으로 실행한다.

## 준비형 캠페인에서 FCM 한 건 보내기

앞 절의 비공개 토큰 파일을 사용한다. 새 실험에는 발송 마커와 영수증 파일이 모두 없는 경로를 지정한다. 같은 실험을 복구할 때는 기존 경로와 파일을 보존한다. 시험 전용 MySQL·Kafka·Redis를 기동한다. 루프백 앱을 `app.provider.mode=FCM` 및 `app.delivery.max-attempts=1`로 실행할 때 다음 캠페인 설정을 추가한다.

```text
--app.traffic.lane=CAMPAIGN
--app.traffic.split-enabled=true
--app.rate-limit.client-enabled=true
--app.campaign.prepared.enabled=true
```

1. 전용 에뮬레이터에서 앱을 열고 등록을 확인한다. FCM의 `validate_only`로 토큰과 발송 권한을 점검한다. [FCM 전송 API](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages/send)
2. `POST /campaigns`에 `deliveryMode: "PREPARED"`와 `targetCount: 1`을 지정하고 멱등 키를 설정한다. 생성 응답의 캠페인 ID로 `POST /campaigns/{id}/start`를 한 번 호출한다. 준비 묶음의 공급자는 생성 시 DB에 고정되고, 릴레이가 FCM 전용 Kafka 토픽에 발행한다.
3. 캠페인의 FCM 묶음에서 `accepted_at`과 `receipt`의 `notificationId`, `providerMessageId`를 확인한다. 앱의 `smokeId`가 DB의 `notificationId`와 일치하고, 수신 횟수가 한 번인지 확인한다. 시작 요청, FCM 수락, 앱 수신 시각과 Kafka 끝·커밋 오프셋을 함께 기록한다.

준비형 FCM Worker는 [MySQL에 발송 시도를 먼저 기록](#발송-마커를-공유하지-않는-worker의-인계)하고 기존 단건 발송 마커를 사용한다. 정상 수락을 확인하면 `${FCM_SEND_MARKER}.receipt.json`에 영수증을 저장하고 MySQL에 커밋한 뒤 Kafka 오프셋을 확정한다. Worker가 종료되면 같은 경로의 영수증으로 미처리 Kafka 레코드를 복구한다. 호출 결과를 확인할 수 없고 영수증도 없으면 `ACCEPTANCE_UNKNOWN`을 DB에 남기고 해당 오프셋을 미커밋으로 둔다.

### 준비형 캠페인 실제 수신 결과

2026-12-11에 `40ae050` 소스로 빌드한 앱과 로컬 시험용 MySQL·Kafka·Redis를 실행했다. `PREPARED` 캠페인 한 건을 시작해 전용 Firebase 프로젝트의 FCM HTTP v1으로 Android API 34 에뮬레이터 한 대에서 실행 중인 시험 앱에 합성 데이터 메시지 한 건을 보냈다. 아래 시각은 한국 시간이다.

| 측정 지점 | 시각 | 시작 API 요청부터 경과 |
| --- | --- | ---: |
| 캠페인 준비 완료 | `09:35:15.621565` | — |
| 캠페인 시작 API 요청 | `09:35:16.138808` | 0초 |
| FCM HTTP 200 수락 | `09:35:20.044566` | 3.906초 |
| Android 앱 콜백 | 약 `09:35:20.372` | 약 4.233초 |

- FCM 메시지 이름은 MySQL 영수증의 `providerMessageId`에 저장됐다. DB `notificationId`와 앱 데이터의 `smokeId`는 `cd22e85e-260b-4da7-a8f0-d2cef801258b`로 일치했다. 발송 마커 1개, 앱 수신 1회를 확인했다.
- FCM 전용 Kafka 토픽의 파티션 0에서 커밋 오프셋과 끝 오프셋은 각각 1이었고 지연은 0이었다. 같은 `/start` 요청의 재호출은 HTTP 200을 반환했고 재호출 직후 앱 수신 기록은 1회였다.
- 에뮬레이터 원시 수신 시각은 `09:35:19.578`이었다. 발송 전후 `adb` 왕복 측정으로 파악한 시계 차이 약 794ms를 보정했다. FCM 수락부터 앱 콜백까지 약 327ms였다. 검증 범위는 포그라운드 앱의 데이터 메시지 수신이다.
- 검증 후 전용 계정에 임시 부여한 FCM 프로젝트 역할과 이번에 발급한 JSON 키 한 개를 회수했다. 로컬 키와 토큰 파일, 실험용 컨테이너와 볼륨을 정리했다.

### FCM 수락 후 응답 유실과 Worker 재시작

2026-12-11에 변경 전 코드 `395fc0d`로 로컬 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11에서 `PREPARED` 캠페인 한 건을 시작했다. 모의 FCM은 요청의 알림 ID를 수락 목록에 기록한 뒤 HTTP 상태와 영수증을 보내기 전에 연결을 닫았다. MySQL·Kafka와 발송 마커를 둔 채 첫 Worker JVM을 종료하고 새 JVM을 시작했다.

| 확인 항목 | 첫 Worker의 응답 유실 후 | 새 Worker의 재처리 후 |
| --- | --- | --- |
| 모의 FCM 누적 HTTP 호출 / 수락 | 1회 / 1건 | 1회 / 1건 |
| MySQL `prepared_campaign_batch` | `published_at` 기록, `accepted_at`·`receipt`는 `NULL` | 동일 |
| Kafka 파티션 0 | 끝 오프셋 1, 컨슈머 커밋 없음 | 끝 오프셋 1, 컨슈머 커밋 없음 |
| Worker 결과 | `FCM_OUTCOME_UNKNOWN`, 컨슈머 중단 | `FCM_LAB_SEND_LIMIT_REACHED`, 컨슈머 중단 |

모의 FCM 수락 ID와 발송 마커가 같은 알림을 가리켰다. 재시작 후에도 추가 HTTP 호출은 0회였고 캠페인 결과는 미완료로 남았다. 변경 전 스키마에는 수락 여부를 확인할 수 없는 건을 표시하는 상태가 없었다. 아래 명령은 변경 전 커밋의 테스트 메서드를 실행한다.

```bash
./gradlew --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.lostFcmResponseLeavesDeliveryPendingAfterWorkerProcessRestart'
```

### 준비형 FCM의 거절과 재시도

발송 마커는 요청을 시도했다는 증거다. 모의 FCM이 `429`나 `503`을 응답하면 서버가 이번 요청을 거절한 사실을 알 수 있다. 반면 응답을 받기 전에 연결이 끊기면 서버가 이미 수락했을 가능성이 있어 자동으로 다시 보내지 않는다.

[`V16` 마이그레이션](../src/main/resources/db/migration/V16__record_prepared_fcm_rejections.sql)이 `prepared_campaign_batch`에 누적 거절 횟수, 마지막 거절 코드, 재시도 시각을 추가한다. 수락 영수증이나 최초 미확정 시각을 기록하면 예약은 해제되고 이전 거절 횟수와 코드는 남는다.

| MySQL 상태 | Worker 동작 | Kafka 처리 |
| --- | --- | --- |
| `PENDING` | 첫 요청 전에 마커를 생성한다. | 미커밋 |
| `RETRY_WAIT` | 명시적 거절을 저장하고 다음 시각까지 소비를 일시 정지한다. | 미커밋, 그룹 멤버 유지 |
| `ACCEPTED` | 검증한 영수증을 파일과 MySQL에 저장한다. 같은 레코드가 다시 오면 발송을 생략한다. | DB 커밋 후 오프셋 확정 |
| `ACCEPTANCE_UNKNOWN` | 수락 여부가 불확실하므로 확인된 영수증을 기다린다. | 미커밋, 자동 재발송 금지 |
| `REJECTED` | 재발송을 멈춘다. 모의 FCM에서 거절 3회가 확인되면 격리를 시도한다. | 미커밋, 이후 레코드도 대기 |
| `QUARANTINED` | 모의 FCM의 세 번째 거절과 격리 시각이 저장됐다. 재전달돼도 다시 보내지 않는다. | 격리 커밋 후 오프셋 확정, 다음 레코드 처리 |

실제 FCM은 기존 마커당 HTTP 요청 1회 제한을 유지한다. `429`와 `503`을 받아도 `REJECTED`로 남는다. 자동 재시도는 `http://127.0.0.1` 모의 서버에서만 허용한다. 첫 요청과 두 번의 재시도에 각각 별도의 마커를 원자적으로 생성한다. 재시작 시 같은 DB와 마커 디렉터리를 유지해야 한다. 거절 결과가 DB에 저장되기 전에 종료되어 마커만 남으면 안전을 위해 미확정으로 처리한다.

- `429`는 첫 재시도에 최소 60초, 두 번째에 최소 120초를 기다린다. `Retry-After`가 더 길면 그 값을 우선한다.
- `503`은 10초, 20초로 대기를 늘린다. 서버가 요청한 대기 시간이 더 길면 그 값을 적용하고, 각 단계에서 0~2초, 0~4초의 무작위 지연을 더한다.
- [재시도 정책](../src/main/java/dev/jinhyeon/notificationlab/provider/FcmRetryPolicy.java)은 초 단위와 HTTP 날짜 형식의 `Retry-After`를 해석한다. 값이 없거나 잘못되면 기본 간격을 적용한다. 서버가 1시간을 넘게 기다리도록 요청하거나 세 번째 요청도 거절되면 재시도를 종료한다. 3회와 1시간은 이 실험에서 정한 상한이다. [Firebase의 요청 제한 및 재시도 권고](https://firebase.google.com/docs/cloud-messaging/scale-fcm#handling_retries) · [FCM 오류 코드](https://firebase.google.com/docs/cloud-messaging/error-codes) · [Retry-After 형식](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3)
- [전용 Kafka 소비자](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedFcmAcceptancePause.java)는 대기 중에도 그룹을 유지한다. 2초마다 MySQL의 UTC 시각과 예약을 대조하고, 재개한 Worker가 다시 기한을 확인한다. HTTP 호출 중에는 DB 트랜잭션을 유지하지 않는다. [Spring Kafka 3.3 일시 정지와 재개](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html)

```sql
SELECT delivery_status, fcm_rejections, fcm_last_rejection, fcm_retry_at,
       fcm_acceptance_unknown_at, accepted_at
FROM prepared_campaign_batch WHERE provider_kind = 'FCM';
```

#### 2026-12-13 로컬 거절 후 복구 실험

아래 표와 명령은 격리 도입 전 커밋 `b9a8d8e` 기준이다. 세 번째 거절 이후의 현재 동작은 [격리 실험](#모의-fcm의-재시도-소진과-격리)에서 확인할 수 있다.

Java 21, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11과 루프백 HTTP 서버를 사용했다. 회차별로 캠페인 1개, 합성 알림 1건, 전용 파티션 1개, 소비자 1개였다. 두 복구 실험에서 모의 서버는 첫 요청부터 60초 동안 `Retry-After: 60`과 JSON 오류를 반환하고 이후에는 정상 영수증을 반환했다. 간격은 모의 서버가 요청을 받은 시각끼리 비교했다.

| 조건 | 요청 사이의 간격 | HTTP 호출 / 수락 | MySQL 최종 상태 | Kafka 끝 / 커밋 |
| --- | --- | --- | --- | --- |
| 429 후 복구 | 61.977초 | 2회 / 1건 | `ACCEPTED` | 1 / 1 |
| 503 후 복구 | 61.919초 | 2회 / 1건 | `ACCEPTED` | 1 / 1 |
| 헤더 없이 503 세 번 | 11.910초, 24.306초 | 3회 / 0건 | `REJECTED` | 1 / 없음 |
| 429 후 재시도에서 수락 응답 유실 | 재시도 예약 시각을 앞당김 | 2회 / 1건 | `ACCEPTANCE_UNKNOWN` | 1 / 없음 |

[수정 전](PROGRESS.md#준비형-fcm의-429-및-503-응답과-worker-재시작)에는 거절 후 소비자가 중지됐다. 수정 후 두 복구 회차 모두 예약 중에는 미커밋이었고 기존 그룹 멤버가 추가 요청 한 번으로 수락을 확인했다. 표는 최초 레코드 처리 결과다. 이후 같은 레코드를 한 번 더 발행하면 커밋 오프셋이 2가 됐고 HTTP 호출은 늘지 않았다.

세 번째 거절 뒤 재시작해도 네 번째 호출은 없었다. 응답 유실 회차에서는 첫 거절 직후 재시작해 예약이 유지되는지 확인하고, 테스트 DB의 예약 시각을 현재로 당긴 다음 모의 서버가 수락 기록을 남기고 연결을 끊었다. 다시 재시작한 뒤에도 재발송은 없었다. 이 결과는 개별 알림의 복구 검증이며 대량 처리율과 단말 도착은 측정하지 않았다.

```bash
./gradlew --offline --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.rejectedRequestResumesOnSameConsumerAndCommitsOnlyAfterAcceptance*' \
  --tests '*PreparedFcmCampaignIntegrationTest.repeatedUnavailableStopsAtThreeAndStaysRejectedAcrossRestart' \
  --tests '*PreparedFcmCampaignIntegrationTest.restartKeepsRetryDeadlineAndLostRetryResponseCannotSendAgain' \
  --tests '*FcmRetryPolicyTest' --tests '*FcmPushProviderTest' \
  -PpreparedFcmRetryTiming=true --rerun
```

기본 테스트는 전용 MySQL의 예약 시각을 앞당겨 상태 전환을 확인한다. 위 명령에서 `-PpreparedFcmRetryTiming=true`를 사용하면 앞의 세 회차는 실제 시간을 기다린다. XML의 `FCM_RETRY`, `FCM_EXHAUSTED`, `FCM_RETRY_LOST`에 호출·수락·오프셋 결과가 남는다.

### 모의 FCM의 재시도 소진과 격리

세 번 **거절 응답을 확인했을 때**만 다음 알림을 처리할 수 있다. 세 번째 요청을 모의 FCM이 수락한 뒤 응답이 사라지면 확인된 거절은 두 번이다. 이때는 영수증을 확보할 때까지 같은 파티션을 멈춘다.

1. [Worker](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignDelivery.java)가 세 번째 `429` 또는 `503`을 받으면 [저장소](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignBatches.java)가 거절 횟수와 마지막 코드를 먼저 커밋한다. 이때 상태는 `REJECTED`다.
2. 별도 트랜잭션에서 같은 행의 `fcm_quarantined_at`을 한 번만 기록한다. [V17](../src/main/resources/db/migration/V17__quarantine_exhausted_prepared_fcm.sql)은 거절이 세 번이고 수락·미확정·재시도 시각이 모두 비어 있는 FCM 행에만 격리를 허용한다. 상태는 `QUARANTINED`가 되고 수락 영수증은 비어 있다. 일반 발송의 Kafka DLQ로 복사하거나 자동 재발행하지 않는다. [MySQL 8.4 CHECK 제약](https://dev.mysql.com/doc/refman/8.4/en/create-table-check-constraints.html)
3. MySQL 커밋 후 리스너가 정상 반환하면 해당 오프셋을 커밋한다. 격리 쓰기에 실패하면 소비자가 중지된다. 장애를 해소하고 Worker를 다시 시작하면 저장된 거절 기록으로 격리만 재시도한다. 격리가 끝난 레코드의 재전달은 HTTP 요청과 격리 시각 변경 없이 처리한다. [Spring Kafka 3.3의 RECORD 모드](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/message-listener-container.html)

실제 FCM은 이번 격리 대상에서 제외한다. 실제 발송의 1회 제한이나 1시간을 초과한 `Retry-After` 때문에 세 번 전에 끝난 거절은 `REJECTED`에서 중지한다. 여러 캠페인을 넣는 [통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)와 [선택 재발송 실습](#모의-fcm-격리-건-선택-재발송)에서는 루프백 모의 서버와 알림별 마커·영수증을 사용한다. 기존 마커는 삭제하지 않는다.

```sql
SELECT campaign_id, batch_no, fcm_rejections, fcm_last_rejection, fcm_quarantined_at
FROM prepared_campaign_batch
WHERE provider_kind = 'FCM' AND delivery_status = 'QUARANTINED'
ORDER BY fcm_quarantined_at DESC LIMIT 20;
```

#### 2026-12-13 로컬 격리 실험

Java 21, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11, 모의 FCM을 사용했다. 회차마다 같은 파티션에 한 건짜리 캠페인 두 개를 순서대로 발행한 뒤 소비자 한 개를 시작했다. 아래 요청·수락은 각 행까지 회차 내 누적이다.

| 조건 | 첫 알림 | 다음 알림 | HTTP 요청 / 수락 | Kafka 끝 / 커밋 |
| --- | --- | --- | --- | --- |
| 변경 전 `b9a8d8e`에서 503 세 번, Worker 재시작 | `REJECTED` | `PENDING` | 3 / 0 | 2 / 없음 |
| 503 세 번, 다음 영수증의 DB 쓰기를 잠시 차단 | `QUARANTINED` | `PENDING` | 4 / 1 | 2 / 1 |
| 잠금 해제 후 같은 소비자가 다음 영수증 저장 | `QUARANTINED` | `ACCEPTED` | 4 / 1 | 2 / 2 |
| 두 레코드를 다시 발행하고 Worker 재시작 | `QUARANTINED` | `ACCEPTED` | 4 / 1 | 4 / 4 |
| 별도 회차에서 429 세 번, MySQL 트리거로 격리 쓰기 거부 | `REJECTED` | `PENDING` | 3 / 0 | 2 / 없음 |
| 트리거 제거 후 Worker 재시작 | `QUARANTINED` | `ACCEPTED` | 4 / 1 | 2 / 2 |
| 별도 회차에서 503 두 번, 세 번째 수락 응답 유실 후 재시작 | `ACCEPTANCE_UNKNOWN` | `PENDING` | 3 / 1 | 2 / 없음 |

변경 후 첫 회차에서는 503 응답을 받은 뒤 실제 재시도 간격이 11.957초와 22.105초였다. 두 번째 거절까지 커밋은 없었고, 격리 전후 소비자 그룹의 멤버 ID가 같았다. 재시작 후에도 최초 격리 시각이 유지됐다. 다른 두 회차와 변경 전 대조에서는 테스트 DB의 예약 시각을 앞당겼다. 마지막 회차에서는 MySQL이 미확정 행에 격리 시각을 쓰는 시도도 거부했다. 모든 회차의 중복 수락은 0건이다. 실제 FCM과 단말 도착은 이번 실험 범위에서 제외했다.

```bash
./gradlew --offline --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.exhaustedMockRetries*' \
  --tests '*PreparedFcmCampaignIntegrationTest.failedQuarantine*' \
  --tests '*FcmPushProviderTest' --tests '*FcmRetryPolicyTest' \
  -PpreparedFcmRetryTiming=true --rerun
./gradlew --offline --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.lostFinalAttempt*' --rerun
```

각 실행 직후 JUnit XML의 `FCM_QUARANTINE`, `FCM_QUARANTINE_RECOVERY`, `FCM_QUARANTINE_UNKNOWN`에서 계측값을 확인할 수 있다.

### 모의 FCM 격리 지표와 경보

운영자가 먼저 확인할 값은 **최근 1분간 새로 격리된 건수**다. 이 값이 0으로 돌아와도 이전에 격리한 건은 MySQL에 남는다. 격리 경보가 해제되면 신규 발생이 멈춘 것이며, 기존 알림의 재발송이나 복구를 뜻하지 않는다.

[준비형 캠페인 앱](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedFcmAcceptanceMetrics.java)에서 `app.traffic.lane=CAMPAIGN`과 `app.campaign.prepared.enabled=true`를 사용한다. [Grafana 대시보드](../monitoring/grafana/dashboards/notification-lab.json)의 역할 필터를 캠페인 또는 전체로 두면 수락 미확정 패널 바로 아래에 다음 세 패널이 보인다.

| 패널 | 지표 또는 경보 | 해석 |
| --- | --- | --- |
| FCM 격리 건수 | `notification_prepared_fcm_quarantined` | MySQL에 현재 `QUARANTINED`로 남아 있는 FCM 알림 수 |
| FCM 신규 격리 추이 · 최근 1분 | `notification_prepared_fcm_quarantined_last_minute` | 매 조회 시점 직전 60초 동안 처음 격리된 알림 수. 같은 건이 여러 시점에 보이므로 합산하지 않는다. |
| FCM 신규 격리 경보 | `NotificationFcmQuarantined` | 최근 1분간 한 건 이상 격리되면 첫 평가에서 발생한다. 유효한 표본에서 신규 격리가 0건으로 돌아오면 해제된다. |

[MySQL 집계](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignBatches.java)는 미확정과 격리를 한 번에 조회한다. 격리 최초 시각 `fcm_quarantined_at`이 DB의 UTC 시각 기준 `(현재 - 60초, 현재]`에 들어오면 신규 건에 포함한다. Kafka 재전달은 최초 시각을 바꾸지 않는다. 수락 미확정이 해소돼 최초 감지 시각만 보존된 행도 미확정 집계에서 제외한다.

[경보 규칙](../monitoring/prometheus/rules.yml)은 같은 앱에서 수집한 두 격리 지표를 먼저 확인하고 같은 MySQL을 보는 앱들의 최댓값을 사용한다. 격리 건수와 신규 건수는 [Micrometer 게이지](https://docs.micrometer.io/micrometer/reference/1.15/concepts/gauges.html)다. 조회 실패나 조회 시작 후 15초가 지난 표본은 네 게이지 모두 `NaN`이 된다. 일부 지표가 없거나 유효하지 않은 상태가 30초 동안 지속되면 기존 `NotificationFcmAcceptanceSampleUnavailable` 경보로 알린다. 준비형 기능이 꺼져 네 지표가 모두 없는 앱은 제외한다. 수집 대상 연결 실패는 `NotificationTargetDown`으로 확인한다.

#### 2026-12-14 로컬 모의 거절 재현

Java 21, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11, Prometheus 3.13.5, Grafana 13.3.0을 사용했다. 캠페인 API와 Worker를 별도 JVM으로 실행하고 같은 파티션에 합성 알림 두 건을 발행했다. 소비자 한 개가 첫 건을 모의 FCM에 보내 세 번 연속 503을 받았다. 재시도 간격은 11.910초와 22.157초였다. 테스트 DB 시각과 예약 시각을 바꾸지 않았다.

| 시각 (한국 시간) | 단계 | 격리 보관 | 최근 1분 신규 | Prometheus / Grafana |
| --- | --- | ---: | ---: | --- |
| 01:45:09.627 | 발송 전 | 0 | 0 | 비활성 / 0 |
| 01:45:47.144 | MySQL 격리 기록 | 1 | 1 | 수집 전 DB 기준 |
| 01:45:56.699 | 경보 발생 확인 | 1 | 1 | 발생 중 / 1 |
| 01:46:56.830 | 신규 격리 없이 1분 경과 | 1 | 0 | 비활성 / 0 |
| 01:47:00.957 | 두 건 재전달 후 Worker 재시작 | 1 | 0 | 비활성 / 0 |

격리 기록부터 발생 확인까지 9.554초, 해제 확인까지 69.686초였다. 앱의 DB 조회 간격과 Prometheus 수집·평가 간격은 각각 5초다. 표는 테스트가 두 시스템에서 일치하는 값을 관측한 시각이다. [Prometheus의 경보 상태](https://prometheus.io/docs/prometheus/3.13/configuration/alerting_rules/)와 Grafana에 등록된 패널 쿼리의 반환값을 대조했다. Grafana 데이터 소스 프록시에서 추이 패널의 [구간 쿼리](https://prometheus.io/docs/prometheus/3.13/querying/api/)를 1초 간격으로 실행한 결과 111개 시점에서 값이 0 → 1 → 0으로 바뀌었다. 브라우저 화면의 육안 확인과 외부 메신저 전송은 범위에서 제외했다.

첫 건은 격리됐고 두 번째 건만 한 번 수락됐다. Kafka 끝·커밋 오프셋은 각각 2였고, 두 건을 재전달한 뒤에는 각각 4였다. 총 HTTP 호출 4회, 중복 수락 0건이며 재전달로 인한 추가 호출과 미확정 경보는 없었다. 격리 시각은 처음 값 그대로 남았다. 실제 FCM과 단말 수신은 테스트하지 않았다.

전체 빌드에서는 503 재시도 시각을 앞당겨 다시 검증했다. 격리 후 12.515초에 경보 발생을, 72.439초에 해제를 확인했다. 구간 조회 결과 84개에서 동일하게 0 → 1 → 0건을 관측했다. 별도 미확정 실험에서 미확정 경보가 61.947초에 발생했을 때도 격리 패널 세 개는 모두 0이었다.

```bash
./gradlew --offline --no-daemon --console=plain test --tests '*MonitoringIntegrationTest' --rerun
./gradlew --offline --no-daemon --console=plain test \
  --tests '*PreparedFcmAcceptanceMetricsTest' \
  --tests '*PreparedFcmCampaignIntegrationTest.exhaustedMockRetries*' \
  -PpreparedFcmRetryTiming=true --rerun
```

[통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)의 JUnit XML에서 `FCM_QUARANTINE_DB`, `FCM_QUARANTINE_ALERT`, `FCM_QUARANTINE_TREND`, `FCM_QUARANTINE`으로 관측값을 찾을 수 있다. 기본 테스트는 503 재시도 예약만 앞당기고 격리 지표의 1분 구간은 실제로 기다린다.

### 모의 FCM 격리 건 선택 재발송

격리 경보가 뜨면 **거절 원인을 확인하고 복구한 뒤 원본 한 건을 선택**한다. 원본은 `QUARANTINED`로 보존하고 새 캠페인의 `targetStatus`로 재발송 결과를 확인한다. 새 건이 수락돼도 Grafana의 격리 보관 건수에는 원본이 남는다. 다시 격리된 새 건까지 포함하면 보관 건수는 두 건이다.

#### 운영자 확인 순서

1. `GET /campaigns/prepared/fcm/quarantines`에서 격리 시각, 마지막 응답 코드, 거절 횟수와 `eligible`을 확인한다. 한 번에 캠페인 UUID 오름차순으로 최대 50건을 조회한다. 다음 페이지는 `?after=마지막_UUID`로 요청한다. 제목, 본문, 토큰, 수신자와 영수증은 목록과 상세 응답에 포함하지 않는다.
2. `GET /campaigns/prepared/fcm/quarantines/{campaignId}`에서 선택한 한 건을 다시 확인한다. `eligible=true`는 발행과 격리가 끝난 원본에 아직 재발송 기록이 없다는 뜻이다. `ACCEPTANCE_UNKNOWN`은 [확인된 영수증 등록](#확인한-fcm-영수증으로-처리-재개) 절차를 따른다.
3. `POST /campaigns/prepared/fcm/quarantines/{campaignId}/redrive`에 사유와 중복 위험 확인을 보낸다. 사유는 `PROVIDER_RECOVERED`, `CONFIGURATION_FIXED`, `MANUAL_REVIEW` 중 하나다. 선택한 원본의 정의를 복사해 대상 한 건을 새 ID로 즉시 발송 요청한다. 기존 예약 시각은 적용하지 않는다.
4. 원본 상세에서 `redrive.targetCampaignId`와 `targetStatus`를 확인한다. `202`는 접수 완료이고 `ACCEPTED`는 모의 공급자 수락이다. 같은 사유로 다시 요청하면 최초 시각과 ID가 같은 `200` 응답을 받는다. 다른 사유, 격리 전 상태, 재발송으로 만든 캠페인은 `409`가 된다. 사유 또는 위험 확인을 빠뜨리면 `400`이 된다.

[API](../src/main/java/dev/jinhyeon/notificationlab/api/PreparedFcmQuarantineController.java)와 [서비스](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedFcmQuarantineService.java)는 로컬 모의 FCM 설정에서만 작동한다. [V18](../src/main/resources/db/migration/V18__audit_prepared_fcm_redrives.sql)은 새 모의 캠페인을 `fcm_mock_only=TRUE`로 구분한다. 기존 행의 기본값은 `FALSE`라서 과거의 미표시 행과 실제 FCM 행은 선택 대상에서 제외된다. 릴레이와 Worker가 모두 이 값을 확인한다. 실험 환경을 바꿀 때는 전용 MySQL, Kafka, Redis, 발송 마커 경로를 사용한다. 다른 설정의 Worker가 같은 그룹에서 레코드를 받으면 오프셋을 넘기지 않고 중단한다.

원본 한 건당 수동 재발송은 한 번만 허용한다. [MySQL의 잠금 읽기](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)로 원본을 먼저 잠근다. 새 캠페인·준비 묶음·시작 요청과 `prepared_fcm_redrive`의 사유·확인·시각을 한 트랜잭션에 저장한다. 원본 ID 기본 키와 대상 ID 유니크 제약도 적용한다. 일반 시작 API의 [별도 트랜잭션](https://docs.spring.io/spring-framework/docs/6.2.x/javadoc-api/org/springframework/transaction/annotation/Propagation.html)은 이 경로에서 사용하지 않는다. 커밋 이후 릴레이가 Kafka로 보내고 브로커 ACK 후 발행을 기록한다. 모의 FCM에선 새 건도 최대 3회까지 시도한다. 세 번 모두 거절되면 새 건도 격리하고 거기서 멈춘다.

#### 로컬에서 한 건 따라 하기

[모의 서버](../tools/fcm-smoke/mock_quarantine.py)는 루프백에서 유효한 합성 요청을 처음 세 번 거절하고 이후 요청을 수락한다. 한 번에 캠페인 한 건으로 실습한다. 실제 FCM 토큰 파일이나 서비스 계정을 사용하지 않는다. 같은 실험을 재시작할 때는 서버, DB, Kafka, 마커와 영수증을 유지한다. 인증이 없는 실습용 API이므로 외부에 공개하지 않는다.

첫 터미널에서 모의 서버를 띄운다.

```sh
python3 tools/fcm-smoke/mock_quarantine.py
```

두 번째 터미널에서는 [로컬 실행 환경](../README.md)을 준비한 뒤 아래 명령으로 앱을 실행한다. Compose 포트는 기존 실험과 겹치지 않게 정한다. `MARKER_DIR`는 처음에만 생성한다.

```sh
set -a
. ./.env
set +a
docker compose -p fcm-redrive --profile redis up -d --wait
MARKER_DIR=$(mktemp -d)
./gradlew bootJar
java -jar build/libs/notification-lab-0.3.0-SNAPSHOT.jar \
  --server.address=127.0.0.1 --app.traffic.lane=CAMPAIGN --app.traffic.split-enabled=true \
  --app.campaign.prepared.enabled=true --app.rate-limit.client-enabled=true \
  --app.provider.mode=FCM --app.delivery.max-attempts=1 \
  --app.provider.fcm.project-id=synthetic-fcm-campaign --app.provider.fcm.mock-port=18091 \
  --app.provider.fcm.send-marker="$MARKER_DIR/sent"
```

세 번째 터미널에서 캠페인을 생성한다. 응답의 `campaignId`를 `ID`에 넣어 시작한다. 격리 조회 결과를 확인한 후에만 아래 재발송 명령을 실행한다.

```sh
API=http://127.0.0.1:8080/campaigns
curl -sS "$API" -H 'Content-Type: application/json' -H 'Idempotency-Key: local-redrive-01' \
  -d '{"name":"Lab","title":"Lab","body":"Synthetic","targetCount":1,"deliveryMode":"PREPARED"}'
ID='응답의_campaignId'
curl -i -X POST "$API/$ID/start"
Q="$API/prepared/fcm/quarantines"
curl -sS "$Q"
```

```sh
curl -i "$Q/$ID/redrive" -H 'Content-Type: application/json' \
  -d '{"reason":"PROVIDER_RECOVERED","acknowledgePossibleDuplicate":true}'
curl -sS "$Q/$ID"
```

상세 응답의 `targetStatus`가 `PENDING`이면 잠시 후 다시 조회한다. 실습을 마치면 앱과 모의 서버를 종료하고 `docker compose -p fcm-redrive --profile redis down`으로 컨테이너를 정리한다. 이 명령은 DB와 Kafka 볼륨을 보존한다.

#### 2026-12-14 로컬 선택 재발송 검증

Java 21, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11, 준비형 전용 파티션 1개와 소비자 1개를 사용했다. [통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)는 거절 직후 테스트 DB의 다음 시도 예약을 앞당긴다. 각 행은 별도 실행이다.

| 조건 | HTTP 호출 / 모의 수락 | Kafka 끝 / 커밋 | 확인 결과 |
| --- | --- | --- | --- |
| 원본 두 건을 각각 503 세 번으로 격리하고 한 건만 선택 | 7 / 1 | 2 / 2 → 3 / 3 → 5 / 5 | 동시 요청은 202·200으로 같은 새 ID를 받았다. 두 원본은 그대로 남았고 Worker 재시작과 원본·새 건 재전달 후 추가 호출은 0회였다. |
| 원본과 재발송 건 모두 429 세 번 | 6 / 0 | 2 / 2 | 두 건 모두 격리됐다. 두 번째 수동 재발송은 409였다. |
| 503 두 번 후 마지막 수락 응답 유실 | 3 / 1 | 2 / 미커밋 | 첫 건은 `ACCEPTANCE_UNKNOWN`, 뒤 건은 `PENDING`이었다. 목록은 비어 있었고 재발송 요청은 409였다. |

첫 회차에서 감사 기록 쓰기를 거부했을 때 API는 503을 반환했다. 원본 캠페인과 묶음은 각각 두 건, 감사 기록은 0건, Kafka 끝 오프셋은 2로 유지됐다. 장애 해소 후 동시 요청으로 생성된 감사 기록은 한 건이었다. 모의 설정이 빠진 별도 Worker는 마커를 만들기 전에 중단했고 끝 3·커밋 2에서 멈췄다. 설정이 맞는 Worker가 처리한 새 영수증의 ID는 재발송 대상 ID와 같았다.

전체 빌드의 [격리 경보 실험](#모의-fcm-격리-지표와-경보)에서도 새 모의 설정을 사용했다. 같은 빌드에서 503 거절을 세 번 재현하자 격리 후 6.425초에 Prometheus 경보가 발생했고 71.385초에 해제됐다. Grafana 추이 쿼리의 82개 표본에서 최근 1분 신규 격리는 0 → 1 → 0건으로 바뀌었다. 경보 발생 시 조회 API의 선택 가능 원본이 같은 한 건이었고 해제 후에도 격리 보관 건수는 1건이었다.

실행 JAR로 두 번 더 확인할 때는 예약을 그대로 기다렸다. 첫 번째 임시 루프백 서버에서 503 재시도 간격은 12.515초와 24.077초였다. 두 번째로 저장소의 모의 서버를 사용했을 때 캠페인 생성 요청 직전부터 격리 조회까지 38.299초였다. 두 회차 모두 앱 전체를 재시작한 뒤 같은 요청은 200과 최초 기록을 반환했다. 회차별 HTTP 4회, 수락 1건, 추가 수락 0건, 끝·커밋 오프셋 2, 지연 0건이었다. 첫 회차의 오프셋 조회 시점에는 그룹 재조정 경고가 있었다. 두 번째 회차는 재시작 후 8초를 더 기다리고 같은 수치를 확인했다. 실제 FCM 전송과 기기 도착은 실험 범위에서 제외했다.

```sh
./gradlew --offline --no-daemon --console=plain test --rerun \
  --tests '*PreparedFcmCampaignIntegrationTest.redrive*' \
  --tests '*PreparedFcmCampaignIntegrationTest.onlyTheBound*' \
  --tests '*PreparedFcmCampaignIntegrationTest.lostFinalAttempt*' \
  --tests '*FcmPushProviderTest'
python3 -B -m unittest discover -s tools/fcm-smoke -v
```

### 격리 건 재발송 중 모의 FCM 수락 응답 유실

2026-12-14에 원본 한 건을 503으로 세 번 거절한 뒤 격리했다. 원본에 [선택 재발송](#모의-fcm-격리-건-선택-재발송)을 한 번 요청해 새 캠페인을 만들었다. 루프백 모의 서버는 네 번째 HTTP 요청의 알림 ID와 공급자 메시지 이름을 기록하고 응답 헤더를 보내기 전에 연결을 닫았다. Worker가 MySQL에 `ACCEPTANCE_UNKNOWN`을 남기고 대기하는 것을 확인한 뒤 해당 JVM을 종료하고 같은 설정으로 다시 시작했다.

Java 21과 Testcontainers의 MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11, Prometheus 3.13.5, Grafana 13.3.0을 사용했다. API와 모의 서버를 유지한 채 준비형 FCM 전용 파티션 한 개에 소비자 한 개를 연결했다. 첫 회차는 재시도 예약을 변경하지 않았다. 원본의 HTTP 호출 간격은 11.753초, 22.114초였다.

| 관측 시각(KST) | 단계 | 신규 격리 경보 | 미확정 건수 / 최장 대기 | 미확정 경보 | Kafka 끝 / 커밋 | 누적 HTTP 호출 / 수락 |
| --- | --- | --- | --- | --- | --- | --- |
| 13:31:36.500 | 원본 격리 | 발생 | 0건 / 0초 | 비활성 | 1 / 1 | 3회 / 0건 |
| 13:31:42.194 | 재발송 응답 유실, 재시작 전 | 발생 | 1건 / 0.496초 | 비활성 | 2 / 1 | 4회 / 1건 |
| 13:32:46.955 | 재시작 후, 영수증 등록 전 | 해제 | 1건 / 65.597초 | 발생 | 2 / 1 | 4회 / 1건 |
| 13:33:02.348 | 영수증 등록 후 | 비활성 | 0건 / 0초 | 해제 | 2 / 2 | 4회 / 1건 |

- **두 경보의 기준이 다르다.** `NotificationFcmQuarantined`는 최근 1분간 신규 격리가 0건이 되면서 해제됐다. 원본은 격리 시각을 유지했고 보관 건수는 계속 1건이었다. `NotificationFcmAcceptanceUnknown`은 새 건의 대기가 60초 이상인 표본에서 발생했다. 표의 시각은 Prometheus 규칙 API와 Grafana 패널 23~28의 쿼리 결과가 함께 확인된 시점이다.
- **Worker 재시작 직후에도 끝 2, 커밋 1이었다.** 새 건의 영수증은 비어 있었고 최초 미확정 시각은 그대로였다. 같은 사유로 원본에 다시 요청하면 HTTP 200과 최초 재발송 기록이 돌아왔다. 새 건의 재발송 요청은 409였다. 캠페인은 원본과 새 건 두 개, 재발송 감사 기록은 한 건이었다.
- **영수증은 새 캠페인에 등록했다.** 모의 서버가 보관한 수락 기록을 [영수증 등록 명령](#확인한-fcm-영수증으로-처리-재개)에 전달했다. `RECORDED` 확인 후 약 14.85초에 경보 해제를 관측했다. MySQL과 원본 상세의 `targetStatus`는 `ACCEPTED`가 됐고 최초 미확정 시각은 보존됐다. 재시작한 Worker가 같은 Kafka 그룹 멤버로 처리를 마쳐 미처리 0건, 재시작 후 추가 HTTP 호출 0회, 중복 수락 0건이었다.

두 번째 회차는 `47bbbcb`에 변경된 통합 테스트만 적용한 사본에서 기본 `provider` 그룹으로 실행했다. 테스트 DB에서 원본의 다음 재시도 예약만 앞당겨 호출 간격이 1.864초, 2.025초였다. 두 경보의 1분 구간은 실제 시간을 사용했다. 미확정 대기 4.887초 표본에서 경보는 비활성, 69.974초 표본에서 발생, 영수증 등록 후 0건·0초에서 해제됐다. 첫 회차와 동일하게 Kafka 끝 오프셋은 2로 유지되고 커밋은 등록 후에만 1에서 2로 올랐다. 모의 서버는 총 4회 호출에 한 건을 수락했고 재시작 후 추가 호출은 없었다.

[통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)는 모의 서버가 보관한 수락 근거를 사용한다. 외부 수락을 확인할 근거가 없는 경우에는 영수증을 만들어 등록하지 않는다. 실제 FCM 발송, 기기 수신, AWS는 검증 범위에서 제외했다.

```sh
./gradlew --offline --no-daemon --console=plain test --rerun -PpreparedFcmRetryTiming=true \
  --tests '*PreparedFcmCampaignIntegrationTest.redriveLostResponseWaitsAcrossRestartUntilTheConfirmedReceiptClearsTheAlert'
./gradlew --offline --no-daemon --console=plain test --rerun -PciTestGroup=provider
```

JUnit XML의 `FCM_REDRIVE_LOST`에서 단계별 호출·수락·오프셋을, `FCM_ALERT`와 `FCM_QUARANTINE_ALERT`에서 같은 시점의 경보와 패널 값을 대조할 수 있다.

### FCM 수락 미확정 상태와 Worker 재시작

`V15`는 `prepared_campaign_batch.fcm_acceptance_unknown_at`에 미확정 상태를 처음 저장한 시각을 남긴다. MySQL이 이 시각과 `accepted_at`을 바탕으로 `delivery_status`를 계산한다. 수락 영수증이 저장된 행은 `ACCEPTED`, 미확정 시각만 있는 행은 `ACCEPTANCE_UNKNOWN`이다. 두 시각이 비어 있으면 `V15`에서는 `PENDING`이었고 `V16`부터는 거절 기록과 예약 여부, `V17`부터는 격리 시각도 확인한다. [MySQL 8.4 생성 열](https://dev.mysql.com/doc/refman/8.4/en/create-table-generated-columns.html)

2026-12-11에 같은 로컬 구성과 모의 FCM으로 각 회차 한 건을 재현했다. 첫 Worker JVM의 종료 전후에 같은 MySQL·Kafka와 발송 마커를 사용했다.

| 장애 조건 | 첫 Worker 이후 MySQL | Worker 재시작 후 MySQL | 모의 FCM 호출 / 수락 | Kafka 파티션 0 |
| --- | --- | --- | --- | --- |
| 수락 후 응답 유실 | `ACCEPTANCE_UNKNOWN`, 최초 감지 시각 기록 | 상태와 최초 감지 시각 유지 | 1회 / 1건 | 끝 오프셋 1, 커밋 없음 |
| 수락 후 응답 유실과 첫 상태 쓰기 거부 | `PENDING`, 최초 감지 시각 없음 | 같은 알림의 마커로 `ACCEPTANCE_UNKNOWN` 기록 | 1회 / 1건 | 끝 오프셋 1, 커밋 없음 |

두 회차에서 새 Worker가 추가 HTTP 요청을 보내지 않았다. 수락 시각과 영수증은 `NULL`이었다. 전용 컨슈머는 수락 여부가 확정되지 않은 레코드에서 중단됐다. 정상 수락과 이미 완료된 레코드의 재전달은 오프셋을 커밋했다. `V14`의 기존 수락 영수증과 대기 행은 `V15` 적용 후 각각 `ACCEPTED`와 `PENDING`으로 조회됐다. [Spring Kafka 3.3 오류 처리](https://docs.spring.io/spring-kafka/reference/3.3/kafka/annotation-error-handling.html#container-stopping-error-handlers)

```sql
SELECT campaign_id, batch_no, delivery_status, fcm_acceptance_unknown_at
FROM prepared_campaign_batch
WHERE delivery_status = 'ACCEPTANCE_UNKNOWN';
```

```bash
./gradlew --no-daemon --console=plain test --tests '*PreparedFcmCampaignIntegrationTest'
```

### 발송 마커를 공유하지 않는 Worker의 인계

2026-12-14에 로컬 Worker JVM 두 개를 순서대로 실행했다. API와 MySQL 8.4.8, Kafka 4.0.2의 파티션 한 개·소비자 그룹, Redis 7.4.11, 루프백 모의 FCM을 유지했다. Worker B에 A와 같은 폴더를 지정한 경우와 빈 폴더를 지정한 경우를 비교했다. 실험마다 합성 알림 한 건을 사용했다.

1. 모의 FCM이 Worker A의 요청을 수락 목록에 추가하고 HTTP 응답 전에 연결을 닫았다.
2. MySQL 트리거로 `fcm_acceptance_unknown_at` 저장을 거부했다. 오류를 확인하고 A를 강제 종료했다. DB에는 영수증 없는 `PENDING`이 남았고 Kafka 끝 오프셋은 1, 커밋은 없었다.
3. 트리거를 제거하고 Worker B가 같은 레코드를 인계받도록 했다. 새 폴더에는 기존 마커와 영수증 파일을 복사하지 않았다.

| 버전과 Worker B의 저장 위치 | 누적 HTTP 호출 / 수락 | B의 발송 마커 | 영수증 등록 전 상태 | Kafka 끝 / 커밋 |
| --- | --- | --- | --- | --- |
| `bc4ac7f`, 기존 폴더 | 1회 / 1건 | 기존 파일 | `ACCEPTANCE_UNKNOWN` | 1 / 없음 |
| `bc4ac7f`, 빈 폴더 | 2회 / 2건 | 새 파일 생성 | `ACCEPTANCE_UNKNOWN` | 1 / 없음 |
| V19 적용, 기존 폴더 | 1회 / 1건 | 기존 파일 | `ACCEPTANCE_UNKNOWN` | 1 / 없음 |
| V19 적용, 빈 폴더 | 1회 / 1건 | 없음 | `ACCEPTANCE_UNKNOWN` | 1 / 없음 |

수정 전에는 B가 DB의 `PENDING`을 읽고 새 폴더에 발송 마커를 만들 수 있어 한 건을 두 번 보냈다. 수정 후에는 두 조건 모두 모의 서버에서 확인한 알림 ID와 메시지 이름을 [영수증 등록 명령](#확인한-fcm-영수증으로-처리-재개)에 전달했다. B를 다시 시작하지 않고 같은 그룹 멤버가 `ACCEPTED`를 확인해 오프셋 1을 커밋했다. 최초 미확정 시각은 보존됐고 추가 호출은 0회였다.

#### 발송을 허용하는 조건

- 준비형 FCM은 캠페인당 대상 한 명, 묶음 번호 0으로 제한한다. [V19](../src/main/resources/db/migration/V19__claim_prepared_fcm_sends.sql)는 `prepared_fcm_send_claim`의 기본 키를 캠페인 ID와 시도 번호로 둔다. 첫 시도는 1이고 모의 FCM 거절이 DB에 기록된 뒤 재시도 시각이 도래하면 다음 번호를 사용한다. 최대 3회다. 실제 FCM의 기존 단건 제한은 유지한다.
- [저장소](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignBatches.java)는 [독립된 트랜잭션](https://docs.spring.io/spring-framework/docs/6.2.19/javadoc-api/org/springframework/transaction/annotation/Propagation.html#REQUIRES_NEW)에서 시도 기록을 커밋한다. [Worker](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignDelivery.java)는 그 뒤에 HTTP를 호출한다. [기본 키 충돌](https://dev.mysql.com/doc/refman/8.4/en/constraint-primary-key.html)이 나면 이전 호출이 수락됐을 수 있어 다시 보내지 않는다. 로컬에 완성된 영수증이 있으면 이를 먼저 반영한다.
- 시도 기록 자체를 거부하는 별도 MySQL 트리거도 시험했다. 이때는 발송 마커·HTTP 호출·수락·커밋이 모두 없었다. 트리거를 제거하고 새 Worker를 기동하자 시도 1번을 기록하고 한 번 수락받아 오프셋 1을 커밋했다.

공유 기록은 발송 시도를 선점했다는 뜻이다. 공급자 수락을 입증하려면 해당 알림의 영수증이 필요하다. V19는 과거 발송 시도를 소급 생성하지 않는다. 전환 시 구버전 Worker와 겹쳐 실행하지 않고 이전 미완료 건은 원래 마커·영수증과 대조한다. 두 JVM이 같은 Mac을 사용했으며 실제 EC2 장애, 실제 FCM 호출과 기기 도착은 검증 범위에 포함하지 않았다.

#### 재현 명령

[통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)의 `FCM_HANDOFF`와 `FCM_SEND_CLAIM` 출력으로 호출 수·수락 수·오프셋을 대조한다. 수정 전 비교는 `bc4ac7f` 사본에 이 통합 테스트 파일만 덮어쓴 다음 아래 첫 명령만 실행한다. 빈 폴더 조건에서 호출 수 검증이 실패한다.

```sh
./gradlew --offline --no-daemon --console=plain test --rerun \
  --tests '*PreparedFcmCampaignIntegrationTest.newHostWithoutMarkersMustNotResendAfterLostResponseAndFailedUnknownWrite' \
  --tests '*PreparedFcmCampaignIntegrationTest.restartRecordsUnknownFromTheMarkerWhenMySqlRejectedTheFirstWrite'
./gradlew --offline --no-daemon --console=plain test --rerun \
  --tests '*PreparedFcmCampaignIntegrationTest.failedSharedClaimStopsBeforeHttpAndLeavesTheAttemptAvailableToAnotherHost'
./gradlew --offline --no-daemon --console=plain test --rerun -PciTestGroup=provider
```

#### 시도 기록 후 HTTP 호출 전 강제 종료

발송 기록만 보고 수락을 확정할 수 없는 이유를 확인했다. [별도 재현 패치](experiments/prepared-fcm-before-http-claim.patch)는 Worker A의 `FcmPushProvider.sendPrepared` 진입점에서 Java 디버거로 실행을 멈춘다. 별도 DB 연결에서 커밋된 첫 시도 기록이 보이고 발송 마커와 HTTP 요청이 없는 상태에서 A를 강제 종료했다.

빈 폴더로 시작한 B가 대기한 뒤 3초 동안 `ACCEPTANCE_UNKNOWN`, HTTP 호출 0회, 수락 0건, Kafka 끝 1·커밋 없음을 확인했다. 이 경우 실제로는 보내지 못했지만 B가 확인할 수 있는 정보는 수락 후 응답이 유실된 경우와 같다. 중복 방지를 우선해 자동 재발송하지 않는다. 수락 근거가 없으므로 영수증을 임의로 등록하지 않았다. 같은 파티션의 후속 레코드도 대기할 수 있다.

아래 명령은 변경한 커밋의 임시 사본에서 실행한다. JDK 21, Docker와 로컬에 캐시된 Gradle 의존성이 필요하다.

```sh
probe_dir=$(mktemp -d)
git archive HEAD build.gradle settings.gradle compose.monitoring.yml compose.topology.yml compose.yml deploy gradle gradlew src monitoring | tar -x -C "$probe_dir"
git -C "$probe_dir" apply "$PWD/docs/experiments/prepared-fcm-before-http-claim.patch"
(
  cd "$probe_dir" && ./gradlew --offline --no-daemon --console=plain test --rerun \
    --tests '*PreparedFcmCampaignIntegrationTest.workerKilledAfterSharedClaimBeforeHttpRemainsUnconfirmedOnAnotherHost'
)
```

### 서울 EC2 두 대의 준비형 FCM 인계

2026-12-14에 `8e67372`로 합성 알림 한 건을 보냈다. 첫 서버의 로컬 발송 마커와 영수증을 읽을 수 없는 두 번째 서버가 같은 알림을 다시 호출하는지 확인했다. [시각과 상태별 관측값](experiments/prepared-fcm-seoul-handoff-2026-12-14.json)

- 서울의 A(`m7i-flex.large`)와 B(`t3.small`)에서 Java 21로 동일한 JAR을 실행했다. 각자 빈 메모리 파일 시스템 경로를 사용했다. 두 실행본의 SHA-256을 Mac의 빌드 결과와 대조했다.
- Mac에 API·Outbox Relay, 격리한 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11, 모의 FCM을 유지했다. 두 Worker는 SSH 터널을 통해 같은 서비스에 연결했고 Kafka 파티션 한 개와 같은 소비자 그룹을 사용했다.
- 모의 FCM은 수락 기록을 저장한 뒤 응답을 보내기 전에 연결을 닫았다. MySQL은 실험용 트리거로 `fcm_acceptance_unknown_at` 기록을 거부했다. 이때 A의 JVM은 살아 있었고 해당 Kafka 그룹에 활성 멤버는 없었다.

| 확인 시각(KST) | 관측 시점 | MySQL | 누적 모의 수락 | Kafka 끝 / 커밋 |
|---|---|---|---:|---|
| 17:12:19 | A에서 상태 기록 실패 | `PENDING`, 시도 1건, 영수증 없음 | 1 | 끝 1, 그룹 조회에 커밋 행 없음 |
| 17:14:04 | A의 중지 완료 확인 후, B 기동 전 | `PENDING`, 시도 1건, 영수증 없음 | 1 | 별도 조회 안 함 |
| 17:14:45 · 17:14:54 | B가 같은 레코드를 읽고 대기 | `ACCEPTANCE_UNKNOWN` | 1 | 1 / 없음 |
| 17:15:03 | 확인된 영수증 등록 후 | `ACCEPTED`, 영수증 일치 | 1 | 1 / 1 |

A에는 발송 마커가 한 개 있었고 완성된 영수증 파일은 없었다. EC2 일반 중지 완료를 확인하고 트리거를 제거한 뒤 B를 시작했다. B는 공유 DB에 이미 남아 있던 [시도 기록](#발송을-허용하는-조건) 때문에 다시 보내지 않았다. 9.32초 간격의 두 관측에서 같은 소비자가 미확정 상태로 대기했다.

모의 서버가 보관한 알림 ID와 메시지 이름을 대조해 [영수증 등록 명령](#확인한-fcm-영수증으로-처리-재개)을 실행했다. 결과는 `RECORDED`였다. B를 재시작하지 않고 같은 소비자가 오프셋을 커밋했다. B가 만든 발송 마커는 0개였다. 전체 HTTP 호출과 수락은 각각 한 번이었고, 미수락과 중복 수락은 각각 0건이었다.

이번 검증은 A를 중지한 뒤 B를 순차 기동한 한 차례의 실험이다. B가 이미 실행 중일 때의 자동 인계 시간, 갑작스러운 전원 차단, 실제 FCM 수락과 기기 도착은 측정하지 않았다. 공급자 수락 근거 없이 시도 기록만으로 성공 처리할 수 없는 경우는 [HTTP 호출 전 종료 실험](#시도-기록-후-http-호출-전-강제-종료)에서 확인할 수 있다.

### 대기 중인 Worker의 자동 인계

2026-12-14에 Mac에서 같은 `8e67372` 실행 JAR로 두 Worker를 먼저 띄웠다. 모의 FCM이 수락한 직후 응답을 끊고, 미확정 건을 소유한 A가 종료될 때 이미 실행 중인 B가 언제 그 건을 처리하기 시작하는지 측정했다. [회차별 시각과 Kafka 그룹 관측값](experiments/prepared-fcm-local-standby-2026-12-14.json)

앞선 [서울 순차 기동 실험](#서울-ec2-두-대의-준비형-fcm-인계)에서는 MySQL이 상태 기록을 거부해 A의 Kafka 리스너가 호스트 중지 전에 그룹에서 빠졌다. 이번에는 A가 `ACCEPTANCE_UNKNOWN`을 저장하도록 허용했다. [영수증 대기 처리](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedFcmAcceptancePause.java)가 소비를 일시 정지한 동안에도 A가 파티션을 보유하고 있는지 확인했다. [Spring Kafka 3.3의 리스너 일시 정지](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html)

1. 회차마다 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11을 격리하고 API·Relay JVM과 Worker JVM 두 개를 실행했다. 발송 마커 폴더와 모의 FCM 수신 포트는 Worker마다 다르게 두었다. 외부 FCM은 호출하지 않았다.
2. Kafka 그룹 멤버 두 명, 파티션 한 개, 소유자 A를 확인하고 준비형 합성 알림 한 건을 시작했다. 모의 서버는 수락 기록을 저장한 뒤 HTTP 응답 없이 연결을 닫았다. A의 미확정 저장과 Kafka 미커밋, 두 멤버의 유지를 대조한 뒤 A 프로세스에 종료 신호를 보냈다.
3. B가 같은 레코드를 읽고 영수증 대기 로그를 남긴 시각과 [Kafka Admin](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/admin/Admin.html)이 B의 소유권을 처음 확인한 시각을 따로 기록했다. 그룹 조회와 다음 조회 사이에는 100ms를 기다렸다. 아래 시간은 모두 A에 신호를 보낸 시점부터 계산했다.

| 종료 방식 | Kafka에서 첫 그룹 변경 관측 | B의 영수증 대기 로그 | B 단독 소유 첫 관측 | B의 HTTP 호출 |
|---|---:|---:|---:|---:|
| 정상 종료 `SIGTERM` | 0.067초 | 1.157초 | 1.334초 | 0회 |
| 강제 종료 `SIGKILL` | 43.155초 | 43.204초 | 43.347초 | 0회 |

강제 종료 후에도 42.935초에 수집한 표본까지 A가 소유자로 남아 있었다. Kafka 클라이언트 3.9.2의 기본값은 `classic` 그룹 프로토콜, 하트비트 간격 3초, 세션 제한 45초다. 장애 감지는 마지막 하트비트를 기준으로 하므로 종료 신호부터의 대기 시간은 달라질 수 있다. 실제 마지막 하트비트 시각은 수집하지 않았다. [Kafka 3.9 소비자 설정](https://kafka.apache.org/39/configuration/consumer-configs/#session.timeout.ms)

두 회차 모두 B가 인계한 뒤 6초 이상 기다려도 Kafka 끝 오프셋 1, 커밋 없음, 모의 수락 한 건이 유지됐다. [확인된 영수증을 등록](#확인한-fcm-영수증으로-처리-재개)하자 동일한 B 멤버가 `ACCEPTED`를 확인한 뒤 오프셋 1을 커밋했다. 등록 명령 시작부터 커밋 관측까지 각각 1.485초와 1.450초가 걸렸다. 회차별 시도 한 건, HTTP 호출 한 번, 수락 한 건, 누락과 중복 수락 0건을 확인했다. 각 조건을 한 번씩 실행한 로컬 관측값이며 실제 단말 도착 시간은 측정하지 않았다.

### 서울 EC2 대기 Worker의 자동 인계

2026-12-14에 서울 EC2 두 대에서 Worker를 동시에 실행했다. 담당 서버 A를 일반 중지하자 대기 중이던 B가 약 44초 뒤 같은 미확정 알림을 읽었다. B는 영수증을 확인할 때까지 다시 보내거나 Kafka 오프셋을 커밋하지 않았다. [실행 조건과 시각별 관측값](experiments/prepared-fcm-seoul-standby-2026-12-14.json)

1. A(`m7i-flex.large`)와 B(`t3.small`)에서 [로컬 비교](#대기-중인-worker의-자동-인계)와 같은 `8e67372` JAR의 SHA-256을 확인하고 Java 21로 실행했다. 두 Worker의 발송 기록 경로는 분리했다. Mac에서 API·Relay, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11과 모의 FCM을 실행했다. SSH 터널로 연결하고 모의 FCM 포트를 나눠 Worker별 호출을 셌다.
2. Kafka 그룹에 두 멤버가 참여하고 A가 유일한 파티션을 소유한 상태에서 준비형 합성 알림 한 건을 시작했다. 모의 FCM은 영수증을 디스크에 동기화한 직후 응답 없이 연결을 닫았다. [순차 기동 실험](#서울-ec2-두-대의-준비형-fcm-인계)에서 리스너를 중단시킨 MySQL 쓰기 거부는 이번에 주입하지 않았다.
3. A가 미확정 상태를 저장하고 파티션을 유지한 것을 확인한 뒤 EC2 콘솔에서 일반 중지를 요청했다. Mac의 Kafka Admin으로 그룹·끝 오프셋·커밋 오프셋을 조회하고 다음 조회까지 100ms씩 기다렸다. 로그와 조회 결과는 Mac에 도착한 시각으로 비교했다.

| 시각(KST) | 관측 내용 | Kafka 끝 / 커밋 |
|---|---|---|
| 18:12:42.633 | A 소유, B 대기. MySQL `ACCEPTANCE_UNKNOWN`, 모의 수락 1건 | 1 / 없음 |
| 18:13:14.579~14.923 | A 중지 버튼 조작 시작과 반환 | 1 / 없음 |
| 18:13:15.347 · 18:13:29.689 | A의 SSH 연결 종료, 이후 콘솔에서 중지 완료 확인 | 1 / 없음 |
| 18:13:58.329 → 18:13:58.552 | A 소유 마지막 표본 → B 단독 소유 첫 표본 | 1 / 없음 |
| 18:13:58.655 · 18:14:05.040 | B의 영수증 대기 로그 수신, 6.385초 뒤에도 미확정 유지 | 1 / 없음 |
| 18:14:05.616 | 모의 수락 기록을 대조하고 [영수증 등록](#확인한-fcm-영수증으로-처리-재개) 명령이 `RECORDED` 반환 | 1 / 없음 |
| 18:14:07.777 · 18:14:10.979 | 첫 커밋 관측, 이후 MySQL `ACCEPTED`와 영수증 일치 재확인 | 1 / 1 |

중지 버튼 조작 전후를 기준으로 B의 대기 로그 수신까지 43.732~44.076초가 걸렸다. A의 SSH 연결이 끊긴 뒤에도 42.982초 시점의 표본에는 A가 소유자로 남아 있었다. B의 소유를 처음 관측한 시점은 연결 종료 후 43.205초, 대기 로그를 받은 시점은 43.308초였다. 콘솔 조작 시각과 표본 수신 시각에는 요청 처리와 관측 지연이 포함된다.

로컬에서 JVM에 `SIGTERM`을 보냈을 때는 1.157초, `SIGKILL` 때는 43.204초였다. 이번 EC2 결과는 [Kafka 3.9의 기본 세션 제한 45초](https://kafka.apache.org/39/configuration/consumer-configs/#session.timeout.ms)를 기다렸을 가능성과 부합한다. 마지막 하트비트와 `LeaveGroup` 수신 여부를 기록하지 않아 원인을 확정할 수 없다. 계획된 중지에서는 Worker를 먼저 정상 종료하고 B의 파티션 소유를 확인한 뒤 서버를 중지하는 순서를 비교할 수 있다.

중지 전 확인부터 최종 검증까지 Kafka 표본 416개에서 B의 멤버 ID는 같았다. 영수증 등록 명령 시작부터 커밋 첫 관측까지 2.734초가 걸렸다. DB 시도 한 건, HTTP 호출 A 1회·B 0회, 모의 수락 한 건, 누락·중복 수락 각 0건이었다. 이번 한 회차는 Worker 호스트 중지와 인계만 검증했다. 공유 서비스 장애, 실제 FCM 수락과 단말 수신은 범위에 포함하지 않았다.

### 로컬 Kafka 세션 제한과 자동 인계

2026-12-14에 담당 Worker JVM을 강제 종료한 뒤 대기 Worker가 같은 미확정 알림을 10초 안에 읽는지 비교했다. [테스트 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 관측값](experiments/prepared-fcm-local-session-2026-12-14.json)

```sh
./gradlew --offline --no-daemon --console=plain preparedFcmStandbyTrial --fail-fast
```

Java 21과 Docker가 필요하다. 오프라인 실행에는 Gradle 의존성과 컨테이너 이미지가 미리 준비돼 있어야 한다. 이 작업은 기본 `test`와 분리해 실행할 때마다 새로 측정한다. 실행 후 `build/test-results/preparedFcmStandbyTrial/TEST-*.xml`의 `FCM_STANDBY` 행에서 밀리초 단위 결과를 확인한다.

- `8e67372` 사본에 이 실험용 Gradle 작업과 테스트만 적용했다. 회차별로 MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11을 새로 기동했다. API와 Relay가 한 프로세스에 있고 별도 JVM 두 개가 같은 준비형 FCM 그룹에 참여했다. 파티션은 한 개이며 발송 마커와 영수증 디렉터리는 Worker마다 분리했다.
- 두 Worker의 [Spring Boot 소비자 속성](https://docs.spring.io/spring-boot/3.5/reference/messaging/kafka.html)에만 설정을 전달했다. `classic` 프로토콜과 하트비트 3초를 유지하고 `session.timeout.ms`만 45,000에서 9,000으로 줄였다. 9초는 [Kafka 3.9의 하트비트 간격 권장 비율](https://kafka.apache.org/39/configuration/consumer-configs/#heartbeat.interval.ms)을 지키면서 [브로커 기본 최솟값 6초](https://kafka.apache.org/40/configuration/broker-configs/#group.min.session.timeout.ms)를 넘는다. 두 JVM의 실제 소비자 설정 로그도 검사했다.
- 기동과 초기 할당이 끝난 뒤 대상이 한 명인 합성 캠페인 30개를 순차 처리했다. 매번 커밋을 확인하고 1초씩 기다렸다. Kafka Admin으로 두 멤버와 소유권을 대조하고 [Spring Kafka 할당 로그](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/rebalance-listeners.html)로 조회 사이의 재할당도 확인했다.
- 31번째 요청에서 모의 FCM이 영수증을 디스크에 동기화한 직후 응답 없이 연결을 닫았다. `ACCEPTANCE_UNKNOWN` 상태로 10초간 담당자가 유지되는지 확인한 뒤 그 JVM에만 `destroyForcibly()`를 호출했다. 이때부터 대기 Worker의 영수증 대기 로그를 20ms 간격으로 확인할 때까지를 인계 시간으로 쟀다.
- 인계 후 6초 이상 커밋 오프셋 30을 확인하고 모의 서버의 영수증으로 [등록 명령](#확인한-fcm-영수증으로-처리-재개)을 실행했다. 명령 시작부터 오프셋 31을 관측할 때까지는 별도로 측정했다. 이후 같은 Worker가 새 한 건을 발송하고 오프셋 32까지 커밋하는지, 전체 알림별 시도 수와 DB·모의 서버 영수증이 일치하는지 검사했다.

| 세션 제한 | 정상 30건 구간 | 강제 종료 → 대기 로그 | 등록 명령 → 커밋 31 | 종료 전 추가 재할당 |
|---|---:|---:|---:|---:|
| 45초 대조군 | 41.379초 | 45.989초 | 1.107초 | 0회 |
| 9초 1회차 | 41.107초 | 7.227초 | 2.089초 | 0회 |
| 9초 2회차 | 41.172초 | 7.243초 | 2.011초 | 0회 |
| 9초 3회차 | 40.954초 | 7.548초 | 1.911초 | 0회 |

9초 설정에서 인계 시간 중앙값은 7.243초로, 대조군 한 번보다 84.3% 짧았다. 세 번 모두 10초 이내였다. 대기 Worker가 알림을 인계받은 뒤에도 수락 근거가 필요했다. 네 회차 모두 영수증 등록 전에는 오프셋 30에서 멈췄고, 등록 후에는 같은 멤버가 31을 커밋했다. 후속 알림까지 총 128건의 HTTP 호출과 고유 수락이 각각 128건이었고 모든 DB 영수증이 일치했다. 재발송·누락·중복 수락은 각 0건이었다.

세션 제한은 마지막 하트비트를 기준으로 동작한다. 종료 시점과 하트비트가 얼마나 떨어져 있었는지, 재할당과 처리에 얼마나 걸렸는지에 따라 인계 시간은 달라진다. 이번 실험에서 10초 기준은 **장애 후 같은 레코드를 다시 읽는 시간**에만 적용했다. 수락 증거를 확보할 때까지의 대기나 실제 단말 수신 시간은 포함하지 않았다.

세션이 짧으면 일시적인 네트워크 지연이나 JVM 정지가 재할당으로 이어질 수 있다. 짧은 정상 구간에서만 확인했고, 과부하·장시간 JVM 정지·서울 EC2에서의 9초 설정은 검증하지 않았다. 앱 기본값은 유지했다.

### 로컬 Worker 일시 정지와 복귀

2026-12-14에 [세션 제한 비교](#로컬-kafka-세션-제한과-자동-인계)와 같은 조건에서 Kafka 세션을 9초, 하트비트를 3초로 고정했다. Worker 두 개가 한 파티션을 공유할 때 담당 JVM이 멈췄다가 돌아오면 누가 다음 알림을 발송하는지 확인했다. [실험 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 관측값](experiments/prepared-fcm-local-pause-2026-12-14.json)

```sh
./gradlew --offline --no-daemon --console=plain preparedFcmPauseTrial --fail-fast
```

Java 21, 로컬 Docker, 오프라인 의존성과 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. macOS에서 검증했다. 이 작업은 기본 `test`와 분리했다. `build/test-results/preparedFcmPauseTrial/TEST-*.xml`의 `FCM_PAUSE` 행에 측정값을 남긴다.

1. 회차마다 MySQL·Kafka·Redis를 새로 띄우고 Worker별 발송 마커와 영수증 경로를 분리했다. 정상 30건을 처리하고 31번째는 모의 FCM이 영수증을 디스크에 동기화한 뒤 응답을 끊었다. `ACCEPTANCE_UNKNOWN`으로 10초간 기다리는 동안 두 멤버와 파티션 소유권이 유지되는지 확인했다.
2. [Spring Kafka의 리스너 일시 정지](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html) 중에도 소비자는 계속 `poll()`한다. 이번에는 하트비트까지 멈추도록 해당 알림을 보낸 테스트용 자식 JVM에만 `SIGSTOP`을 보냈다. OS 정지 상태를 확인하고 `finally`에서 `SIGCONT`로 재개했다. 대기 Worker의 영수증 대기 로그를 20ms마다 확인했다.
3. 복귀 후 Kafka Admin으로 멤버 두 명과 소유권을 확인했다. 영수증 등록 전 최소 6초 동안 오프셋 30을 유지하는지, 등록 후 31을 커밋하는지 확인했다. 32번째 알림의 발송 마커가 최종 소유자에게만 생겼는지와 32건의 시도 수·영수증을 전수 대조했다.

| 요청한 정지 | 정지·재개 명령 간격 | 정지 요청 → 대기 Worker의 첫 읽기 | 재개 요청 → 두 멤버 안정 확인 | 복귀 후 후속 발송 | 영수증 등록 → 커밋 31 |
|---|---:|---:|---:|---|---:|
| 5초 | 5.032초 | 인계 없음 | 0.218초 | 기존 담당자 | 1.842초 |
| 12초 | 12.035초 | 10.694초 | 1.602초 | 대기 Worker | 2.100초 |
| 12초 | 12.023초 | 7.440초 | 1.511초 | 대기 Worker | 1.958초 |
| 5초 | 5.033초 | 인계 없음 | 0.250초 | 기존 담당자 | 1.859초 |

5초 정지 두 번은 멤버 ID와 파티션 소유자가 그대로였고 추가 할당이 없었다. 12초 정지 두 번은 대기 Worker가 단독 멤버로 같은 알림을 읽었다. 기존 담당자는 새 멤버 ID로 돌아왔고, 재합류 후에도 두 번 모두 대기 Worker가 파티션을 맡았다. 정지 직전 대비 할당 콜백은 대기 Worker에서 두 번, 복귀한 Worker에서 한 번 늘었다. 다른 실행에서는 재합류 후 소유자가 달라질 수 있다.

네 회차 총 128건은 HTTP 호출 128회, 고유 모의 수락 128건, 알림별 DB 시도 한 건으로 끝났다. 각 DB 영수증의 알림 ID와 공급자 메시지 이름이 모의 서버 기록과 일치했다. 미확정 건의 재발송, 누락, 중복 수락과 영수증 등록 전 조기 커밋은 관측되지 않았다.

**12초 정지 중 10초 이내 인계는 1/2회였다.** 이번 테스트의 통과 조건은 소유권과 정합성이다. 시간은 별도 평가했다. [Kafka의 세션 제한](https://kafka.apache.org/39/configuration/consumer-configs/#session.timeout.ms)은 브로커가 마지막 하트비트를 받은 시점부터 적용된다. 이후 [Kafka 3.9.2 클라이언트가 하트비트 응답으로 재조정을 감지하고 그룹에 다시 참여](https://github.com/apache/kafka/blob/3.9.2/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1134-L1158)하는 과정, 할당과 미확정 건 조회까지 인계 시간에 포함될 수 있다. 마지막 하트비트와 실제 세션 만료 시각은 수집하지 않아 두 회차의 시간 차이를 특정 구간에 귀속할 수 없다.

이 결과는 로컬 JVM 전체를 잠시 멈춘 실험이다. 실제 네트워크 단절·공유 DB 장애·장시간 부하·EC2·실제 FCM 수신은 검증 범위에 포함하지 않았다. 앱 기본 설정은 유지했다.

### 로컬 Kafka 하트비트 간격과 인계 시간

2026-12-14에 [일시 정지 실험](#로컬-worker-일시-정지와-복귀)에서 10초 넘게 걸렸던 인계가 하트비트 간격을 줄이면 더 일정해지는지 확인했다. [실험 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 측정값](experiments/prepared-fcm-local-heartbeat-2026-12-14.json)

```sh
./gradlew --offline --no-daemon --console=plain preparedFcmHeartbeatTrial
```

- `8e67372` 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. 앞선 실험과 같은 macOS·Java 21·Docker 환경에서 매회 새 MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11을 사용했다. `/bin/ps`와 `/bin/kill`이 필요하다. 기본 `test`에서는 이 실험을 실행하지 않는다.
- 두 Worker의 소비자 로그에서 `classic`, 세션 9초와 해당 회차의 하트비트 설정을 확인했다. [Kafka 3.9 설정](https://kafka.apache.org/39/configuration/consumer-configs/#heartbeat.interval.ms)에 따라 `heartbeat.interval.ms`를 3,000 또는 1,000으로 전달했다. 하트비트는 두 Worker 모두 같은 간격을 사용했다. 앱 기본값은 유지했다.
- 각 회차에 정상 30건을 보냈다. 31번째는 모의 FCM이 영수증을 디스크에 동기화한 뒤 응답을 끊었다. 미확정 상태를 10초간 확인하고 담당 JVM만 멈췄다가 재개했다. 영수증 등록 후 같은 그룹이 32번째 알림까지 처리하는지 확인했다.
- 5초 정지는 3초 → 1초 순서로 먼저 실행하고 마지막에 역순으로 반복했다. 중간의 12초 정지 여덟 번은 3초 → 1초 → 1초 → 3초, 이어서 1초 → 3초 → 3초 → 1초 순서였다. 지난 실험 결과는 이번 집계에서 제외했다.

인계 시간은 정지 명령을 호출한 시점부터 대기 Worker가 미확정 알림을 읽고 영수증 대기 로그를 남긴 것을 관측할 때까지다. 대기 Worker의 [파티션 할당 로그](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/rebalance-listeners.html)와 영수증 대기 로그를 약 20ms마다 같은 파일에서 확인했다. 두 로그가 한 표본에서 처음 보이면 두 시각의 차이는 0ms로 기록한다. `build/test-results/preparedFcmHeartbeatTrial/TEST-*.xml`의 `FCM_PAUSE` 행에서 각 회차를 확인할 수 있다.

| 하트비트 | 12초 정지 중 10초 이내 인계 | 최단~최장 | 중앙값 | 최장과 최단 차이 | 표본 표준편차 | 5초 정지 중 재할당 |
|---|---:|---:|---:|---:|---:|---:|
| 3초 | 2/4회 | 7.735초~10.868초 | 9.261초 | 3.133초 | 1.727초 | 0/2회 |
| 1초 | 4/4회 | 8.662초~9.514초 | 8.891초 | 0.852초 | 0.374초 | 0/2회 |

12초 정지 여덟 회의 관측 순서다. 할당과 첫 읽기는 같은 정지 명령 시점부터, 복귀 확인은 재개 명령부터 멤버 두 명이 안정된 것을 조회할 때까지다.

| 회차 | 하트비트 | 할당 로그 | 할당 → 첫 읽기 | 첫 읽기 | 복귀 확인 | 32번째 발송 |
|---:|---:|---:|---:|---:|---:|---|
| 3 | 3초 | 10.608초 | 74ms | 10.682초 | 1.648초 | 대기 Worker |
| 4 | 1초 | 8.755초 | 42ms | 8.797초 | 0.864초 | 기존 담당자 |
| 5 | 1초 | 8.960초 | 24ms | 8.984초 | 1.095초 | 기존 담당자 |
| 6 | 3초 | 7.789초 | 51ms | 7.840초 | 1.855초 | 대기 Worker |
| 7 | 1초 | 9.466초 | 48ms | 9.514초 | 0.465초 | 기존 담당자 |
| 8 | 3초 | 10.823초 | 45ms | 10.868초 | 1.924초 | 대기 Worker |
| 9 | 3초 | 7.687초 | 48ms | 7.735초 | 1.737초 | 대기 Worker |
| 10 | 1초 | 8.617초 | 45ms | 8.662초 | 0.634초 | 대기 Worker |

**이번 표본에서 1초 간격의 가장 큰 이점은 인계 시간의 편차가 작아진 점이다.** 최장 시간은 1.354초 줄었고, 최단 시간은 0.927초 늘었다. 3초 간격에서 10초를 넘긴 두 번은 할당 로그가 이미 10.608초와 10.823초에 관측됐다. 여덟 회차에서 할당 로그 이후 첫 읽기까지는 24~74ms였다. 시간 차이는 대부분 할당 로그가 나오기 전에 발생했다. 브로커가 마지막 하트비트를 받은 시각과 세션 만료 시각을 개별 측정하지 않아 이 구간을 더 세분할 수 없다.

5초 정지 네 번 모두 기존 멤버와 소유자가 유지됐다. 12초 정지 여덟 번은 대기 Worker가 같은 미확정 건을 읽었고, 기존 담당자가 복귀해 다시 소유권을 받은 경우도 세 번 있었다. 모든 회차에서 영수증 등록 전 오프셋 30, 등록 후 31, 후속 발송 후 32를 확인했다. 합성 알림 384건, HTTP 호출 384회, 고유 모의 수락 384건이었고 DB 시도는 알림당 한 건이었다. DB 영수증은 모두 일치했다. 재발송·누락·중복 수락·조기 커밋은 관측되지 않았다.

1초 간격의 최장 시간과 목표 사이에는 486ms가 남았다. 조건당 인계 표본이 네 개이고 로컬 단일 파티션에서 측정했다. 부하가 높거나 네트워크가 지연되는 상황에서도 10초를 지킬 수 있는지는 확인하지 않았다. 1초 간격은 다음 실험에 사용할 후보이며 기본 설정은 변경하지 않았다.

### 로컬 캠페인 조회 부하와 Kafka 인계 시간

2026-12-15에 [하트비트 실험](#로컬-kafka-하트비트-간격과-인계-시간) 중 세션 9초·하트비트 1초인 여섯 회차를 기준으로 삼았다. 이번에는 같은 순서로 담당 Worker를 5초, 12초 네 번, 5초 멈추면서 대기 Worker에 캠페인 조회 부하를 더했다. [인계 검증](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [조회 부하 생성](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyCampaignReadLoad.java) · [회차별 관측값](experiments/prepared-fcm-local-load-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmLoadTrial --fail-fast
```

- 로컬 macOS에서 `8e67372` 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. 매회 독립된 MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11과 마커를 공유하지 않는 두 Worker JVM을 사용했다. Java 21, Docker, 오프라인 의존성과 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. 기본 `test`에는 포함하지 않았다.
- 두 소비자의 로그에서 [Kafka 3.9](https://kafka.apache.org/39/configuration/consumer-configs/#heartbeat.interval.ms)의 `classic` 프로토콜과 세션 9초·하트비트 1초를 확인했다. 정상 30건 중 첫 건의 커밋 직후 발송 마커가 없는 대기 Worker를 찾았다. 이 JVM에 클라이언트 8개가 첫 캠페인의 `GET /campaigns/{id}`를 연속으로 요청했다. [조회 경로](../src/main/java/dev/jinhyeon/notificationlab/campaign/CampaignStore.java)는 공유 MySQL에서 기본 키로 한 행을 읽는다. 요청마다 3초 제한을 두고 HTTP 200과 캠페인 ID를 확인했다. 클라이언트별 상한은 25만 요청이다.
- 31번째 알림은 모의 FCM이 영수증을 동기화한 직후 응답을 끊었다. [Spring Kafka 3.3.16의 리스너 일시 정지](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html) 중에도 소비자는 그룹을 유지할 수 있다. 미확정 상태에서 10초간 소유권을 확인한 뒤 담당 JVM에만 `SIGSTOP`을 보냈다. 조회는 기존 담당자 복귀와 영수증 등록, 32번째 발송을 확인할 때까지 계속했다.
- 인계 시간은 정지 명령부터 대기 Worker가 미확정 알림을 읽고 영수증 대기 로그를 남긴 것을 확인할 때까지다. [파티션 할당](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/rebalance-listeners.html)과 영수증 대기 로그를 같은 파일에서 약 20ms 간격으로 관측했다. 10초 목표는 정합성 통과 여부와 별도로 집계했다. 정지 중 조회 속도는 OS에서 정지를 확인한 직후부터 재개 전까지 성공한 조회 수를 해당 구간 길이로 나눴다. 원본은 `build/test-results/preparedFcmLoadTrial/TEST-*.xml`의 `FCM_PAUSE`와 `FCM_LOAD` 행이다.

| 회차 | 정지 | 정지 중 조회 | 조회/초 | 할당 로그 | 할당 → 첫 읽기 | 첫 읽기 | 복귀 후 후속 발송 |
|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | 5초 | 43,124건 | 8,618 | — | — | 인계 없음 | 기존 담당자 |
| 2 | 12초 | 93,928건 | 7,828 | 9.888초 | 47ms | 9.935초 | 대기 Worker |
| 3 | 12초 | 102,793건 | 8,563 | 9.300초 | 25ms | 9.325초 | 기존 담당자 |
| 4 | 12초 | 97,004건 | 8,075 | 9.329초 | 20ms | 9.349초 | 기존 담당자 |
| 5 | 12초 | 85,421건 | 7,114 | 8.429초 | 51ms | 8.480초 | 대기 Worker |
| 6 | 5초 | 42,699건 | 8,536 | — | — | 인계 없음 | 기존 담당자 |

| 세션 9초·하트비트 1초 | 12초 정지 중 10초 이내 인계 | 인계 중앙값 | 최장 인계 | 최장 인계와 목표 차이 | 할당 → 첫 읽기 |
|---|---:|---:|---:|---:|---:|
| [12월 14일 추가 조회 없음](experiments/prepared-fcm-local-heartbeat-2026-12-14.json) | 4/4회 | 8.891초 | 9.514초 | 486ms | 24~48ms |
| 12월 15일 동시 조회 8개 | 4/4회 | 9.337초 | 9.935초 | 65ms | 20~51ms |

**두 조건 모두 네 번씩 목표를 충족했지만 가장 느린 인계는 10초에 근접했다.** 이번 중앙값은 이전보다 446.5ms, 최장은 421ms 늘었다. 가장 느린 2회차에는 할당 로그를 관측할 때 이미 9.888초가 지났고 첫 읽기에 47ms가 더 걸렸다. 할당 후 구간의 중앙값은 43.5ms에서 36ms로 줄었다. 각 조건의 인계 표본이 네 개이고 측정 날짜가 다르다. 마지막 하트비트와 세션 만료 시각도 직접 측정하지 않아 조회 부하가 지연을 유발했다고 단정할 수 없다.

총 3,165,504건의 캠페인 조회가 성공했고 그중 464,969건이 담당 JVM 정지 중에 완료됐다. 정상 처리와 JVM 정지 전 영수증 대기 10초 동안 추가 할당은 없었다. 5초 정지 두 번은 기존 멤버와 소유권이 그대로였다. 12초 정지 네 번은 대기 Worker가 단독으로 미확정 건을 읽었다. 기존 담당자가 복귀한 뒤에는 두 번씩 나눠 후속 알림을 발송했다.

여섯 회차 모두 `ACCEPTANCE_UNKNOWN`과 커밋 오프셋 30을 복귀 후 최소 6초까지 유지했다. 모의 서버의 영수증을 등록한 뒤 `ACCEPTED`와 오프셋 31을 확인했고, 후속 발송 후에는 커밋 오프셋과 끝 오프셋이 모두 32였다. 합성 알림 192건, 모의 FCM 호출 192회, 고유 수락 192건으로 모든 DB 영수증이 일치했다. 알림별 선점 기록은 한 건이었고 재발송·누락·중복 수락·조기 커밋은 관측되지 않았다.

조회 부하는 로컬의 동일 캠페인 한 행을 반복해서 읽는 조건에 한정된다. 대량 발송 처리량, 실제 FCM·기기 도착, 네트워크 지연, EC2 환경은 이번 측정 범위에서 제외했다. 앱 기본값은 유지했다.

### 로컬 Kafka 통신 지연과 인계 시간

2026-12-15에 [캠페인 조회 부하 실험](#로컬-캠페인-조회-부하와-kafka-인계-시간)의 세션 9초·하트비트 1초와 동시 조회 8개를 유지했다. 이번에는 두 Worker의 Kafka 통신에만 왕복 지연을 추가하고 10초 안에 같은 미확정 알림을 읽을 수 있는지 확인했다. [테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [지연을 주는 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/WorkerKafkaLink.java) · [회차별 기록](experiments/prepared-fcm-local-kafka-delay-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmKafkaDelayTrial --fail-fast
```

- 로컬 macOS의 `8e67372` 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5와 로컬 Docker, 캐시된 의존성과 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. 각 회차는 새 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11, 별도 저장 경로를 쓰는 두 Worker JVM, 한 파티션을 썼다. 기본 `test`에서는 제외했다.
- [Testcontainers 1.21.4의 추가 리스너](https://java.testcontainers.org/modules/kafka/)를 사용했다. [브로커가 클라이언트에 알려 주는 주소](https://kafka.apache.org/40/configuration/broker-configs/#advertised.listeners)도 로컬 중계 주소와 일치하는지 검사했다. 두 Worker의 [Kafka 3.9.2 요청과 응답](https://kafka.apache.org/39/design/protocol/)에서 각각 완성된 프레임의 전달을 0ms 또는 50ms씩 늦췄다. API 발행과 오프셋 조회는 브로커에 직접 연결했다. MySQL·모의 FCM 통신에는 지연을 추가하지 않았다.
- 대조군은 같은 중계 경로로 새로 측정했다. 5초 정지를 편도 0 → 50ms 순서로 실행하고 마지막에 역순으로 반복했다. 중간의 12초 정지는 0 → 50 → 50 → 0ms, 이어서 50 → 0 → 0 → 50ms였다. 시작 전 중계 경로에서 `describeCluster`를 한 번 예열하고 5회 측정했다. 정상 처리부터 담당자 복귀 전까지 두 멤버의 하트비트가 같은 경로로 전달되는지 확인했다.
- 매회 30건을 정상 발송했고, 첫 건 커밋 후부터 대기 Worker에서 캠페인 조회를 계속했다. 31번째는 모의 FCM이 영수증을 동기화한 직후 응답을 끊었다. `ACCEPTANCE_UNKNOWN` 상태에서 10초간 멤버와 커밋 오프셋을 확인한 뒤 담당 JVM을 정지했다. 10초 인계 목표는 정합성 검증과 별도로 집계했다.

**시간을 읽는 방법**

정지 명령을 호출한 시각을 기준으로, 대기 Worker의 첫 `JoinGroup` 요청을 브로커 쪽으로 전달한 시각과 파티션 할당·영수증 대기 로그를 관측한 시각을 기록했다. 첫 읽기는 영수증 대기 로그를 처음 확인한 시점이다. 로그를 약 20ms 간격으로 확인하므로 짧은 구간의 차이에 주의해야 한다. 하트비트와 `JoinGroup`은 중계 프로그램이 브로커 쪽 소켓에 쓴 시점이며, [브로커의 실제 세션 만료 시각](https://kafka.apache.org/39/configuration/consumer-configs/#session.timeout.ms)은 측정하지 않았다. `build/test-results/preparedFcmKafkaDelayTrial/TEST-*.xml`의 `FCM_LINK`, `FCM_PAUSE`, `FCM_LOAD` 행에서 대조할 수 있다.

| 왕복 추가 지연 | 5초 정지 시 재할당 | 12초 정지 시 10초 이내 인계 | 인계 중앙값 | 최장 인계 | 할당 → 첫 읽기 중앙값 |
|---|---:|---:|---:|---:|---:|
| 0ms | 0/2회 | 4/4회 | 8.801초 | 9.009초 | 23.5ms |
| 100ms | 0/2회 | 3/4회 | 9.6395초 | 10.110초 | 235ms |

| 회차 | 왕복 추가 지연 | 정지 중 조회/초 | 마지막 하트비트 → 정지 | 정지 → 재참여 요청 | 요청 → 할당 | 할당 → 첫 읽기 | 정지 → 첫 읽기 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 0ms | 8,896 | 385ms | 8.639초 | 40ms | 20ms | 8.699초 |
| 4 | 100ms | 8,696 | 878ms | 8.957초 | 290ms | 221ms | 9.468초 |
| 5 | 100ms | 8,863 | 433ms | 9.578초 | 291ms | 241ms | 10.110초 |
| 6 | 0ms | 8,408 | 70ms | 8.944초 | 24ms | 41ms | 9.009초 |
| 7 | 100ms | 8,850 | 740ms | 9.194초 | 388ms | 229ms | 9.811초 |
| 8 | 0ms | 8,149 | 647ms | 8.378초 | 42ms | 22ms | 8.442초 |
| 9 | 0ms | 8,773 | 190ms | 8.831초 | 47ms | 25ms | 8.903초 |
| 10 | 100ms | 8,672 | 747ms | 8.382초 | 292ms | 244ms | 8.918초 |

**왕복 100ms를 추가한 네 번 중 한 번은 10초 기준을 110ms 넘겼다.** 12초 정지 때 인계 중앙값은 대조군 8.801초에서 지연 조건 9.6395초로 838.5ms 늘었다. 5초 정지 네 번과 정상 처리 중에는 불필요한 재할당이 없었다. 시작 전 Kafka 조회의 회차별 중앙값은 대조군 0.830~3.727ms, 지연 조건 107.919~117.310ms였다.

- 대기 Worker가 재참여를 요청한 뒤 첫 읽기까지 대조군은 60~72ms, 지연 조건은 511~617ms가 걸렸다. 지연 조건에서 재참여 요청부터 파티션 할당까지 290~388ms, 할당 후 첫 읽기까지 221~244ms로 두 구간 모두 길어졌다.
- 가장 느린 5회차는 정지 433ms 전에 마지막 하트비트를 전달했다. 정지 후 9.578초에 재참여 요청을 전달했고 할당에 291ms, 첫 읽기에 241ms가 더 걸렸다. 같은 지연을 준 10회차는 재참여 요청이 8.382초에 관측됐고 이후 536ms가 걸려 8.918초에 인계했다. 두 회차의 차이는 대부분 재참여 요청 전에 생겼다. 마지막 하트비트부터 재참여 요청까지 지연 조건에서 9.129~10.011초가 걸렸다. 이 안에서 실제 세션 만료와 대기 Worker가 이를 감지한 시점은 분리할 수 없다.
- 전체 캠페인 조회 6,840,407건 중 1,004,849건이 담당 JVM 정지 중 완료됐다. 12초 정지 여덟 번 모두 대기 Worker가 단독으로 같은 미확정 알림을 읽었고 복귀 후 최소 6초까지 오프셋 30을 유지했다. 모의 영수증 등록 후 `ACCEPTED`와 커밋 31을 확인했고 후속 발송 후에는 커밋과 끝 오프셋이 모두 32였다. 합성 알림 384건에 모의 FCM 호출과 고유 수락은 각각 384건이었다. DB 선점은 알림당 한 건이고 모든 영수증이 일치했다. 누락·재발송·중복 수락·조기 커밋은 관측되지 않았다.

조건당 인계 표본은 네 개다. 같은 로컬 장치의 단일 파티션에서 일정한 프레임 전달 지연을 줬다. 패킷 손실·가변 지연·EC2·실제 FCM 수신은 검증하지 않았다. 10초 기준은 미확정 알림을 다시 읽을 때까지다. 이후 영수증을 확보하고 발송을 재개하는 데 걸리는 시간은 별도다. 앱 기본값은 유지했다.

### 로컬 Kafka 왕복 지연에서 세션 9초와 8초 비교

[이전 실험](#로컬-kafka-통신-지연과-인계-시간)에서 Kafka 통신에 왕복 100ms를 추가했을 때 한 번의 인계에 10.110초가 걸렸다. 2026-12-15에 같은 지연과 조회 부하를 유지하고 두 Worker의 `session.timeout.ms`만 9,000과 8,000으로 바꿔 비교했다. 12초 정지 시에는 10초 안에 미확정 알림을 읽는지, 5초 정지 시에는 기존 담당자가 그대로 유지되는지 확인했다. [테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 측정값](experiments/prepared-fcm-local-session-delay-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmSessionDelayTrial --fail-fast
```

- 로컬 macOS에서 `8e67372` 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5·Docker와 캐시된 의존성 및 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. 매회 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11을 새로 띄웠다. 두 Worker는 한 파티션을 공유하고 마커와 영수증 경로는 분리했다. 기본 `test`에서 이 실험은 제외했다.
- 두 Worker 로그에서 [Kafka 3.9.2 소비자 설정](https://kafka.apache.org/39/configuration/consumer-configs/#session.timeout.ms)의 `classic` 프로토콜, 하트비트 1초와 회차별 세션 값을 확인했다. [브로커의 세션 하한](https://kafka.apache.org/40/configuration/broker-configs/#group.min.session.timeout.ms)은 변경하지 않았다. [Kafka 중계 경로](../src/test/java/dev/jinhyeon/notificationlab/provider/WorkerKafkaLink.java)에서 각 요청과 응답에 편도 50ms씩 추가했고, [동시 조회 8개](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyCampaignReadLoad.java)는 첫 알림 커밋 직후부터 대기 Worker에서 처리했다.
- 기존 9초 조건도 새로 측정했다. 5초 정지는 세션 9초 → 8초로 먼저 실행하고 마지막에 역순으로 반복했다. 사이에 12초 정지를 세션 9 → 8 → 8 → 9초, 이어서 8 → 9 → 9 → 8초 순서로 실행했다. 기존 실험 결과는 이번 통계에서 제외했다.
- 정상 발송 30건 뒤 31번째 모의 수락의 응답을 끊었다. [리스너 일시 정지](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html) 상태로 10초 동안 두 멤버와 소유권이 유지되는지 확인하고 담당 JVM만 멈췄다. 인계 시간은 정지 명령부터 대기 Worker가 미확정 알림을 읽고 영수증 대기 로그를 남긴 것을 관측할 때까지다. 약 20ms마다 로그를 확인했다. 10초 목표와 정합성 통과 여부는 별도로 집계했다.

| 세션 | 5초 정지 시 재할당 | 12초 정지 시 10초 이내 인계 | 인계 중앙값 | 최장 인계 | 10초 기준 여유 |
|---|---:|---:|---:|---:|---:|
| 9초 | 0/2회 | 1/4회 | 10.188초 | 10.255초 | -255ms |
| 8초 | 0/2회 | 4/4회 | 9.1895초 | 9.421초 | +579ms |

12초 정지 여덟 번의 관측 순서다. 하트비트와 재참여 요청은 중계 프로그램이 브로커 쪽에 전달한 시각을 기준으로 했다. 조회 속도는 담당 JVM이 멈춘 동안 대기 Worker에서 처리한 캠페인 조회 건수로 계산했다.

| 회차 | 세션 | 조회/초 | 마지막 하트비트 → 정지 | 정지 → 재참여 요청 | 요청 → 할당 | 할당 → 첫 읽기 | 정지 → 첫 읽기 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 9초 | 8,271 | 370ms | 9.663초 | 277ms | 233ms | 10.173초 |
| 4 | 8초 | 8,099 | 54ms | 8.880초 | 290ms | 251ms | 9.421초 |
| 5 | 8초 | 8,281 | 85ms | 8.719초 | 284ms | 249ms | 9.252초 |
| 6 | 9초 | 7,874 | 530ms | 9.322초 | 294ms | 245ms | 9.861초 |
| 7 | 8초 | 7,992 | 167ms | 8.584초 | 269ms | 274ms | 9.127초 |
| 8 | 9초 | 8,117 | 135ms | 9.746초 | 276ms | 233ms | 10.255초 |
| 9 | 9초 | 7,154 | 467ms | 9.361초 | 381ms | 461ms | 10.203초 |
| 10 | 8초 | 7,028 | 412ms | 8.395초 | 399ms | 233ms | 9.027초 |

**세션을 8초로 줄였을 때 네 번 모두 10초 안에 인계했다.** 인계 중앙값은 998.5ms 줄었다. 가장 느린 4회차에는 정지 후 재참여 요청까지 8.880초, 할당까지 290ms, 첫 읽기까지 251ms가 걸렸다. 목표까지 남은 시간은 579ms였다.

- **시간이 줄어든 구간**은 대기 Worker가 그룹에 재참여를 요청하기 전이었다. 정지부터 재참여 요청까지 중앙값이 9.512초에서 8.6515초로 줄었다. 마지막 하트비트부터 재참여 요청까지도 중앙값이 9.8665초에서 8.8055초로 줄었다. 재참여 요청 이후 첫 읽기까지 중앙값은 각각 524.5ms와 542ms였다. 각 구간의 중앙값은 따로 계산했다. 브로커 내부에서 세션이 실제로 만료된 시각은 측정하지 않았다.
- 시작 전 중계 경로에서 `describeCluster`를 다섯 번 호출한 회차별 중앙값은 9초 조건 105.533~112.820ms, 8초 조건 104.321~117.358ms였다. 두 멤버의 하트비트가 중계 경로를 지나는지 매회 확인했다. 캠페인 조회 6,493,357건 중 912,652건이 담당 JVM 정지 중 완료됐다.
- 정상 처리와 정지 전 영수증 대기 중 추가 할당이 없었다. 5초 정지 네 번 모두 기존 멤버와 담당자가 유지됐다. 12초 정지 여덟 번은 대기 Worker가 단독으로 미확정 알림을 읽었다. 복귀 후 최소 6초간 커밋 오프셋 30을 유지했고, 모의 영수증 등록 후 `ACCEPTED`와 커밋 31, 후속 발송 후 커밋과 끝 오프셋 32를 확인했다. 합성 알림 384건의 DB 선점 기록은 각각 한 건이었다. 모의 FCM 호출과 고유 수락은 각각 384건이고 DB 영수증과 일치했다. 누락·재발송·중복 수락·조기 커밋은 관측되지 않았다.

직전 실험에서 같은 9초 세션과 왕복 100ms 추가 지연을 썼을 때 10초 이내 인계는 3/4회였고 이번에는 1/4회였다. 조건별 인계 표본이 네 개라 8초의 4/4회도 보장으로 해석할 수 없다. 인계 후 영수증을 확보하는 시간과 단말 수신 시간은 10초 기준에 포함하지 않는다. 앱 기본값은 유지했다. 다음 검증 후보는 세션 만료에 더 가까운 6~7초 일시 정지에서 불필요한 재할당이 생기는지 확인하는 것이다.

로컬 JUnit 결과는 `build/test-results/preparedFcmSessionDelayTrial/TEST-*.xml`에서 `FCM_LINK`, `FCM_PAUSE`, `FCM_LOAD` 행을 회차 순서대로 대조한다.

### 로컬 세션 8초에서 Worker 6초와 7초 정지

[직전 세션 비교](#로컬-kafka-왕복-지연에서-세션-9초와-8초-비교)에서 8초 세션은 12초 정지 시 네 번 모두 10초 이내에 인계했다. 2026-12-15에 같은 부하와 통신 지연을 유지하고 담당 Worker가 6초 또는 7초 뒤에 돌아오면 파티션이 재할당되는지 확인했다. [실험 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [하트비트 계측](../src/test/java/dev/jinhyeon/notificationlab/provider/WorkerKafkaLink.java) · [회차별 기록](experiments/prepared-fcm-local-short-pause-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmShortPauseTrial --fail-fast
```

현재 명령은 두 실험 메서드를 모두 실행한다. 먼저 12회를 실행한 뒤 네 회차를 추가했다. 뒤의 네 회차는 `--tests '*PreparedFcmCampaignIntegrationTest.nearExpiryPausePreservesUnknownAcceptance'`로 지정해 새로 실행했다.

- 로컬 macOS에서 `8e67372` 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5·Docker와 오프라인 의존성 및 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. 매회 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11과 마커를 공유하지 않는 두 Worker JVM을 새로 띄웠다. 한 파티션을 사용했고 기본 `test`에서 제외했다.
- 두 Worker의 [Kafka 3.9.2 소비자](https://kafka.apache.org/39/configuration/consumer-configs/#session.timeout.ms) 로그에서 `classic` 프로토콜, 세션 8초, 하트비트 1초를 확인했다. Worker와 Kafka 사이에만 편도 50ms씩 지연을 추가했다. 첫 커밋 직후부터 대기 Worker에 캠페인 조회 요청을 8개씩 동시에 보냈다.
- 정상 30건 뒤 31번째는 모의 FCM이 영수증을 동기화한 직후 응답을 끊었다. `ACCEPTANCE_UNKNOWN` 상태로 10초 동안 소유권과 오프셋을 확인한 뒤 담당 JVM만 멈췄다. 앞 여덟 회차는 하트비트에 맞추지 않고 6 → 7 → 7 → 6초, 이어서 7 → 6 → 6 → 7초 순서로 정지했다. 다음 네 회차는 새 하트비트 전달 후 900ms 또는 940ms에 정지를 요청하도록 맞췄다. 940ms를 목표로 한 두 회차에서 정지 명령 뒤에 하트비트가 전달돼 920ms와 930ms로 네 회차를 추가했다. 정지 시점을 지정한 실험은 일반 실험과 분리해 집계했다.
- 재할당 여부는 두 Worker의 [파티션 할당 콜백](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/rebalance-listeners.html)이 정지 직전보다 늘었는지로 판정했다. 복귀 직후 두 멤버가 안정돼 보이더라도 6초 이상 미확정 상태를 더 유지했다. 이때까지의 `JoinGroup` 요청, 멤버 ID 유지 여부, 대기 Worker가 미확정 건을 읽었는지 확인했다. 영수증 등록과 후속 발송 후에도 추가 할당 여부와 실제 발송자를 확인했다.
- 하트비트 간격은 재개 전 마지막 하트비트와 재개 후 첫 하트비트를 중계 프로그램이 브로커 쪽으로 전달한 시각의 차이다. 재참여로 멤버 ID가 바뀔 수 있어 처음부터 유지된 대기 멤버를 구분해 측정했다. 브로커 내부의 처리 시각과 세션 만료 시각은 직접 측정하지 않았다.

| 회차 | 정지 | 정지 시점 목표 | 마지막 하트비트 → 정지 | 실제 정지 명령 간격 | 하트비트 간격 | 재참여 요청 | 추가 할당 콜백(담당/대기) | 후속 발송 |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | 6초 | 지정 없음 | 483ms | 6.025초 | 6.569초 | 0회 | 0 / 0 | 기존 담당자 |
| 2 | 7초 | 지정 없음 | 809ms | 7.011초 | 7.887초 | 0회 | 0 / 0 | 기존 담당자 |
| 3 | 7초 | 지정 없음 | 382ms | 7.021초 | 7.484초 | 0회 | 0 / 0 | 기존 담당자 |
| 4 | 6초 | 지정 없음 | 566ms | 6.036초 | 6.689초 | 0회 | 0 / 0 | 기존 담당자 |
| 5 | 7초 | 지정 없음 | 799ms | 7.008초 | 7.883초 | 0회 | 0 / 0 | 기존 담당자 |
| 6 | 6초 | 지정 없음 | 477ms | 6.011초 | 6.563초 | 0회 | 0 / 0 | 기존 담당자 |
| 7 | 6초 | 지정 없음 | 15ms | 6.027초 | 6.116초 | 0회 | 0 / 0 | 기존 담당자 |
| 8 | 7초 | 지정 없음 | 483ms | 7.032초 | 7.586초 | 0회 | 0 / 0 | 기존 담당자 |
| 9 | 6초 | 900ms | 901ms | 6.016초 | 6.982초 | 0회 | 0 / 0 | 기존 담당자 |
| 10 | 7초 | 900ms | 905ms | 7.026초 | 7.998초 | 0회 | 0 / 0 | 기존 담당자 |
| 11 | 7초 | 940ms | -52ms | 7.025초 | 7.043초 | 0회 | 0 / 0 | 기존 담당자 |
| 12 | 6초 | 940ms | -53ms | 6.016초 | 6.027초 | 0회 | 0 / 0 | 기존 담당자 |
| 13 | 6초 | 920ms | 924ms | 6.026초 | 7.016초 | 0회 | 0 / 0 | 기존 담당자 |
| 14 | 7초 | 920ms | 926ms | 7.020초 | 8.017초 | 3회 | 1 / 1 | 대기 Worker |
| 15 | 7초 | 930ms | 930ms | 7.018초 | 8.023초 | 3회 | 1 / 1 | 기존 담당자 |
| 16 | 6초 | 930ms | 931ms | 6.016초 | 7.018초 | 0회 | 0 / 0 | 기존 담당자 |

11·12회차의 음수는 정지 명령을 보낸 뒤에도 이미 전송 중인 하트비트가 각각 52ms와 53ms 뒤에 중계 지점을 통과했다는 뜻이다. 이 두 회차에서는 정지 시점 목표와 실제 전달 시점이 달랐다.

- **6초 정지**에서 하트비트 간격은 6.027~7.018초였고 8회 모두 추가 할당이 없었다. **7초 정지**에서는 7.043~8.023초였다. 정지 시점을 지정하지 않은 4회에는 추가 할당이 없었다. 다음 하트비트 직전을 겨냥한 4회 중 2회는 재개 후 재할당됐다. 의도적으로 정지 시점을 조절했으므로 이 비율로 운영 환경의 발생 확률을 추정할 수 없다.
- 14회차에는 직전 하트비트부터 정지 요청까지 926ms, 정지·재개 명령 사이 7.020초, 재개부터 다음 전달까지 약 71ms가 걸려 합계가 8.017초였다. 15회차도 930ms와 7.018초, 약 75ms가 더해져 8.023초였다. 두 회차 모두 8초 세션을 넘는 간격과 함께 담당 멤버 ID가 바뀌었다. 10회차에는 7.998초까지 늘었지만 재할당이 없었다. 이 조건에서 7초 정지는 8초 세션 안에 다음 하트비트가 도착할 여유를 보장하지 못했다.
- 14·15회차 모두 정지 중에는 대기 Worker의 재참여 요청이 관측되지 않았다. 재개 후까지 집계하면 각 회차에 재참여 요청 3건과 두 Worker의 추가 할당 콜백 각 1회가 있었다. 14회차는 대기 Worker가 미확정 건을 읽고 후속 발송도 맡았다. 15회차는 기존 담당자가 다시 맡았다. 최종 발송자만 확인하면 15회차의 재할당을 놓친다.
- 매회 미확정 건이 남아 있는 동안 Kafka 커밋 오프셋은 30이었다. 모의 수락 기록으로 영수증을 등록하면 `ACCEPTED`로 바뀌고 31까지 커밋됐으며 후속 1건을 발송한 뒤 커밋 오프셋과 로그 끝이 모두 32였다. 합성 알림 512건에서 모의 FCM 호출·고유 수락·DB 영수증이 각각 512건으로 일치했고 알림당 시도는 1회였다. 유실·재발송·중복 수락·조기 커밋은 0건이었다. 조회 8,506,100건 중 정지 중 조회는 846,171건이었고 실패는 없었다.
- 16회 모두 정합성 검증을 통과했다. 정지 뒤 재할당은 관측 항목으로 따로 집계했다. 로컬 모의 수락과 Kafka 처리까지 확인했으며 실제 FCM 수락과 단말 도착은 검증 범위에 포함하지 않았다. 앱의 세션과 하트비트 기본값은 유지했다.

### 로컬 세션 8초에서 하트비트 1초와 500ms 비교

[앞선 7초 정지 실험](#로컬-세션-8초에서-worker-6초와-7초-정지)에서는 Worker가 복귀한 뒤에도 재할당이 발생했다. [12초 정지 실험](#로컬-kafka-왕복-지연에서-세션-9초와-8초-비교)에서는 세션 8초에서 4회 모두 10초 안에 인계했다. 2026-12-15에 같은 8초 세션에서 하트비트를 1초에서 0.5초로 줄이면 짧은 정지 때의 재할당을 줄이고 긴 정지 때의 인계 목표도 유지할 수 있는지 확인했다. 두 조건 모두 새로 실행했다. [실험 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 측정값](experiments/prepared-fcm-local-heartbeat-delay-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmHeartbeatDelayTrial --fail-fast
```

- macOS에서 `8e67372`의 격리 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5·Docker와 오프라인 의존성 및 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. 이 실험은 기본 `test`에서 제외했다.
- 매회 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11과 마커 경로가 분리된 Worker JVM 두 개를 새로 띄웠다. 두 Worker가 한 파티션을 공유했다. [Kafka 3.9.2 소비자 설정](https://kafka.apache.org/39/configuration/consumer-configs/#heartbeat.interval.ms)에서 `classic` 프로토콜, 세션 8,000ms와 회차별 하트비트 1,000ms 또는 500ms를 두 프로세스 로그로 확인했다. [Worker와 Kafka 사이](../src/test/java/dev/jinhyeon/notificationlab/provider/WorkerKafkaLink.java)에만 편도 50ms씩 지연을 추가했다. 첫 커밋 직후부터 대기 Worker에 [캠페인 조회 8개](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyCampaignReadLoad.java)를 동시에 보냈다.
- 30건을 정상 수락한 뒤 31번째 알림은 모의 FCM이 영수증을 동기화한 직후 응답을 끊었다. `ACCEPTANCE_UNKNOWN`과 오프셋 30을 10초 동안 확인한 뒤 담당 JVM에만 `SIGSTOP`을 보냈다. 7초 또는 12초 뒤 `SIGCONT`로 복귀시켰다. 복귀 후 두 멤버가 관측된 뒤에도 6초 이상 영수증 등록을 보류했다.
- 같은 정지 조건에서 1초와 0.5초를 한 쌍으로 묶고 어느 쪽을 먼저 실행할지 바꿨다. 하트비트 간격별로 7초 일반 정지 4회, 다음 하트비트 직전을 겨냥한 7초 정지 4회, 12초 일반 정지 4회를 실행했다. 일반 정지는 하트비트 시점과 맞추지 않았다.
- 시점을 지정할 때는 새 하트비트가 중계 지점을 통과한 시각에 설정 간격을 더하고 100·60·80·70ms를 각각 뺐다. 예를 들어 80ms를 남기는 조건은 1초 설정에서 920ms, 0.5초 설정에서 420ms 후 정지를 요청한다. 이미 전송 중인 하트비트가 정지 명령 뒤에 통과할 수 있으므로 실제 간격도 함께 기록했다.

**실행 범위와 중단된 시도**

첫 실행은 23회 통과, 1회 실패였다. 24회차(0.5초·7초·예정 70ms 전)의 첫 시도에서 미확정 상태를 유지한 뒤 Worker A의 할당 콜백 누계가 시작 시 1회에서 2회로 늘어 정지 전 검사가 실패했다. 주기적으로 확인한 두 멤버와 소유권은 같았고 오프셋은 30이었다. 정지 명령을 보내기 전이라 이 시도를 7초 정지에 따른 재할당으로 집계하지 않았다. 초기 할당 로그가 늦게 반영됐는지, 같은 멤버 사이에서 재할당이 일어났는지는 보존된 기록으로 구분할 수 없다. 이후 [초기 할당 경합 재현](#로컬-worker-시작-시-서로-다른-세대의-할당-콜백-구분)에서 같은 증상을 조사했다.

별도 사본에서 `@CsvSource`의 입력만 `500,7,70` 한 행으로 좁혔다. 같은 코드와 검증 조건으로 재실행해 통과했다. 아래 결과는 **25번 시도 중 정지와 영수증 대조까지 마친 24회** 기준이다. 첫 시도는 정지 이후의 처리와 최종 정합성을 검증할 수 없어 합계에서 제외했다.

#### 7초 정지 후 재할당

두 Worker의 [파티션 할당 콜백](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/rebalance-listeners.html)이 기존보다 늘어난 회차를 셌다. 한 회차에 콜백이 여러 번 와도 한 번으로 집계했다. 하트비트 간격은 중계 프로그램이 복귀 전 마지막 하트비트와 복귀 후 첫 하트비트를 브로커 쪽으로 전달한 시각의 차이다. 표에서 음수는 정지 요청 후에 전송 중이던 하트비트가 전달된 경우다.

| 회차 | 하트비트 | 정지 시점 목표 | 직전 하트비트부터 정지까지 | 하트비트 간격 | 추가 할당 콜백(담당/대기) | 후속 발송자 |
|---:|---:|---|---:|---:|---:|---|
| 1 | 1초 | 지정 없음 | -9ms | 7.088초 | 0 / 0 | 기존 담당 |
| 2 | 0.5초 | 지정 없음 | 95ms | 7.188초 | 0 / 0 | 기존 담당 |
| 5 | 1초 | 예정 100ms 전 | 900ms | 7.996초 | 0 / 0 | 기존 담당 |
| 6 | 0.5초 | 예정 100ms 전 | 400ms | 7.476초 | 0 / 0 | 기존 담당 |
| 7 | 0.5초 | 지정 없음 | 422ms | 7.514초 | 0 / 0 | 기존 담당 |
| 8 | 1초 | 지정 없음 | 239ms | 7.327초 | 0 / 0 | 기존 담당 |
| 11 | 0.5초 | 예정 60ms 전 | 441ms | 7.523초 | 0 / 0 | 기존 담당 |
| 12 | 1초 | 예정 60ms 전 | -62ms | 7.035초 | 0 / 0 | 기존 담당 |
| 13 | 0.5초 | 지정 없음 | -42ms | 7.036초 | 0 / 0 | 기존 담당 |
| 14 | 1초 | 지정 없음 | 468ms | 7.574초 | 0 / 0 | 기존 담당 |
| 17 | 0.5초 | 예정 80ms 전 | 420ms | 7.512초 | 0 / 0 | 기존 담당 |
| 18 | 1초 | 예정 80ms 전 | 932ms | 8.021초 | 1 / 2 | 대기 Worker |
| 19 | 1초 | 지정 없음 | 549ms | 7.657초 | 0 / 0 | 기존 담당 |
| 20 | 0.5초 | 지정 없음 | 436ms | 7.518초 | 0 / 0 | 기존 담당 |
| 23 | 1초 | 예정 70ms 전 | 934ms | 8.032초 | 1 / 1 | 대기 Worker |
| 24 | 0.5초 | 예정 70ms 전 | 430ms | 7.542초 | 0 / 0 | 기존 담당 |

- **정지 시점을 지정하지 않으면 양쪽 모두 0/4회, 직전을 겨냥하면 1초에서 2/4회, 0.5초에서 0/4회** 재할당됐다. 1초 설정은 앞선 7초 실험에서 관측한 2/8회와 같았다. 정지 시점을 의도적으로 조정한 소규모 실험이므로 이 비율로 운영 환경의 발생 확률을 추정할 수 없다.
- 18·23회차에는 직전 하트비트부터 정지까지 932ms와 934ms가 지났고 정지·재개 명령 사이에 7.027초와 7.024초가 걸렸다. 다음 하트비트까지의 전체 간격이 각각 8.021초와 8.032초로 늘었다. 두 회차 모두 기존 담당 멤버 ID가 바뀌었고 대기 Worker가 복귀 후 관찰 구간에 미확정 건을 읽고 후속 발송도 맡았다.
- 0.5초 설정에서 하트비트 전달 간격의 최댓값은 7.542초로 세션보다 458ms 짧았다. [Kafka의 세션 만료 조건](https://kafka.apache.org/39/configuration/consumer-configs/#session.timeout.ms)과 일치하는 양상이지만 브로커 내부의 처리·만료 시각을 직접 측정하지 않았다.

#### 12초 정지 중 인계

인계 시간은 정지 요청부터 대기 Worker가 단독으로 미확정 알림을 읽고 영수증 대기 로그를 남긴 것이 관측될 때까지다. 약 20ms마다 로그를 확인했다. 재참여 요청 시각은 중계 프로그램에서 대기 Worker의 첫 `JoinGroup`을 전달한 시점이다.

| 회차 | 하트비트 | 정지 → 재참여 요청 | 요청 → 할당 | 할당 → 첫 읽기 | 정지 → 첫 읽기 | 10초 이내 |
|---:|---:|---:|---:|---:|---:|---|
| 3 | 0.5초 | 7.957초 | 296ms | 238ms | 8.491초 | 충족 |
| 4 | 1초 | 8.665초 | 398ms | 242ms | 9.305초 | 충족 |
| 9 | 1초 | 8.411초 | 281ms | 241ms | 8.933초 | 충족 |
| 10 | 0.5초 | 8.651초 | 284ms | 232ms | 9.167초 | 충족 |
| 15 | 1초 | 8.858초 | 288ms | 230ms | 9.376초 | 충족 |
| 16 | 0.5초 | 8.290초 | 329ms | 257ms | 8.876초 | 충족 |
| 21 | 0.5초 | 8.382초 | 389ms | 243ms | 9.014초 | 충족 |
| 22 | 1초 | 7.695초 | 303ms | 242ms | 8.240초 | 충족 |

- **10초 이내 인계는 두 설정 모두 4/4회**였다. 1초와 0.5초에서 중앙값은 각각 9.119초와 8.945초, 최장은 9.376초와 9.167초였다. 가장 느린 회차의 여유는 624ms에서 833ms로 늘었다. 네 쌍 중 두 쌍에서는 1초 설정이 더 빨랐다.
- 정지에서 재참여 요청까지 중앙값은 각각 8.538초와 8.336초였다. 재참여 요청 이후 첫 읽기까지는 533.5ms와 560ms였다. 구간별 중앙값은 따로 계산했다.

#### 정합성과 비용

- 매회 미확정 상태에서 Kafka 커밋 오프셋이 30에 머물렀다. 모의 수락 기록으로 영수증을 등록한 뒤 `ACCEPTED`와 커밋 31을 확인했다. 후속 한 건을 보낸 다음 커밋과 로그 끝은 모두 32였다. 합성 알림 768건에 모의 FCM 호출·고유 수락·DB 영수증이 각각 768건으로 일치했고 건별 시도는 1회였다. 유실·재발송·중복 수락·조기 커밋은 0건이었다. 실제 FCM과 단말 도착은 검증 범위에서 제외했다.
- 캠페인 조회 10,552,274건 중 1,314,700건이 정지 중 완료됐다. 동시 요청 수는 8개로 고정했고 실제 조회 처리량은 달랐다. 정지 중 초당 조회 수 중앙값은 1초 설정에서 약 6,942건, 0.5초 설정에서 약 6,989건이었다.
- 두 멤버 안정 확인부터 재개 직전까지 기존 담당 Worker의 하트비트 전달 횟수 중앙값은 56회에서 109회로 늘었다. 관찰 시간이 회차마다 다르고 CPU·네트워크 비용은 측정하지 않았다. 0.5초를 추가 검증 후보로 두고 앱 기본값은 유지했다.

### 로컬 Worker 시작 시 서로 다른 세대의 할당 콜백 구분

[직전 비교](#로컬-세션-8초에서-하트비트-1초와-500ms-비교)의 마지막 회차에서 정지 명령을 보내기 전에 Worker A의 할당 콜백 누계가 1회에서 2회로 늘었다. 2026-12-15에 로컬에서 같은 검사 실패를 재현했다. [회차별 기록](experiments/prepared-fcm-local-assignment-startup-2026-12-15.json) · [실험 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [세대별 검사](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyAssignments.java) · [중계 및 재참여 계측](../src/test/java/dev/jinhyeon/notificationlab/provider/WorkerKafkaLink.java)

**원인과 재현**

Kafka의 세대 번호는 그룹에 참여한 소비자들이 어느 구성의 할당을 받았는지 구분하는 값이다. [Kafka 3.9.2의 할당 콜백](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.html)은 새 파티션을 받지 않은 멤버에도 호출된다. 기존 검사는 브로커에서 두 멤버가 안정된 뒤 각 Worker의 누적 콜백이 한 번 이상이면 기준값을 저장했다. 이때 첫 번째 Worker의 과거 단독 할당도 조건을 만족시켰다.

- macOS·Java 21·Gradle 8.14.5에서 `8e67372`를 기준으로 직전 실험과 같은 테스트 및 도구를 격리 사본에 적용했다. 매회 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11과 두 Worker JVM을 새로 시작했다. 한 파티션, `classic` 세션 8초, 하트비트 500ms, Worker와 Kafka 사이 편도 지연 50ms 추가, 대기 Worker의 동시 조회 8개를 유지했다.
- 기존 판정에 세대와 재참여 관측을 더했다. 시작 순서를 제어하지 않은 전체 실험 3회는 정상 완료했고 모두 2세대에서 시작했다. 별도로 시작 단계만 10회 관찰한 결과도 같았다. 이 10회에는 발송과 정지를 실행하지 않았다.
- 재현 회차에서는 A의 단독 할당을 확인한 뒤 B를 시작했다. B가 합류할 때 A로 돌아가는 `SyncGroup` 응답 한 건만 시작 단계에서 보류했다. 기존 검사에서 양쪽 콜백을 관측하자마자 응답을 전달했다. 알림 부하가 시작된 뒤에는 추가 보류가 없었다.

| 시점 | Worker A | Worker B |
|---|---|---|
| A 단독 시작 | 1세대, 콜백 1회 | 미참여 |
| 기존 검사가 기준값을 저장한 때 | 1세대, 콜백 1회 | 2세대, 콜백 1회 |
| A에 응답을 전달한 뒤 정지 직전 | 2세대, 콜백 2회 | 2세대, 콜백 1회 |

A와 B의 하트비트는 각각 114회와 115회 관측됐고 모두 2세대였다. 기준값 저장 뒤 새 `JoinGroup` 요청과 하트비트 세대 변화는 모두 0회였다. 오프셋이 30인 상태에서 기존 검사가 A의 누계 차이로 실패해 정지 명령은 보내지 않았다. **B의 합류로 시작 단계에서 재할당이 있었고, 그 결과가 A에 늦게 도착했다. 정상 부하 중 추가 재할당은 관측되지 않았다.** 직전 실패의 원본에 세대 정보가 없어 그 회차까지 같은 원인이었다고 단정할 수는 없다.

**보완과 재검증**

[Kafka 클라이언트 3.9.2의 동기화 완료 로그](https://github.com/apache/kafka/blob/3.9.2/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java)와 [Spring Kafka 3.3.16의 할당 로그](https://github.com/spring-projects/spring-kafka/blob/v3.3.16/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)를 테스트에서 연결했다. 두 로그가 대상 그룹에 속하고, Admin이 확인한 서로 다른 두 멤버가 같은 세대에서 각각 할당 콜백까지 완료해야 기준값을 저장한다. 이후 세대·멤버·콜백 누계를 다시 확인하고, 지연 실험에서는 정지 전 재참여나 하트비트 세대 변화도 실패로 처리한다. 로그 형식에 의존하므로 Kafka나 Spring Kafka를 올릴 때 [파서 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyAssignmentsTest.java)와 실제 두 JVM 검증을 함께 실행한다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 test --tests '*StandbyAssignmentsTest'
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmAssignmentTrial --fail-fast
```

장시간 실험은 기본 `test`에서 제외했다. Docker, 오프라인 의존성 및 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. 7초 정지 시점은 이전 실패와 같이 하트비트 전달 후 430ms를 목표로 삼았다. 12초 정지는 정지 시점을 지정하지 않고 실제 인계와 세대 변화가 계속 감지되는지 확인했다.

| 회차 | 시작 조건 | 정지 | 측정 시작 세대 | 콜백 누계 A/B (시작 → 정지 직전) | 정상 부하 중 재참여 | 정지 후 관측 |
|---:|---|---:|---:|---|---:|---|
| 1 | 동시 시작 | 7초 | 2 | 1/1 → 1/1 | 0회 | 재할당 없음 |
| 2 | A 응답 보류 | 7초 | 2 | 2/1 → 2/1 | 0회 | 재할당 없음 |
| 3 | A 응답 보류 | 12초 | 2 | 2/1 → 2/1 | 0회 | 8.645초에 인계, 복귀 후 4세대 |
| 4 | A 응답 보류 | 7초 | 2 | 2/1 → 2/1 | 0회 | 재할당 없음 |
| 5 | 동시 시작 | 7초 | 2 | 1/1 → 1/1 | 0회 | 재할당 없음 |

- 보류한 3회 모두 A가 1세대, B가 2세대일 때 기존 시작 조건이 충족됐다. 수정한 검사는 A의 2세대 콜백 완료를 기다렸다. 이후 정상 발송과 영수증 대기 동안 다섯 회차 모두 기준 세대를 유지했고 재참여 요청이 없었다.
- 12초 정지에서 대기 Worker의 첫 재참여 요청은 정지 후 8.173초, 할당은 8.467초, 미확정 건의 영수증 대기 로그는 8.645초에 관측됐다. 복귀 후 세대가 2에서 4로 바뀌고 A와 B의 콜백이 각각 2회와 1회 늘었다. 실제 인계와 복귀에 따른 재할당은 계속 검출됐다.
- 수정 후 5회에서 정상 30건과 모의 수락 응답을 잃은 1건, 후속 1건을 매회 확인했다. 미확정 상태에서 커밋 오프셋은 30을 유지했다. 영수증을 등록하면 `ACCEPTED`와 커밋 31, 후속 발송 뒤에는 끝 오프셋과 커밋 32를 확인했다. 합성 알림 160건의 모의 호출·고유 수락·DB 영수증은 각각 160건이고 유실·재발송·중복 수락·조기 커밋은 0건이었다. 캠페인 조회 1,805,105건 중 정지 중 조회는 207,417건이었다.
- 수정 전 일반 실험 3회의 96건은 별도 집계했다. 시작만 관찰한 10회와 정지 전 실패를 재현한 1회는 정합성 합계에서 제외했다. 앱 동작과 기본 설정은 유지했다. 실제 FCM 수락과 단말 도착은 확인하지 않았다.

### 할당 세대 확인 후 하트비트 1초와 500ms 재비교

[첫 비교](#로컬-세션-8초에서-하트비트-1초와-500ms-비교)의 마지막 회차는 정지 직전 할당 횟수 검사에서 한 번 중단됐다. [두 멤버의 동일 세대 확인을 추가한 뒤](#로컬-worker-시작-시-서로-다른-세대의-할당-콜백-구분) 2026-12-15에 같은 24개 입력을 같은 순서로 다시 실행했다. 첫 비교에서 하트비트가 짧을수록 전송 횟수가 늘어, 이번에는 관찰 시간과 요청 바이트 수도 함께 측정했다. [실험 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [Kafka 요청 계측](../src/test/java/dev/jinhyeon/notificationlab/provider/WorkerKafkaLink.java) · [회차별 기록](experiments/prepared-fcm-local-verified-heartbeat-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmHeartbeatDelayTrial --fail-fast
```

- 로컬 macOS의 `8e67372` 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5·Docker와 캐시된 의존성 및 이미지, `/bin/kill`과 `/bin/ps`가 필요하다. 매회 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11과 별도 마커를 쓰는 두 Worker JVM을 새로 시작했다.
- [Kafka 3.9.2 소비자](https://kafka.apache.org/39/configuration/consumer-configs/#heartbeat.interval.ms)의 `classic` 프로토콜, 세션 8초, 파티션 1개, Worker와 Kafka 사이 편도 지연 50ms 추가, 대기 Worker의 동시 조회 8개를 유지했다. 시작 시 동기화 응답을 보류하지 않았다. 간격별로 7초 일반 정지 4회, 다음 하트비트 직전을 겨냥한 7초 정지 4회, 12초 일반 정지 4회를 실행했다. 같은 조건에서 1초와 0.5초를 한 쌍으로 묶고 두 설정 모두 먼저 실행하는 경우가 같은 횟수가 되도록 순서를 정했다.
- 두 멤버의 동일 세대 할당 완료부터 정지 전 검사까지 두 Worker가 보낸 준비형 FCM 그룹의 하트비트 요청만 집계했다. 정상 발송 30건과 31번째 모의 수락 응답 유실 후의 미확정 대기를 포함한다. 요청 프레임은 길이 필드 4바이트를 포함하고 응답과 전송 계층의 비용은 포함하지 않는다. 초당 수치는 설정별로 합산한 횟수와 바이트 수를 전체 관찰 시간으로 나눴다.
- 7초 정지 후 재할당은 복귀 직후부터 최소 6초 더 관찰해 한쪽이라도 할당 콜백이 늘어났는지로 판정했다. 12초 정지 시 인계 시간은 정지 명령부터 대기 Worker가 단독으로 미확정 알림을 읽고 영수증 대기 로그를 남긴 것을 관측할 때까지다. 약 20ms마다 로그를 확인했다.

**기존 비교와 재실행 결과**

| 검증 항목 | 첫 비교 1초 | 첫 비교 0.5초 | 재실행 1초 | 재실행 0.5초 |
|---|---:|---:|---:|---:|
| 7초 일반 정지 후 재할당 | 0/4 | 0/4 | 0/4 | 0/4 |
| 7초 정지 시점을 지정한 뒤 재할당 | 2/4 | 0/4 | 2/4 | 0/4 |
| 7초 정지 시 하트비트 전달 간격 최장 | 8.032초 | 7.542초 | 8.019초 | 7.559초 |
| 12초 정지 후 10초 내 인계 | 4/4 | 4/4 | 4/4 | 4/4 |
| 인계 중앙값 | 9.119초 | 8.945초 | 8.9165초 | 8.5425초 |
| 인계 최장 | 9.376초 | 9.167초 | 9.277초 | 8.618초 |

- 첫 비교는 25번 시도해 24회를 완료했다. 이번에는 **24회 모두 한 번에 완료**했다. 정지 전 콜백 누계 증가, 하트비트 세대 변화, 그룹 재참여 요청은 0회였다. 23회차의 시작 누계는 A 2회·B 1회였다. 두 Worker 모두 2세대 할당을 마친 시점에 측정을 시작했고 정지 전까지 각각 2회·1회를 유지했다.
- 1초 설정에서 다음 하트비트 예정 80ms와 70ms 전을 겨냥한 18·23회차에 하트비트 전달 간격이 8.019초와 8.013초로 늘며 재할당됐다. 각각 두 Worker의 콜백이 한 번씩 늘고 기존 담당 멤버 ID가 바뀌었다. 두 회차 모두 기존 담당자가 후속 발송을 맡았다. 첫 비교에서는 두 회차 모두 대기 Worker가 발송했다. 최종 발송자만 보면 이번 재할당 두 건을 놓친다.
- 0.5초 설정은 대응하는 17·24회차에서 전달 간격이 7.559초와 7.494초였다. 여덟 번 모두 추가 할당이 없었다. 일부 정지 시점을 의도적으로 선택했으므로 이 비율로 운영 환경의 발생 확률을 추정할 수 없다.

| 12초 정지 비교 순서 | 1초 설정의 첫 읽기 | 0.5초 설정의 첫 읽기 |
|---|---:|---:|
| 3·4회차 | 8.797초 | 8.580초 |
| 9·10회차 | 8.576초 | 8.505초 |
| 15·16회차 | 9.036초 | 8.618초 |
| 21·22회차 | 9.277초 | 8.496초 |

이번 네 쌍에서 0.5초 설정이 모두 빨랐다. 인계 중앙값 차이는 374ms였다. 정지 후 대기 Worker가 재참여를 요청하기까지 중앙값은 1초 설정 8.3795초, 0.5초 설정 8.0115초였다. 요청 이후 첫 읽기까지 중앙값은 각각 614ms와 550ms였다. 각 구간의 중앙값은 독립적으로 계산했다. 브로커 내부의 세션 만료 시각은 측정하지 않았다.

**두 Worker의 하트비트 요청량**

| 하트비트 | 정지 전 관찰 시간 합계 | 요청 수 | 요청 바이트 | 초당 요청 | 초당 바이트 |
|---|---:|---:|---:|---:|---:|
| 1초 | 657.234초 | 1,309 | 268,345 | 1.992 | 408.3 |
| 0.5초 | 666.026초 | 2,635 | 540,175 | 3.956 | 811.0 |

두 조건 모두 이번 그룹의 요청 한 건은 205바이트였다. 0.5초 설정에서 초당 요청 바이트가 약 1.99배로 증가했다. 차이는 두 Worker 합계 약 403바이트/초였다. CPU 비용과 응답을 포함한 전체 네트워크 사용량은 측정하지 않았다.

**정합성과 다음 검증**

- 모든 회차에서 미확정 상태일 때 Kafka 커밋 오프셋은 30이었다. 모의 수락 기록으로 영수증을 등록하면 `ACCEPTED`와 커밋 31, 후속 한 건의 처리 뒤에는 끝 오프셋과 커밋 32를 확인했다. 합성 알림 768건과 모의 FCM 호출·고유 수락·DB 영수증이 일치했고 알림당 선점은 1회였다. 유실·재발송·중복 수락·조기 커밋은 0건이었다. 캠페인 조회 10,742,475건 중 1,390,436건이 정지 중 완료됐다.
- 이번 결과로 세션 8초·하트비트 0.5초를 다음 강제 종료 실험의 후보로 정했다. 기존 앱 기본값은 유지했다. 로컬 일시 정지와 모의 수락을 검증했으며 실제 FCM 수락과 단말 도착은 확인하지 않았다.

### 로컬 조회 부하와 Kafka 지연에서 담당 Worker 강제 종료

2026-12-15에 담당 Worker가 완전히 종료돼도 대기 Worker가 10초 내에 미확정 알림을 읽는지 4회 검증했다. [직전 비교](#할당-세대-확인-후-하트비트-1초와-500ms-재비교)의 하트비트 500ms·12초 일시 정지 4회와 조건을 맞췄다. 이번에는 원래 담당 프로세스가 복귀하지 않는다. [테스트 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 관측값](experiments/prepared-fcm-local-kill-delay-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmKillDelayTrial --fail-fast
```

- 로컬 macOS에서 `8e67372` 사본에 준비형 FCM 실험용 코드와 Gradle 작업만 적용했다. Java 21, Gradle 8.14.5, Docker 및 캐시된 의존성과 이미지가 필요하다. 기본 `test`에서 이 실험은 제외한다.
- 회차마다 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11과 별도 파일 경로를 쓰는 Worker JVM 두 개를 새로 시작했다. [Kafka 클라이언트 3.9.2](https://kafka.apache.org/39/configuration/consumer-configs/#heartbeat.interval.ms)의 `classic` 그룹, 파티션 1개, 세션 8초, 하트비트 500ms를 사용했다. 두 Worker와 Kafka 사이에 편도 50ms 지연을 추가하고 대기 Worker에 캠페인 조회 동시 요청 8개를 유지했다.
- 두 멤버가 같은 세대의 할당 콜백을 마친 뒤 단일 대상 캠페인 30건을 정상 처리했다. 31번째는 모의 FCM이 디스크에 영수증을 저장하고 HTTP 응답을 끊었다. MySQL의 `ACCEPTANCE_UNKNOWN`과 Kafka 커밋 30을 확인하고 10초 더 관찰했다. 강제 종료 시점을 하트비트에 맞추지 않았다.
- 테스트가 직접 띄운 담당 JVM에 [Java 21의 `destroyForcibly()`](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/lang/Process.html#destroyForcibly())를 호출하고 `waitFor`로 종료를 확인했다. 네 번 모두 종료 코드는 137이었다. 기존 대기 멤버만 남은 상태에서 파티션 할당 콜백이 한 번 늘고 미확정 영수증 대기 로그가 찍혔다.

**인계 시간**

종료 명령을 내린 시점부터 잰 누적 시간이다. 재참여는 중계 지점에서 대기 Worker의 첫 `JoinGroup` 요청을 전달한 때다. 할당과 첫 읽기는 같은 로그를 약 20ms마다 확인했다. 10초 목표는 대기 Worker가 미확정 알림을 처음 읽고 영수증을 기다리기 시작할 때까지 적용한다.

| 회차 | 담당 JVM 종료 | 재참여 요청 | 파티션 할당 | 미확정 첫 읽기 | 10초까지 여유 |
|---|---:|---:|---:|---:|---:|
| 1 | 23ms | 7.856초 | 8.159초 | 8.410초 | 1.590초 |
| 2 | 31ms | 8.383초 | 8.693초 | 8.952초 | 1.048초 |
| 3 | 20ms | 8.421초 | 8.731초 | 8.977초 | 1.023초 |
| 4 | 33ms | 8.168초 | 8.455초 | 8.707초 | 1.293초 |

| 조건 | 10초 내 인계 | 첫 읽기 중앙값 | 최장 | 재참여 요청까지 중앙값 | 재참여 후 첫 읽기 중앙값 |
|---|---:|---:|---:|---:|---:|
| 직전 12초 일시 정지 | 4/4 | 8.5425초 | 8.618초 | 8.0115초 | 550ms |
| 이번 강제 종료 | 4/4 | 8.8295초 | 8.977초 | 8.2755초 | 555ms |

인계 중앙값은 287ms 길어졌다. 종료 명령부터 재참여 요청까지의 중앙값 차이는 264ms였고, 재참여 이후의 차이는 5ms였다. 각 구간의 중앙값은 독립적으로 계산했다. 가장 느린 3회차는 마지막 담당 Worker 하트비트가 종료 명령 11ms 뒤에 중계 지점을 통과했다. 브로커 내부의 세션 만료 시각은 직접 측정하지 않았다. 별도 시점에 진행한 각 4회 결과만으로 강제 종료 자체가 지연을 늘렸다고 단정하기 어렵다.

**수락 기록과 오프셋**

- 네 번 모두 종료 전 추가 할당·세대 변경·재참여가 없었다. 첫 읽기 시 커밋은 30이었다. 인계 후에도 최소 6초 동안 커밋 30과 기존 미확정 상태를 유지했다.
- 모의 수락 기록으로 영수증을 등록하자 재발송 없이 `ACCEPTED`로 전환되고 커밋이 31로 진행됐다. 등록 명령을 시작한 뒤 커밋까지 0.913~2.442초가 별도로 걸렸다. 대기 Worker가 후속 1건을 보내고 커밋과 끝 오프셋은 32로 일치했다.
- 전체 128건의 모의 호출·고유 수락·MySQL 영수증이 일치했고 각 알림의 발송 선점은 1회였다. 유실·재발송·중복 수락·조기 커밋은 0건이었다. 조회 1,775,544건 중 종료 명령 직후부터 첫 읽기까지 239,036건이 완료됐다.
- 이번 실험에서는 미확정 건의 수락 증빙을 테스트가 제공했다. 실제 FCM 발송이나 단말 수신은 검증하지 않았다. 다음에는 미확정 건이 없는 상태에서 종료 직후 새 알림을 넣어 모의 FCM이 수락하기까지의 시간을 측정할 수 있다.

### 로컬 담당 Worker 강제 종료 직후 새 알림의 모의 FCM 수락 시간

2026-12-15에 담당 Worker를 종료하고 **종료 확인 후 처음 생성한 알림**이 10초 안에 모의 FCM에 수락되는지 확인했다. [직전 실험](#로컬-조회-부하와-kafka-지연에서-담당-worker-강제-종료)은 기존 미확정 건의 첫 읽기까지 쟀다. 이번에는 앞선 미확정 건이 없는 상태에서 새 캠페인의 생성·시작·발행과 모의 공급자의 영수증 저장까지 측정했다. [테스트 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 관측값](experiments/prepared-fcm-local-fresh-kill-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmFreshKillTrial
```

- 로컬 macOS에서 `8e67372` 사본에 준비형 FCM 실험 코드와 Gradle 작업만 적용했다. Java 21·Gradle 8.14.5·Docker 및 캐시된 의존성과 이미지가 필요하다. 매회 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11 컨테이너와 서로 다른 파일 경로를 쓰는 Worker JVM 두 개를 새로 시작했다.
- [Kafka 클라이언트 3.9.2](https://kafka.apache.org/39/configuration/consumer-configs/#heartbeat.interval.ms)의 `classic` 그룹, 파티션 1개, 세션 8초, 하트비트 500ms로 맞췄다. 두 Worker의 Kafka 연결에 편도 50ms씩 지연을 추가했다. 첫 캠페인이 완료된 뒤부터 대기 Worker로 캠페인 조회 동시 요청 8개를 유지했다.
- 단일 대상 캠페인 30건의 커밋과 끝 오프셋이 30으로 일치한 상태에서 10초간 두 멤버의 할당이 안정적인지 확인했다. 하트비트에 맞춰 종료 시점을 지정하지 않았다. 테스트가 생성한 담당 JVM에 강제 종료 명령을 내린 순간을 기준으로 삼았다.
- 종료를 확인한 뒤 `POST /campaigns`로 새 캠페인을 만들고 `POST /campaigns/{id}/start`로 발송을 시작했다. 이때의 HTTP 202는 시작 요청 접수를 뜻한다. 모의 FCM이 해당 ID의 영수증 파일을 [Java 21의 동기 쓰기 옵션](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/nio/file/StandardOpenOption.html#SYNC)으로 저장한 직후 같은 JVM의 `System.nanoTime()`으로 수락 시각을 기록했다. 10초 통과 여부는 반올림 전 경과 시간으로 판정했다.

**회차별 시간**

첫 다섯 시간 열은 종료 명령 기준 누적 시간이다. 마지막 열은 캠페인 생성 요청을 시작한 시점부터 계산했다. Kafka 발행은 끝 오프셋 31을 확인한 시각이고 할당은 대기 Worker 로그에서 추가 콜백을 확인한 시각이다. 두 관측에는 약 20ms 간격의 폴링 지연이 포함된다.

| 회차 | 시작 API 응답 | Kafka 발행 확인 | 그룹 재참여 요청 | 파티션 할당 | 종료 → 모의 수락 | 생성 요청 → 모의 수락 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 62ms | 116ms | 8.272초 | 8.661초 | 8.960초 | 8.933초 |
| 2 | 54ms | 79ms | 8.257초 | 8.526초 | 8.867초 | 8.846초 |
| 3 | 54ms | 107ms | 8.156초 | 8.554초 | 8.875초 | 8.855초 |
| 4 | 62ms | 85ms | 7.968초 | 8.245초 | 8.539초 | 8.508초 |

- 종료 명령부터 첫 모의 수락까지 **4/4회 10초 이내**였다. 중앙값 8.871초, 최장 8.960초로 최소 여유는 1.040초였다. 담당 JVM 종료 코드 137을 확인하고 종료 명령 후 20~31ms에 새 캠페인 생성을 시작했다. 생성 요청 기준 중앙값은 8.850초, 발송 시작 요청 기준 중앙값은 8.828초였다.
- 종료 후 Kafka 발행을 확인할 때까지 79~116ms, 대기 Worker가 재참여 요청을 보낼 때까지 7.968~8.272초가 걸렸다. 파티션 할당을 관찰한 뒤 수락까지는 약 294~341ms였다. 이번 장애에서 가장 긴 구간은 발행된 알림이 대기 Worker의 파티션 인계를 기다리는 시간이었다. 브로커 내부의 정확한 세션 만료 시각은 측정하지 않았다.
- 직전 실험의 8.8295초는 미확정 건의 첫 읽기 중앙값이다. 이번에는 처리 대상과 종료 시점이 달라 두 중앙값의 차이로 개별 발송 비용을 구할 수 없다.

**수락과 커밋 순서**

1. 새 알림의 영수증을 동기 저장하고 수락 시각을 기록한 다음, 검사를 마칠 때까지 모의 FCM 성공 응답을 최대 2초 보류했다. 이때 MySQL은 `PENDING`, 발송 선점 한 번, DB 영수증 없음, Kafka 커밋 30이었다. 이 검사를 위한 대기는 수락 시간에 포함하지 않았다.
2. 응답을 보내자 대기 Worker가 수동 영수증 등록 없이 `ACCEPTED`로 저장했고 커밋은 31로 진행됐다. 후속 한 건도 같은 Worker가 처리했다. 커밋과 끝 오프셋은 32로 일치했다. 종료 전 불필요한 재할당은 없었고 종료 후 파티션 할당 콜백은 한 번씩 늘었다.
3. 매회 정상 30건·종료 직후 1건·후속 1건으로 합성 알림 총 128건을 검증했다. 모의 호출·고유 수락·MySQL 영수증이 모두 일치했다. 유실·재발송·중복 수락·관측된 조기 커밋은 0건이었다. 캠페인 조회 1,597,728건 중 종료 요청부터 수락 관측까지 231,086건이 완료됐다.

이번 결과는 로컬에서 미확정 건이 없었던 4회에 한정한다. 실제 FCM 수락과 단말 도착은 검증하지 않았다. 다음에는 기존 미확정 건의 증빙을 등록하기 전에 같은 파티션에 신규 알림을 넣고, 커밋 순서와 증빙 등록 후 첫 수락 시간을 측정할 수 있다.

### 같은 파티션의 미확정 알림 뒤에 접수한 신규 알림

2026-12-15에 [앞선 미확정 건이 없는 실험](#로컬-담당-worker-강제-종료-직후-새-알림의-모의-fcm-수락-시간)과 같은 로컬 조건에서 담당 Worker를 강제 종료했다. 이번에는 모의 FCM이 이미 수락했으나 응답이 유실된 알림이 한 건 남은 상태에서, 종료 직후 새 캠페인을 생성하고 시작했다. [테스트 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [회차별 관측값](experiments/prepared-fcm-local-pending-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmPendingTrial --fail-fast
```

- 로컬 macOS의 `8e67372` 사본에 준비형 FCM 실험 코드와 Gradle 작업을 적용했다. Java 21·Gradle 8.14.5·Docker와 캐시된 의존성 및 이미지가 필요하다. 매회 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11과 별도 파일 경로를 사용하는 Worker JVM 두 개를 새로 시작했다.
- Kafka 클라이언트 3.9.2의 `classic` 그룹, 파티션 한 개, 세션 8초, 하트비트 500ms로 고정했다. 두 Worker의 Kafka 연결에 편도 50ms씩 지연을 추가했고 대기 Worker에 동시 조회 8개를 유지했다.
- 단일 대상 캠페인 30건 처리 후 31번째는 모의 FCM에서 영수증 파일을 동기 저장하고 응답을 끊었다. `ACCEPTANCE_UNKNOWN` 상태에서 두 Worker의 할당과 커밋을 10초 더 관찰하고 담당 JVM만 종료했다. 종료를 확인한 뒤 32번째 캠페인을 생성·시작했다.
- 대기 Worker가 31번째 영수증을 기다리는 로그를 확인한 뒤 **최소 6초간 의도적으로 등록을 보류**했다. 약 100ms마다 커밋 오프셋·모의 호출 수·새 알림 선점 내역을 확인했다. 기존 수락 증빙으로 영수증을 등록하고 32번째 모의 수락 후 33번째 알림도 보냈다. 10초 목표의 충족 여부와 처리 순서의 검증 결과를 따로 기록했다.

**종료부터 첫 모의 수락까지**

아래는 담당 Worker 종료 명령부터 잰 누적 시간이다. Kafka 발행은 끝 오프셋 32를 확인한 때, 파티션 할당과 영수증 대기는 대기 Worker 로그를 확인한 때다. 이 세 항목은 약 20ms마다 관측했다. 신규 수락 시점은 32번째 모의 영수증 파일의 동기 쓰기가 끝난 순간이다.

| 회차 | Kafka 발행 확인 | 파티션 할당 | 영수증 대기 확인 | 등록 명령 시작 | 기존 건 수락 확정 관측 | 신규 수락 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 124ms | 8.481초 | 8.762초 | 14.833초 | 15.820초 | 16.395초 |
| 2 | 97ms | 8.514초 | 8.772초 | 14.827초 | 15.441초 | 16.057초 |
| 3 | 99ms | 8.305초 | 8.649초 | 14.776초 | 16.283초 | 17.592초 |
| 4 | 102ms | 8.418초 | 8.689초 | 14.714초 | 15.586초 | 17.630초 |

**시간을 재기 시작한 시점에 따른 차이**

| 회차 | 신규 생성 요청 → 신규 수락 | 영수증 대기 확인 → 등록 명령 | 등록 명령 → 신규 수락 | MySQL 수락 확정 관측 → 신규 수락 |
|---|---:|---:|---:|---:|
| 1 | 16.361초 | 6.070초 | 1.561초 | 0.574초 |
| 2 | 16.037초 | 6.055초 | 1.230초 | 0.616초 |
| 3 | 17.571초 | 6.126초 | 2.816초 | 1.308초 |
| 4 | 17.612초 | 6.024초 | 2.915초 | 2.043초 |

- 종료 후 10초 이내에 새 알림이 수락된 횟수는 지난 실험 4/4회, 이번 실험 0/4회였다. 중앙값은 8.871초에서 16.993초로 8.122초 늘었다. 이 차이에는 의도적으로 둔 대기와 별도 JVM에서 증빙 등록 명령을 실행하는 시간이 포함된다. 실제 증빙 확보 시간에 따라 대기는 더 길어질 수 있다.
- 생성 요청부터 새 알림 수락까지 중앙값은 16.966초, 등록 명령부터는 2.189초, 기존 건의 수락 확정을 MySQL에서 확인한 뒤부터는 0.962초였다. 등록 명령과 별도로 약 10ms 간격으로 MySQL을 조회했다. 마지막 미확정 조회 시작부터 최초 확정 조회 완료까지의 폭은 12.8~19.7ms여서 실제 커밋 시각은 그 안에 있다.
- 매회 정상 30건, 미확정 1건, 장애 직후 신규 1건, 후속 1건을 검증했다. 전체 132건 중 신규 수락 지연 측정 대상은 네 건이다. 모의 호출·고유 수락·DB 영수증이 일치했고 유실·재발송·중복 수락·관측된 조기 커밋은 모두 0건이었다. 동시 조회는 총 1,709,563건, 종료 명령 직후부터 신규 수락 관측까지 450,493건 성공했다.

**어디서 기다렸나**

[준비형 FCM 리스너](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignDelivery.java)는 기존 건의 상태가 `ACCEPTANCE_UNKNOWN`이면 공급자를 호출하기 전에 영수증 대기 처리를 요청한다. [오류 처리기](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedFcmAcceptancePause.java)는 리스너 컨테이너를 일시 정지하고 2초 간격으로 [MySQL 재개 조건](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignBatches.java)을 확인한다. 이번에는 31번째 알림에 수락 증빙을 등록해 처리를 재개했다. [Spring Kafka 3.3.16의 컨테이너 일시 정지](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html)와 [레코드 단위 커밋](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/message-listener-container.html)을 참고했다.

| 관측 시점 | 31번째 알림 | 32번째 알림 | 커밋 오프셋 | 끝 오프셋 |
|---|---|---|---:|---:|
| 종료 직전 | 수락 미확정 | 생성 전 | 30 | 31 |
| 대기 Worker 인계 후 증빙 보류 | 수락 미확정 | 발행 완료, 선점 없음 | 30 | 32 |
| 31번째 증빙 등록 후, 32번째 성공 응답 전 | 수락 확정 | 모의 수락 완료, MySQL 영수증 없음 | 31 | 32 |
| 32번째 처리 완료 | 수락 확정 | 수락 확정 | 32 | 32 |
| 33번째 처리 완료 | 수락 확정 | 수락 확정 | 33 | 33 |

32번째의 모의 영수증 동기 쓰기가 끝난 직후 시간을 기록했다. 성공 응답을 보내기 전 커밋 31, 신규 건의 선점 한 번, MySQL `PENDING`과 빈 영수증을 확인했다. 이 확인에 걸린 시간은 신규 수락 시간에 포함하지 않았다. 31번째를 다시 발송하지 않았고 원래 담당자를 재시작하지 않았다.

이번 검증 범위는 단일 파티션의 준비형 모의 FCM 캠페인이다. 실제 FCM 수락, 단말 수신, 별도 실시간 알림 경로의 지연은 측정하지 않았다. 기존 오프셋 보존 정책과 앱 기본값은 유지했다.

### 캠페인 수락 미확정 중 실시간 알림 처리

2026-12-15에 [같은 파티션의 후속 캠페인이 멈춘 실험](#같은-파티션의-미확정-알림-뒤에-접수한-신규-알림)에 실시간 알림을 추가했다. **캠페인 영수증을 등록하기 전에 HTTP Mock이 실시간 알림 384건을 모두 수락했다. 각 구간에서 MySQL 기록과 Kafka 커밋까지 확인했다.** [실험 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) · [실시간 계측과 검증](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyRealtimeProbe.java) · [회차별 시간과 오프셋](experiments/prepared-fcm-local-realtime-2026-12-15.json)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 preparedFcmRealtimeTrial --fail-fast
```

- 로컬 macOS에서 기존 변경을 포함한 `8e67372` 작업 폴더의 사본으로 4회 새로 실행했다. Java 21과 Gradle 8.14.5를 사용했다. 매회 MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11을 새로 시작하고 두 경로가 공유했다.
- 준비형 캠페인은 Worker JVM 두 개가 모의 FCM 한 곳을 사용했다. 각 Worker의 영수증 경로를 분리했다. 단일 파티션, 세션 8초, 하트비트 500ms, 두 Worker의 Kafka 연결에만 편도 50ms 지연을 추가했다. 대기 Worker에 캠페인 조회 8개를 동시에 유지했다.
- 실시간 알림은 별도 JVM 한 개에서 `POST /notifications` → MySQL Outbox → Kafka 요청 토픽 3개 파티션 → 컨슈머 1개 → 로컬 HTTP Mock으로 처리했다. Kafka에 직접 연결했다. Redis의 초당 10건 중 실시간에 8건을 배정했다. 클라이언트 한 개가 요청을 최소 160ms 간격으로 보냈다. 목표 속도는 초당 6.25건이었다.
- 정상 캠페인 30건 처리 후 실시간 8건을 예열하고 각 구간마다 32건을 보냈다. 31번째 캠페인의 모의 FCM 수락 직후 응답을 끊었다. 담당 Worker가 증빙을 기다리는 동안 실시간 처리를 확인하고 10초 더 할당 상태를 관찰한 후 그 JVM만 강제 종료했다. 32번째 캠페인 발행 후 인계가 끝나기 전, 인계 후 증빙 등록 전에도 실시간 검증을 마쳤다. 인계 후 최소 6초간의 보류 시간에 실시간 검증 시간이 포함된다. 31번째 증빙으로 복구하고 33번째까지 처리한 다음 마지막 구간을 측정했다.

**구간별 결과**

각 구간의 4회 원자료 128개를 합쳐 백분위수를 구했다. 정렬 후 `ceil(0.95 × N)`번째 값을 p95로 사용했다. API는 요청 시작부터 202 응답 본문을 읽을 때까지, 수락은 같은 시작점부터 HTTP Mock이 영수증 파일을 동기 저장할 때까지다. 테스트 클라이언트와 Mock은 같은 JVM의 단조 시계를 썼다. 시간 단위는 ms다. 50ms 기준은 API p95에만 적용했다.

| 구간 | 캠페인 커밋 / 끝 | 실시간 누적 커밋 합계¹ | API p50 | API p95 | 50ms 이내 회차 | 수락 p95 | 수락 최장 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 정상 | 30 / 30 | 40 | 13.30 | 48.78 | 3/4 | 590.08 | 750.69 |
| 담당 Worker 대기 | 30 / 31 | 72 | 12.96 | 34.69 | 4/4 | 520.57 | 606.63 |
| 담당 Worker 종료 후 인계 중 | 30 / 32 | 104 | 12.19 | 34.17 | 4/4 | 513.13 | 644.64 |
| 인계 후 증빙 대기 | 30 / 32 | 136 | 11.52 | 33.16 | 3/4 | 441.01 | 524.11 |
| 복구 후 | 33 / 33 | 168 | 11.64 | 40.11 | 2/4 | 515.43 | 551.19 |

¹ 회차당 예열 8건을 포함했다. 각 구간이 끝날 때 실시간 요청 토픽의 세 파티션 모두 커밋과 끝 오프셋이 일치했다. 캠페인은 각 측정 구간 전후의 커밋과 끝 오프셋을 대조했다.

**회차별 API p95 / 수락 p95 (ms)**

| 회차 | 정상 | 담당 Worker 대기 | 인계 중 | 인계 후 증빙 대기 | 복구 후 |
|---|---:|---:|---:|---:|---:|
| 1 | 48.78 / 663.43 | 22.49 / 571.32 | 36.25 / 502.06 | 30.72 / 445.74 | 51.18 / 534.86 |
| 2 | 21.39 / 467.24 | 28.44 / 458.93 | 43.94 / 627.41 | 25.22 / 402.31 | 51.36 / 481.40 |
| 3 | 94.45 / 531.83 | 42.52 / 515.23 | 34.17 / 513.13 | 49.19 / 487.37 | 26.84 / 485.02 |
| 4 | 38.80 / 665.98 | 45.30 / 538.42 | 24.36 / 499.75 | 58.03 / 425.03 | 31.00 / 524.95 |

**지연과 처리 순서**

- 미확정 상태의 세 구간을 합친 실시간 384건에서 API p95는 34.17ms, 영수증 저장까지 p95는 508.44ms였다. 50ms를 넘긴 API 요청은 6건이고 최장은 97.69ms였다. 32건씩 나눈 12개 구간 중 11개가 API p95 기준을 충족했다. 4회차 인계 후 증빙 대기 중에는 2건이 50ms를 넘어 p95가 58.03ms였다.
- 같은 수의 캠페인 Worker가 살아 있는 구간끼리 비교했다. 담당 Worker 대기와 정상, 인계 후 대기와 복구 후를 각각 비교하면 API p95가 높아진 회차는 모두 2/4회였다. 정상과 복구 후에도 기준을 넘긴 회차가 있었다. 실시간 경로가 캠페인 증빙을 기다리는 현상은 없었다. 실험 순서를 고정했고 구간당 표본이 작아 지연 차이의 원인을 특정하기 어렵다.
- 반면 같은 파티션의 32번째 캠페인은 담당 Worker 강제 종료부터 모의 FCM 수락까지 17.837·16.423·17.297·16.667초가 걸렸다. 중앙값 16.982초로 10초 이내는 0/4회였다. 대기 Worker가 31번째를 읽은 뒤 의도적으로 6.014~6.093초간 증빙 등록을 보류했다. 보류 중 32번째 선점은 없었고 커밋은 30을 유지했다. 31번째 수락을 확정한 뒤 32번째 응답을 내보내기 전 커밋 31, 응답 후 32, 후속 처리 후 33을 확인했다.
- 캠페인 132건과 실시간 672건(예열 32건 포함)에서 유실·추가 호출·중복 수락은 각 0건이었다. 실시간은 알림 ID와 공급자 멱등 키가 일치하는지, 영수증 파일과 MySQL에 같은 공급자 메시지 ID가 남았는지 확인했다. 한 번 발행한 Outbox와 한 번 성공한 발송 시도를 확인했고 재시도와 DLQ 토픽의 끝 오프셋은 모두 0이었다.

[수락 미확정 처리기](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedFcmAcceptancePause.java)는 해당 리스너 컨테이너에 `pause()`를 호출한다. [실시간 Worker](../src/main/java/dev/jinhyeon/notificationlab/worker/NotificationWorker.java)는 [별도 요청 토픽과 그룹](../src/main/java/dev/jinhyeon/notificationlab/config/TrafficRouting.java)을 사용한다. [Spring Kafka 3.3의 컨테이너 일시 정지 범위](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html)를 확인하고 [Kafka 3.9.2 Admin API](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/admin/Admin.html)로 그룹별 커밋과 파티션별 끝 오프셋을 조회했다.

실시간 발송량이 예약 한도보다 낮고 두 공급자 경로가 분리된 로컬 실험이다. 두 경로가 같은 외부 공급자 한도를 소진하거나 공유 DB가 포화된 상황, 실제 FCM 수락, 단말 도착은 검증하지 않았다. 다음 실험 후보는 API 응답에 50ms 넘게 걸린 요청을 대상으로 DB 연결 획득·트랜잭션 커밋 시간과 HTTP 왕복 시간을 함께 기록해 지연이 생긴 구간을 찾는 것이다.

### 실시간 API 50ms 초과 요청의 JDBC 시간

2026-12-15에 [앞선 로컬 실험](#캠페인-수락-미확정-중-실시간-알림-처리)의 다섯 구간을 같은 순서로 4회 반복했다. 실시간 API가 50ms를 넘은 요청에서 연결 획득과 커밋이 각각 얼마나 걸렸는지 확인했다. [요청별 원자료](experiments/prepared-fcm-local-realtime-jdbc-2026-12-15.json) · [실시간 테스트 JVM](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeAdmissionProcess.java) · [클라이언트 측 대조](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyRealtimeProbe.java)

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 -PpreparedFcmRealtimeTiming=true preparedFcmRealtimeTrial --fail-fast
```

- 기존 로컬 변경을 포함한 `8e67372` 사본에서 Java 21, Gradle 8.14.5, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11을 사용했다. 캠페인 Worker JVM 2개와 별도 실시간 JVM 1개가 같은 DB와 브로커를 썼다. 캠페인 Worker 연결에만 Kafka 편도 50ms 지연을 추가했다. 세션 8초, 하트비트 500ms, 캠페인 동시 조회 8개를 유지했다.
- 실시간은 1개 클라이언트로 최소 160ms 간격을 두고 합성 알림을 보냈다. 매회 예열 8건 이후 정상, 담당 Worker의 수락 미확정 대기, 담당 Worker 강제 종료 후 인계 중, 인계 후 증빙 대기, 복구 후에 각각 32건을 접수했다. 4회 합계 672건에서 예열 32건은 정합성 확인에만 포함했다.
- 계측은 위 옵션을 켠 실시간 테스트 JVM에서만 동작한다. [기존 JDBC 계측](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/DeliveryTiming.java)을 [접수 트랜잭션](../src/main/java/dev/jinhyeon/notificationlab/outbox/SubmissionService.java)에 적용했다. 요청별로 연결 획득·커밋·반환 각 1회, SQL 실행 4회와 롤백 0회를 검증했다. SQL 실행 순서는 알림 INSERT, 역할 UPDATE, 발송 작업 INSERT, Outbox INSERT다.
- 클라이언트는 HTTP 요청 시작부터 202 응답 본문 수신까지, 실시간 앱은 서블릿 필터에서 하위 처리를 호출하고 돌아오기까지 측정했다. 각 JVM에서 잰 **경과 시간**을 합성 요청 순번으로 대응했다. 알림 ID·멱등 키·수신자·본문·SQL 원문은 타이밍 기록에 남기지 않았다. 클라이언트 왕복과 서블릿 구간의 차이에는 클라이언트 처리, 서버 진입 전 대기, 응답 전송, 측정 경계 차이가 섞인다.

**API p95와 50ms 초과 횟수**

단위는 ms다. 구간별 합산 p95는 매회 32건씩 총 128건을 정렬해 `ceil(0.95 × N)`번째 값을 사용했다. 50ms를 초과한 개별 요청 수와 회차별 p95 충족 횟수를 구분했다.

| 구간 | 직전 합산 p95 | 계측 합산 p95 | 계측 1 / 2 / 3 / 4회 p95 | p95 50ms 이하 회차 | 50ms 초과 요청 |
|---|---:|---:|---:|---:|---:|
| 정상 | 48.78 | 43.79 | 65.81 / 49.14 / 42.78 / 38.43 | 3/4 | 5 |
| 담당 Worker 대기 | 34.69 | 118.60 | 46.66 / 192.87 / 143.34 / 34.32 | 2/4 | 17 |
| 담당 Worker 종료 후 인계 중 | 34.17 | 40.23 | 25.81 / 54.87 / 47.02 / 31.27 | 3/4 | 4 |
| 인계 후 증빙 대기 | 33.16 | 61.47 | 45.67 / 144.75 / 90.35 / 43.95 | 2/4 | 9 |
| 복구 후 | 40.11 | 52.12 | 124.81 / 48.52 / 42.36 / 36.49 | 3/4 | 8 |

미확정 세 구간 384건의 합산 API p95는 직전 34.17ms에서 이번 76.47ms로 관측됐다. 12개 구간 중 7개에서 p95 50ms 이하를 충족했다. 미확정 중 요청부터 HTTP Mock 영수증 동기 저장까지 p95는 657.73ms였다. 이번에는 서블릿 필터, JDBC 프록시, 요청별 시간 기록이 추가됐다. 실험 순서도 고정돼 있어 회차 간 차이를 장애나 계측만의 영향으로 해석하기 어렵다.

**같은 요청 안에서 본 지연**

예열을 뺀 640건 중 43건이 50ms를 초과했다. 전체 API p95는 64.848ms로 50ms 목표를 충족하지 못했다. 직전에는 16건이 넘었고 p95는 38.80ms였다. 아래는 각 요청의 왕복 시간을 기준으로 나눈 두 집단의 분포다. 단위는 ms다.

| 범위 | 50ms 이하 597건 p50 | p95 | 50ms 초과 43건 p50 | p95 | 초과 집단 최장 |
|---|---:|---:|---:|---:|---:|
| 클라이언트 왕복 | 15.179 | 38.430 | 86.800 | 288.065 | 503.342 |
| 서블릿 필터 안 | 13.913 | 34.988 | 81.774 | 197.375 | 500.117 |
| 접수 트랜잭션 | 11.994 | 31.886 | 74.798 | 184.962 | 492.637 |
| 계측한 JDBC 호출 합계 | 11.370 | 31.338 | 73.718 | 183.379 | 484.667 |
| 연결 획득 | 0.008 | 0.131 | 0.013 | 3.343 | 5.462 |
| SQL 실행 4회 합계 | 5.510 | 14.745 | 29.126 | 107.792 | 351.595 |
| 커밋 | 3.419 | 11.440 | 24.632 | 79.485 | 95.314 |
| 자동 커밋 상태 조회·변경 | 1.772 | 5.853 | 11.628 | 40.149 | 59.871 |
| 풀 반환 | 0.016 | 0.040 | 0.027 | 0.186 | 0.440 |
| 준비·구문 닫기 등 나머지 JDBC | 0.341 | 0.691 | 0.561 | 2.860 | 6.542 |
| 왕복과 서블릿 측정값의 차이 | 1.186 | 3.399 | 3.533 | 28.647 | 114.976 |

서블릿 안에 접수 트랜잭션이, 그 안에 JDBC 호출이 포함된다. 위 표의 포괄 구간과 세부 구간을 중복 합산하지 않았다. 요청별 비중은 같은 요청에서 측정한 값으로 계산했다.

| 회차 | 50ms 초과 | 해당 건의 연결 획득 최장(ms) | JDBC 합계가 왕복의 절반 초과 | SQL 실행 + 커밋이 절반 초과 | 커밋만으로 절반 초과 |
|---|---:|---:|---:|---:|---:|
| 1 | 10 | 2.230 | 9 | 8 | 2 |
| 2 | 20 | 3.573 | 20 | 17 | 1 |
| 3 | 10 | 5.462 | 10 | 10 | 0 |
| 4 | 3 | 0.009 | 3 | 3 | 0 |

**왕복 시간이 긴 네 요청 (ms)**

| 회차 | 구간 | 구간 내 순번 | 왕복 | 연결 획득 | SQL 실행 | 커밋 | 자동 커밋 상태 | JDBC 합계 | 왕복 − 서블릿 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 담당 Worker 대기 | 5 | 503.342 | 0.016 | 351.595 | 85.651 | 41.981 | 484.667 | 3.225 |
| 2 | 정상 | 5 | 331.572 | 0.034 | 194.800 | 95.314 | 25.757 | 316.800 | 5.115 |
| 1 | 복구 후 | 8 | 288.065 | 0.009 | 59.248 | 19.803 | 5.584 | 85.297 | 114.976 |
| 2 | 인계 후 증빙 대기 | 23 | 226.022 | 0.005 | 58.621 | 7.874 | 59.871 | 127.289 | 28.647 |

**어디를 먼저 조사할까**

1. 연결 풀 크기를 우선 변경할 근거는 약하다. 50ms를 넘은 43건 중 연결 획득은 최장 5.462ms였다. 다른 시간을 그대로 두고 각 요청에서 획득 시간만 전부 빼도 42건은 여전히 50ms를 넘는다. 이 계산은 관측값의 산술 비교다.
2. 초과 요청 43건 중 42건은 계측한 JDBC 호출이 왕복의 절반을 넘었다. 50ms 이하에서도 591/597건이어서 이 비율만으로 원인을 판정하기 어렵다. 두 집단의 SQL 실행 합계 중앙값은 5.510ms와 29.126ms, 커밋 중앙값은 3.419ms와 24.632ms였다. 초과 요청의 왕복 시간을 합산하면 SQL 실행 41.3%, 커밋 26.7%, 자동 커밋 상태 조회·변경 13.0%, 연결 획득 0.31%였다.
3. 초과 요청에서 네 SQL 중 가장 오래 걸린 호출은 알림 INSERT 17건, 역할 UPDATE 4건, 발송 작업 INSERT 5건, Outbox INSERT 17건으로 나뉘었다. 왕복 503.342ms인 요청에서는 Outbox INSERT가 274.345ms였고, 331.572ms인 요청에서는 알림 INSERT가 134.275ms였다. 반면 288.065ms인 요청의 JDBC 합계는 85.297ms였고, 서블릿 내부에서 접수 트랜잭션 밖에 85.035ms가 걸렸다.
4. [Spring JDBC 6.2.19의 트랜잭션 처리](https://github.com/spring-projects/spring-framework/blob/v6.2.19/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java)와 [HikariCP 6.3.3의 연결 획득](https://github.com/brettwooldridge/HikariCP/blob/HikariCP-6.3.3/src/main/java/com/zaxxer/hikari/pool/HikariPool.java)을 기준으로 해석했다. 연결 획득에는 연결 검사 등이, SQL과 커밋 호출에는 드라이버·통신·스케줄링 시간도 포함될 수 있다. 이번 측정으로 MySQL 내부 잠금이나 디스크 대기 시간을 분리할 수 없다. 다음 후보는 [기존 DB 대기 관찰 방식](S7_API_DB_OBSERVATION.md)을 적용해 같은 연결의 SQL·커밋 구간과 겹치는 MySQL 대기를 확인하는 것이다.

**발송 정합성**

캠페인 수락 미확정 중 보낸 실시간 알림 384건 모두 증빙 등록 전에 HTTP Mock 수락, MySQL 기록과 Kafka 커밋을 확인했다. 매회 실시간 커밋 합계는 40 → 72 → 104 → 136 → 168로 진행했고 세 파티션별 끝 오프셋과 일치했다. 재시도·DLQ 추가는 0건이었다. 캠페인 커밋은 증빙 등록 전 30에서 멈췄다가 등록 후 31, 신규 건과 후속 처리 후 32와 33으로 진행했다. 증빙 등록을 최소 6초 보류한 조건에서 담당 Worker 종료부터 32번째 캠페인의 모의 FCM 수락까지 중앙값은 16.698초였다. 캠페인 132건과 실시간 672건에서 유실·추가 호출·중복 수락을 관찰하지 않았다. 로컬 모의 공급자 수락까지 검증했으며 실제 FCM과 기기 도착은 확인하지 않았다.

### 실시간 API 50ms 초과 요청의 MySQL 대기

2026-12-15에 [직전 JDBC 계측](#실시간-api-50ms-초과-요청의-jdbc-시간)과 같은 로컬 장애 시나리오를 4회 반복했다. **앱에서 가장 긴 구간은 SQL 네 번의 호출이었고, MySQL 안에서는 커밋이 더 길었다.** 행 잠금 대기는 관찰되지 않았다. 바이너리 로그 동기화가 일부 긴 커밋에 크게 기여했지만, 50ms를 넘긴 요청 대부분에서 다른 구간도 함께 길어졌다. [원시 시간과 집계](experiments/prepared-fcm-local-realtime-mysql-2026-12-15.json)

```bash
./gradlew --offline --no-daemon --console=plain --max-workers=3 -PpreparedFcmRealtimeMysql=true preparedFcmRealtimeTrial --fail-fast
```

- [테스트 전용 관찰기](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservation.java) 옵션을 켜면 기존 JDBC 계측과 MySQL 계측이 같이 동작한다. 앱 코드와 기본 설정은 변경하지 않았다. 공유 MySQL 8.4.8에서 `log_bin`, `sync_binlog`, `innodb_flush_log_at_trx_commit`은 모두 1이었다. Kafka 4.0.2와 Redis 7.4.11을 함께 사용했다.
- 캠페인 Worker 두 개의 세션은 8초, 하트비트는 500ms, Kafka 편도 지연은 50ms였다. 대기 Worker에 클라이언트 8개가 캠페인 조회를 반복했다. 캠페인 31번의 모의 FCM 응답을 유실시키고 담당 Worker를 강제 종료했다. 대기 Worker가 인계한 뒤 최소 6초간 수락 증빙을 보류했다.
- 별도 실시간 앱은 같은 MySQL과 브로커를 사용했다. 요청 클라이언트 1개가 최소 160ms 간격으로 `POST /notifications`를 보냈다. 예열 8건 뒤 정상, 담당 Worker 증빙 대기, 인계 중, 인계 후 증빙 대기, 복구 후에 각각 32건을 보냈다. API 시간은 클라이언트 요청 시작부터 202 응답 본문 수신까지다. HTTP Mock 영수증 시간은 별도다.
- 예열 32건을 뺀 640건의 p95는 **152.647ms**, 캠페인 미확정 중 384건은 **146.160ms**였다. 두 집단에서 각각 178건, 100건이 50ms를 넘었다. 직전 JDBC 계측의 640건은 p95 64.848ms, 50ms 초과 43건이었다. 이번에는 대기 계측과 별도 관찰 연결 두 개를 추가했고 회차별 변동도 컸다. 차이를 전부 서비스 지연 증가 또는 계측 비용으로 돌릴 수 없다.

| 회차 | API p95 (ms) | 50ms 초과 / 160건 | 초과 중 이력 일치 | 서버 SQL 4개 | 서버 커밋 | 직접 쓰기·동기화 |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 219.367 | 79 | 74 | 12.3% | 14.9% | 7.0% |
| 2 | 113.524 | 37 | 37 | 14.8% | 19.3% | 12.8% |
| 3 | 131.782 | 41 | 41 | 10.0% | 19.8% | 11.4% |
| 4 | 69.009 | 21 | 20 | 12.0% | 22.8% | 13.1% |

비율은 이력이 일치한 초과 요청의 API 시간 합계가 분모다. 직접 쓰기·동기화는 서버 SQL과 커밋 안에 포함된다. 각 지표의 p95는 요청별 원시 시간에서 따로 계산했다.

**요청과 MySQL 이력을 연결한 방법**

1. 실시간 앱이 빌린 물리 연결의 ID로 MySQL 스레드를 찾았다. JDBC 호출이 관찰 쿼리 전후에 그대로 진행 중일 때만 [현재 잠금 대기](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-data-lock-waits-table.html)의 요청 스레드와 현재 문장·대기를 확인했다. 20ms 간격으로 최대 8개 표본을 요청별로 보관했다. 같은 대기가 여러 표본에 담길 수 있어 횟수나 시간 합계에는 더하지 않았다.
2. 별도 연결에서 JDBC 커밋 직후 [완료 문장 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-statements-history-table.html) 16칸을 비동기로 확인했다. 알림 INSERT, 역할 UPDATE, 발송 작업 INSERT, Outbox INSERT, COMMIT 순서로 같은 스레드에 연속된 새 문장 다섯 개가 한 묶음일 때만 연결했다. SQL 본문·수신자·연결 ID는 결과에 넣지 않았다.
3. [완료 대기 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-history-table.html) 64칸에서 해당 문장의 이벤트 범위 안에 전부 들어간 파일 대기만 [연산 종류](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-current-table.html)별로 집계했다. [문장 시간](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-statements-current-table.html)과 대기의 `TIMER_WAIT`은 피코초를 10억으로 나눠 ms로 환산했다. 백그라운드 스레드나 다른 세션의 I/O는 귀속하지 않았다. 이 수치는 물리 디스크 자체의 지연을 나타내지 않는다.
4. 640건 중 634건에서 이력이 일치했다. 읽기가 늦었거나 이력이 비어 있던 3건과 문장 순서가 유일하게 식별되지 않은 3건은 모두 50ms 초과였다. 이 6건은 전체 API·JDBC 통계에 포함하고 MySQL 비교에서 제외했다. 연결 재사용을 고려한 순서 기반 대조라 영구적인 트랜잭션 식별에는 한계가 있다.

**행 잠금 확인**

- 별도 `apiSessionProbe` 대조 실험에서 Outbox에 200ms 동안 갭 잠금을 걸었다. 네 번째 INSERT가 271.694ms 걸렸다. 한 대기 관계가 8개 표본에서 확인됐다. 커밋 완료 후 앱 쪽만 지연시킨 경우 대기 관계는 0개였다.
- 본 실험은 잠금을 주입하지 않았다. 4회 모두 관찰 기간의 서버 전체 `Innodb_row_lock_waits`와 `Innodb_row_lock_time` 증가량이 각각 0건, 0ms였다. 예열 제외 208개 유효 표본에서 실시간 연결의 행 잠금 대기는 0개였다. 50ms 초과 178건 중 107건의 표본 137개가 여기에 포함됐다. 초과 요청의 20ms 이상 JDBC 관찰 대상 호출 207개 중 91개를 표본으로 잡았다. 현재 대기 표본만으로 짧은 대기까지 배제하기 어렵다.
- 예열 포함 현재 상태 조회 825회 중 JDBC 호출이 이미 끝나거나 바뀐 613회는 버렸다. 유효 표본은 예열 4개와 측정 208개였다. 관찰 쿼리 자체도 최장 461.430ms 걸렸다. 이 값은 별도 연결에서 잰 시간이다.

**어디서 길어졌나**

아래는 이력 대조에 성공한 요청만 비교한 값이다. 단위는 ms다. 파일 대기가 없으면 0으로 포함했다. JDBC와 서버 시간의 차이는 요청마다 먼저 계산했다.

| 구간 | 50ms 이하 462건 중앙값 | p95 | 50ms 초과 172건 중앙값 | p95 |
|---|---:|---:|---:|---:|
| API 왕복 | 25.582 | 45.736 | 75.543 | 237.961 |
| 앱에서 본 SQL 실행 4회 | 9.196 | 20.826 | 30.811 | 109.405 |
| MySQL 내부 SQL 실행 4회 | 2.863 | 8.329 | 7.794 | 41.543 |
| SQL 호출과 서버 실행의 차이 | 5.669 | 13.790 | 20.782 | 82.523 |
| 앱에서 본 커밋 | 5.605 | 14.771 | 19.255 | 60.714 |
| MySQL 내부 커밋 | 4.128 | 12.366 | 15.031 | 53.697 |
| 커밋 호출과 서버 실행의 차이 | 1.157 | 3.706 | 3.644 | 15.932 |
| SQL·커밋 중 파일 쓰기·동기화 합계 | 2.255 | 7.323 | 7.327 | 33.539 |
| 위 합계 중 바이너리 로그 쓰기 | 0.032 | 0.142 | 0.042 | 0.382 |
| 위 합계 중 바이너리 로그 동기화 | 2.122 | 6.314 | 5.934 | 33.432 |
| JDBC 자동 커밋 상태 조회·변경 | 3.277 | 9.039 | 10.636 | 64.046 |

- **SQL 호출** — 초과 요청 전체 178건에서 네 SQL의 JDBC 합계가 가장 큰 구간인 경우는 114건, 커밋은 43건이었다. 이력이 일치한 172건에서 앱이 잰 SQL 합계가 커밋보다 긴 경우는 127건이었다. 이 중 78건은 MySQL 내부에서 순서가 뒤집혔다. 서버 SQL 합계만 50ms를 넘긴 경우는 5건이었다. 서버에서 커밋을 제외하고 가장 오래 걸린 문장은 알림 INSERT 105건, 역할 UPDATE 16건, 발송 작업 INSERT 17건, Outbox INSERT 34건이었다.
- **커밋과 파일 대기** — 서버 커밋이 SQL 합계보다 긴 경우는 123/172건이었다. 커밋만 50ms를 넘긴 9건 중 4건에서 바이너리 로그 동기화만 50ms를 넘었다. 169건에서 커밋 중 바이너리 로그 쓰기와 동기화가 각각 확인됐다. SQL 중 데이터 파일 쓰기·동기화는 15건, 읽기는 164건이었다. 쓰기·동기화 합계는 초과 요청의 API 시간 합계 중 9.71%였다. 그중 바이너리 로그 동기화가 API 시간의 9.00%, 서버 커밋 시간의 51.1%였다. 50ms 이하 요청에서도 서버 커밋 시간의 53.4%를 차지했다.
- **나머지 시간** — 초과 요청 172건의 API 시간 합계에서 서버 SQL 12.22%, 서버 커밋 17.63%, JDBC와 서버의 차이 33.16%, 네 SQL과 커밋 바깥 36.99%였다. 이 마지막 구간 중 자동 커밋 상태 조회·변경이 API 시간의 17.03%였다. 연결 획득은 API 시간의 0.41%였다. JDBC와 서버의 차이에는 드라이버, 전송, 스케줄링, 계측 시점 차이가 섞인다. 서버 커밋 시간이 JDBC 시간보다 0.576ms 긴 한 건도 차이를 음수 그대로 반영했다.

| 실제 사례 | API 왕복 | 앱 SQL | 서버 SQL | 앱 커밋 | 서버 커밋 | 바이너리 로그 동기화 |
|---|---:|---:|---:|---:|---:|---:|
| 2회차 담당 Worker 대기 8번째 | 251.245 | 43.300 | 19.484 | 123.039 | 105.806 | 98.236 |
| 1회차 인계 후 증빙 대기 1번째 | 633.408 | 321.984 | 72.065 | 20.959 | 16.067 | 3.303 |
| 3회차 정상 7번째 | 737.490 | 86.319 | 39.156 | 118.203 | 71.965 | 53.347 |

표의 단위는 ms다. 첫 사례는 동기화가 서버 커밋 대부분을 차지했다. 두 번째는 SQL 네 번의 JDBC 합계와 서버 시간 사이에 249.919ms 차이가 났다. 세 번째는 자동 커밋 상태 조회·변경 155.033ms와 저장 호출 밖 서블릿 처리 336.901ms도 길었다. 한 원인으로 세 사례를 모두 설명하기 어렵다.

**다음 검증과 정합성**

먼저 완료 이력 수집은 유지하고 20ms 간격의 현재 대기 조회만 켰다 꺼서 관찰 비용을 분리한다. 그 뒤 JDBC 호출별 소켓 대기와 JVM 스레드 정지, 자동 커밋 상태 조회·변경을 같은 요청에서 대조한다. 현재 자료로 인덱스나 풀 크기, 내구성 설정을 변경할 근거는 부족하다.

미확정 중 실시간 384건은 모두 캠페인 증빙 등록 전에 처리됐다. 각 회차에서 캠페인 커밋은 증빙 대기 중 30에 머물렀고 후속 처리 후 33에 도달했다. 실시간 커밋 합계는 40 → 72 → 104 → 136 → 168이었으며 파티션별 끝 오프셋과 일치했다. 캠페인 132건과 예열 포함 실시간 672건에서 Mock 영수증과 MySQL 기록이 모두 일치했다. 유실·추가 호출·중복 수락과 실시간 재시도·DLQ 기록은 0건이었다. 실제 FCM과 단말 도착은 시험하지 않았다.

### 실시간 API의 MySQL 현재 대기 조회 비교

2026-12-15에 [직전 실험](#실시간-api-50ms-초과-요청의-mysql-대기)의 20ms 간격 현재 대기 조회만 켜고 껐다. **조회 없이도 4회 모두 실시간 API p95가 50ms를 넘었다.** 앞 네 회에서 조회를 켰을 때 p95가 낮았지만 뒤 네 회에서는 높았다. 이번 결과로 현재 대기 조회가 지연의 주원인이라고 판단하기 어렵다. [요청별 시간과 대조 결과](experiments/prepared-fcm-local-realtime-polling-2026-12-15.json)

**재현 조건**

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 -PpreparedFcmRealtimePollOrder=1001 preparedFcmRealtimeTrial --fail-fast
# 다음 실행 전에 build/test-results/preparedFcmRealtimeTrial/TEST-*.xml을 별도 경로에 보관한다.
./gradlew --offline --no-daemon --console=plain --max-workers=3 -PpreparedFcmRealtimePollOrder=0110 preparedFcmRealtimeTrial --fail-fast
```

- 각 자리는 순서대로 1회씩이다. 1은 현재 JDBC 호출이 진행 중일 때의 대기·잠금 조회를 켜고 0은 예약 조회를 끈다. [JUnit 5.12.2 반복 회차](https://docs.junit.org/5.12.2/user-guide/index.html#writing-tests-repeated-tests)로 제어한다. 이 옵션은 테스트 전용이다. 기존 `-PpreparedFcmRealtimeMysql=true`만 지정하면 네 번 전부 조회한다.
- 두 조건 모두 [물리 연결과 완료 이력 대조](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservation.java), JDBC 계측, MySQL의 관찰 연결 두 개, 누적 행 잠금 카운터 조회, 문장 16개·대기 64개의 스레드별 이력을 유지했다. 끔에서도 매 요청 후 완료 이력을 읽는다.
- 기존 변경을 포함한 `8e67372` 작업 사본에서 Java 21과 Gradle 8.14.5를 사용했다. Docker에서 보이는 CPU는 10개, 메모리는 약 7.75GiB였다. 매회 독립된 MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11을 사용했다. 키·본문·수신자·연결 ID는 원자료에 포함하지 않았다.
- 캠페인 Worker 두 개의 세션 8초, 하트비트 500ms, Kafka 편도 지연 50ms, 대기 Worker 조회 클라이언트 8개를 고정했다. 31번째 캠페인의 모의 FCM 응답 유실, 담당 Worker 강제 종료, 인계와 증빙 등록 순서를 유지했다. 실시간 클라이언트 한 개가 최소 160ms 간격으로 요청했다.
- 매회 예열 8건 뒤 정상, 담당 Worker 대기, 인계 중, 인계 후 증빙 대기, 복구 후에 32건씩 보냈다. API 시간은 요청 시작부터 202 응답 본문 수신까지다. 미확정 중은 가운데 세 구간이다. p95는 해당 구간의 요청을 모아 오름차순으로 정렬하고 표본 수의 95%를 올림한 순위에서 읽었다.

**실시간 API 결과**

시간 단위는 ms다. 조건별 API 640건 중 캠페인 미확정 중인 요청은 384건이다. 마지막 열은 요청 시작부터 HTTP Mock 영수증 저장까지 걸린 시간이다.

| 현재 대기 조회 | 예열 포함 조회 횟수 | API 중앙값 | API p95 | 50ms 초과 | 미확정 중 p95 | 미확정 중 50ms 초과 | 영수증 p95 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 켬 | 738 | 25.83 | 112.19 | 132 | 97.79 | 62 | 1050.96 |
| 끔 | 0 | 26.23 | 137.46 | 143 | 147.56 | 94 | 1104.54 |

| 회차 | 조회 | 조회 횟수 | API 중앙값 | API p95 | 50ms 초과 / 160 | 미확정 중 p95 | 이력 일치 / 160 | 캠페인 조회 건/초 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 켬 | 170 | 26.41 | 84.70 | 27 | 97.79 | 160 | 3,617 |
| 2 | 끔 | 0 | 23.37 | 126.34 | 35 | 157.56 | 156 | 3,865 |
| 3 | 끔 | 0 | 23.73 | 112.63 | 28 | 166.77 | 156 | 3,225 |
| 4 | 켬 | 175 | 24.80 | 89.61 | 33 | 85.67 | 160 | 3,477 |
| 5 | 끔 | 0 | 32.44 | 143.00 | 50 | 159.16 | 158 | 2,960 |
| 6 | 켬 | 229 | 30.64 | 225.96 | 55 | 153.24 | 156 | 2,263 |
| 7 | 켬 | 164 | 23.20 | 69.31 | 17 | 84.86 | 160 | 3,193 |
| 8 | 끔 | 0 | 28.35 | 129.92 | 30 | 129.92 | 160 | 2,891 |

첫 네 회에서 API p95는 켬 89.613ms, 끔 125.767ms였다. 다음 네 회는 켬 153.235ms, 끔 142.995ms였다. 이웃한 두 회씩 묶어 켬에서 끔을 뺀 p95 차이는 순서대로 -41.635ms, -23.019ms, +82.964ms, -60.611ms였다. 조회를 켠 조건에서도 회차별 p95가 69.313~225.959ms로 달랐다. 6회차에서는 캠페인 조회 처리량도 초당 약 2,263건으로 가장 낮았다. 조회 클라이언트 수가 같아도 완료 처리량은 달라질 수 있다.

**같은 요청에서 비교한 DB 시간**

모든 측정 요청으로 JDBC 구간을 계산했다. 서버 및 JDBC와의 차이는 MySQL 이력이 연결된 켬 636건, 끔 630건만 사용했다. 이력이 늦거나 문장 묶음을 특정할 수 없는 14건은 모두 API 50ms 초과였다. 각 행의 중앙값과 p95는 별도로 계산했다. 파일 시간은 SQL과 커밋에 포함된다.

| 구간 (ms) | 켬 중앙값 | 켬 p95 | 끔 중앙값 | 끔 p95 |
|---|---:|---:|---:|---:|
| JDBC 연결 획득 | 0.01 | 0.90 | 0.01 | 0.07 |
| JDBC SQL 4회 합계 | 9.02 | 50.44 | 9.60 | 58.80 |
| JDBC 커밋 | 5.88 | 32.34 | 5.74 | 31.28 |
| 자동 커밋 상태 조회·변경 | 3.29 | 18.23 | 3.53 | 19.84 |
| MySQL SQL 4회 합계 | 2.91 | 17.29 | 2.95 | 21.18 |
| MySQL 커밋 | 4.47 | 24.82 | 4.27 | 23.33 |
| JDBC SQL·커밋과 서버 시간의 차이 | 6.97 | 39.01 | 7.32 | 37.37 |
| 스레드에서 관측한 파일 쓰기·동기화 | 2.52 | 12.84 | 2.36 | 12.25 |
| 위 합계 중 바이너리 로그 동기화 | 2.36 | 12.33 | 2.14 | 10.61 |

- 두 조건 모두 관찰 기간 중 서버 전체의 InnoDB 행 잠금 대기 횟수와 시간 증가량은 0이었다. 조회 켬에서 측정 요청의 유효 표본은 183개, 행 잠금 대기는 0개였다. 끔에서는 현재 대기를 조회하지 않았다.
- 50ms 초과 요청 중 JDBC SQL과 커밋 합계가 API 시간의 절반을 넘긴 요청은 켬 106/132건, 끔 117/143건이었다. 이력이 일치한 초과 요청에서 JDBC SQL·커밋과 서버 문장 시간 차이의 중앙값은 각각 25.026ms와 25.112ms였다. 드라이버·전송·스케줄링·측정 경계가 섞인 값이다. 바이너리 로그 동기화만 50ms를 넘긴 요청은 양쪽에서 각각 2건이었다.
- 조회 끔에서 API p95가 전체 합산으로 25.273ms 더 길었지만 네 쌍 중 한 쌍은 방향이 반대였다. 조회가 도움이 된다고 결론 낼 근거도 부족하다. 완료 이력 수집 자체의 비용, Mac과 Docker 사이의 자원 경합, AWS에서의 성능 차이는 분리하지 못했다.

**정합성 및 다음 비교**

8회 모두 캠페인 미확정 상태에서 커밋 오프셋은 30, 끝 오프셋은 32였다. 증빙 등록과 후속 처리 후 캠페인은 33까지 커밋했다. 실시간은 매회 168건의 처리 결과가 세 파티션의 끝 오프셋과 일치했다. 캠페인 264건과 예열 포함 실시간 1,344건에서 공급자 호출·고유 Mock 영수증·MySQL 수락 기록을 대조했다. 관측된 유실·추가 호출·중복 수락은 0건이었다. 실시간 재시도와 DLQ 기록도 없었다. 실제 FCM이나 단말 도착은 검증하지 않았다.

[기존 서울 인계 실험](#서울-ec2-대기-worker의-자동-인계)은 Worker 두 개만 EC2에서 실행하고 실시간 성능 비교에 필요한 API와 MySQL은 Mac에 남겼다. 다음 비교에서는 부하 발생기, API, Worker, MySQL, Kafka, Redis와 Mock을 우선 같은 서울 EC2 한 대에 두고 동일한 순서를 사용한다. 이 비교는 호스트 환경 차이를 본다. DB를 다른 호스트로 옮기는 효과는 그다음에 따로 측정해야 한다.

### 서울 EC2와 로컬의 실시간 API 지연 비교

2026-12-15에 [로컬 8회](#실시간-api의-mysql-현재-대기-조회-비교)와 같은 장애 시나리오를 서울 EC2 한 대에서 8회 실행했다. **서울에서도 8회 모두 API p95가 50ms를 넘었다.** 전체 요청의 p95는 Mac 123.25ms, 서울 106.30ms였다. 중앙값은 각각 26.16ms와 62.53ms였다. 50ms를 넘긴 비율은 Mac 21.5%, 서울 74.2%였다. [회차별 측정값과 계산 근거](experiments/prepared-fcm-seoul-realtime-polling-2026-12-15.json)

**시험 조건**

- 기존 변경이 있는 `8e67372` 작업 사본에서 이전 실험과 동일한 빌드의 클래스와 의존성을 사용했다. 전송 전후 SHA-256을 대조했다. Ubuntu 24.04.5 x86_64, OpenJDK 21, Docker 29.10.0을 사용하는 서울 m7i-flex.large 한 대에 앱·Worker·MySQL·Kafka·Redis·모의 공급자·부하 발생기를 함께 띄웠다. Docker가 인식한 CPU는 Mac 10개, 서울 2개였다.
- 서울에서는 JUnit Platform으로 `prepared-fcm-realtime` 태그의 `realtimeNotificationsCompleteWhileCampaignAwaitsReceipt`만 선택했다. JVM 속성 `preparedFcm.kafkaLink`, `preparedFcm.realtimeMysql`, `preparedFcm.realtimeTiming`을 켜고 `preparedFcm.realtimePollOrder`를 `1001` → `0110` 순으로 지정했다. 네 회씩 두 번 실행하는 데 각각 10분 16초, 10분 17초 걸렸다. 같은 테스트를 Gradle로 실행하는 명령은 바로 위 절에 있다.
- 1은 20ms 간격으로 MySQL의 현재 대기 상태 조회를 켠 회차다. 0에서도 요청별 JDBC 계측과 MySQL 완료 이력 조회를 유지했다. 매회 새 DB와 브로커를 사용했다. 캠페인 Worker 두 개에 세션 8초·하트비트 500ms, Kafka 편도 지연 50ms를 적용했다. 31번째 모의 FCM 수락 응답 유실 후 담당 Worker를 강제 종료했다. 대기 Worker의 인계와 증빙 등록 전후에 실시간 알림이 계속 처리되는지 확인했다.
- 실시간 요청은 클라이언트 한 개가 최소 160ms 간격으로 보냈다. 예열 8건을 제외하고 정상·담당 Worker 대기·인계·인계 후 대기·복구 후에 각각 32건을 측정했다. API 시간은 요청 시작부터 HTTP 202 본문 수신까지다. 영수증 시간은 같은 시작점에서 실시간 HTTP Mock의 영수증 저장까지다. 가운데 세 구간이 캠페인 수락 미확정 구간이다.

**같은 시나리오에서 관측한 차이**

시간 단위는 ms다. 행마다 예열을 뺀 640건, 미확정 중에는 384건이다. p95는 각 요청을 합쳐 정렬한 뒤 95% 순위를 올림해 계산했다. 현재 대기 조회 횟수에는 예열도 포함했다.

| 환경 | 현재 대기 조회 | 조회 횟수 | API 중앙값 | API p95 | 50ms 초과 | 미확정 중 p95 | 영수증 p95 | 캠페인 GET/초 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Mac | 켬 | 738 | 25.83 | 112.19 | 132 | 97.79 | 1050.96 | 3,119 |
| Mac | 끔 | 0 | 26.23 | 137.46 | 143 | 147.56 | 1104.54 | 3,224 |
| 서울 | 켬 | 731 | 61.56 | 107.06 | 470 | 98.06 | 786.07 | 1,116 |
| 서울 | 끔 | 0 | 63.94 | 105.63 | 480 | 103.71 | 847.41 | 1,066 |

| 서울 회차 | 조회 | 조회 횟수 | API 중앙값 | API p95 | 50ms 초과 / 160 | 미확정 중 p95 | 이력 일치 / 160 | 캠페인 GET/초 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 켬 | 181 | 62.55 | 101.18 | 120 | 94.83 | 160 | 989 |
| 2 | 끔 | 0 | 56.74 | 97.39 | 104 | 95.67 | 159 | 1,173 |
| 3 | 끔 | 0 | 65.37 | 99.87 | 124 | 99.87 | 158 | 1,093 |
| 4 | 켬 | 180 | 57.38 | 99.37 | 108 | 94.12 | 159 | 1,249 |
| 5 | 끔 | 0 | 68.94 | 106.30 | 137 | 105.63 | 159 | 927 |
| 6 | 켬 | 173 | 62.10 | 118.88 | 120 | 118.88 | 159 | 1,091 |
| 7 | 켬 | 197 | 61.28 | 110.92 | 122 | 96.25 | 159 | 1,139 |
| 8 | 끔 | 0 | 62.50 | 112.33 | 115 | 118.42 | 160 | 1,078 |

서울에서 연속 두 회씩 짝지어 조회를 켰을 때의 API p95에서 껐을 때의 p95를 빼면 차례로 +3.79, -0.50, +12.58, -1.40ms였다. 현재 대기 조회 없이도 50ms 초과가 반복됐다.

**요청 안에서 시간이 걸린 곳**

[서블릿 필터](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeAdmissionProcess.java)가 잰 구간과 [저장 트랜잭션 계측](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/DeliveryTiming.java)을 합성 요청 순번으로 대조했다. 아래 `accept`는 실시간 저장 메서드 `SubmissionService.accept` 호출 전체다. 필터 안에서 이 메서드를 뺀 시간에는 본문 처리, 검증, 컨트롤러와 응답 처리, 스레드 대기가 섞일 수 있다. 각 환경에서 1,280건의 구간별 분포를 계산했다. 중첩 구간과 각 열의 백분위수를 더하면 전체 시간이 되지 않는다.

| 구간 (ms) | Mac 중앙값 | Mac p95 | 서울 중앙값 | 서울 p95 |
|---|---:|---:|---:|---:|
| 클라이언트가 잰 API 전체 | 26.16 | 123.25 | 62.53 | 106.30 |
| API 전체에서 필터 시간을 뺀 차이 | 1.76 | 8.66 | 9.69 | 23.14 |
| 필터 구간 중 accept 밖 | 2.38 | 9.72 | 21.97 | 42.45 |
| accept 전체 | 21.01 | 107.54 | 28.99 | 49.74 |
| JDBC SQL 4회와 커밋 합계 | 15.53 | 92.10 | 19.77 | 31.76 |
| 자동 커밋 상태 조회·변경 | 3.41 | 18.96 | 3.98 | 11.86 |
| API 전체에서 accept 시간을 뺀 차이 | 4.18 | 19.02 | 32.71 | 61.36 |

50ms 초과 요청만 따로 보면 다음과 같다. 절반 초과는 요청별 API 전체 시간과 비교했다. 마지막 열은 요청을 겹치지 않는 아홉 부분으로 나눠 저장 메서드를 제외한 필터 내부 시간이 가장 길었던 건수다. 원자료의 `units.requestBreakdown`에 분할 기준을 기록했다.

| 환경 | 순서 | 50ms 초과 | JDBC SQL·커밋이 절반 초과 | API 중 accept 밖이 절반 초과 | 필터 안 accept 밖이 최장 |
|---|---|---:|---:|---:|---:|
| Mac | 1001 | 123 | 100 | 7 | 7 |
| Mac | 0110 | 152 | 123 | 4 | 8 |
| 서울 | 1001 | 456 | 9 | 304 | 360 |
| 서울 | 0110 | 494 | 8 | 355 | 392 |

- Mac에서 50ms를 넘긴 275건 중 223건, 서울 950건 중 17건은 JDBC SQL과 커밋이 절반을 넘었다. 서울은 659건에서 저장 메서드 호출 바깥 시간이 전체의 절반을 넘었다. 필터 내부에서 저장 메서드 호출을 뺀 구간의 중앙값은 전체 요청 기준 Mac 2.38ms, 서울 21.97ms였다. 현재 계측으로는 요청 본문 검증, 응답 생성, 스레드 대기를 따로 구분할 수 없다.
- 서울에서 [MySQL 이력](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservation.java)이 모두 일치한 1,273건만 서버 시간 비교에 포함했다. 나머지 7건도 API 집계에는 포함했다. 초과 요청 중 이력이 일치한 944건에서 MySQL 문장 4개와 커밋이 API 시간의 절반을 넘긴 경우는 0건, 해당 스레드에서 관측한 파일 쓰기·동기화 합계가 50ms를 넘긴 경우는 0건이었다. [MySQL 8.4 이벤트 시간](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-timing.html)을 ms로 환산했다. 파일 시간은 문장에 포함되며 EBS 자체 지연은 따로 측정하지 않았다.
- 8회 모두 [InnoDB 행 잠금 대기 횟수](https://dev.mysql.com/doc/refman/8.4/en/server-status-variables.html#statvar_Innodb_row_lock_waits)와 누적 대기 시간의 증가량은 0이었다. 조회를 켠 회차의 예열 제외 유효 표본 291개에서도 행 잠금 대기는 관측되지 않았다. 끈 회차의 행 잠금 판단에는 누적 카운터만 사용했다.

| 서울 구간 (ms) | 켬 중앙값 | 켬 p95 | 끔 중앙값 | 끔 p95 |
|---|---:|---:|---:|---:|
| JDBC 연결 획득 | 0.01 | 1.16 | 0.01 | 0.11 |
| JDBC SQL 4회 합계 | 12.53 | 23.79 | 12.52 | 23.11 |
| JDBC 커밋 | 6.71 | 11.03 | 6.77 | 10.80 |
| 자동 커밋 상태 조회·변경 | 3.95 | 10.88 | 4.08 | 12.89 |
| MySQL SQL 4회 합계 | 3.48 | 10.50 | 3.43 | 10.61 |
| MySQL 커밋 | 4.92 | 7.97 | 5.04 | 7.95 |
| JDBC SQL·커밋과 서버 시간의 차이 | 9.71 | 21.57 | 9.84 | 22.15 |
| 스레드에서 관측한 파일 쓰기·동기화 | 3.03 | 5.22 | 3.05 | 5.51 |
| 위 합계 중 바이너리 로그 동기화 | 2.97 | 4.18 | 2.99 | 4.20 |

**호스트 부하와 해석 범위**

- 3~8회차에 [Linux /proc/stat](https://docs.kernel.org/filesystems/proc.html)을 초당 한 번 읽었다. 다섯 측정 구간의 종료 시점에 출력되는 JDBC 묶음을 발견하기 직전의 1초 구간 세 개씩을 사용했다. 1초 표본 90개 모두에서 CPU 사용률이 95% 이상이었다. 전체 표본의 CPU 사용률은 99.86%였고, 실행 중이거나 실행 가능한 스레드는 중앙값 17개였다. 측정기 자체를 포함하며 영수증과 오프셋 확인 시간도 걸칠 수 있다. 이 표본으로 개별 요청의 CPU 대기 시간을 특정할 수 없다.
- [캠페인 조회 부하](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyCampaignReadLoad.java)는 클라이언트 8개가 각각 응답 직후 다음 요청을 보낸다. 같은 동시성에서도 실제 조회 속도는 조건별로 Mac 3,119~3,224건/초, 서울 1,066~1,116건/초였다. OS, CPU, JVM, 저장 장치도 달라 환경 차이 중 한 요소의 효과를 분리할 수 없다.
- 다음 실험에서는 같은 호스트에서 8개 조회 클라이언트를 유지하되 합산 요청률만 제한한 조건을 기존 조건과 교차 비교한다. API p95와 50ms 초과율, 필터 안의 `accept` 외 시간, CPU 여유, 캠페인 인계와 정합성을 함께 확인한다.

**정합성과 정리**

8회가 모두 실행됐고 실패·스킵은 없었다. 캠페인 264건과 실시간 1,344건(예열 64건 포함)의 고유 Mock 영수증과 MySQL 기록이 일치했다. 유실·추가 호출·중복 수락은 0건이었다. 매회 미확정 동안 캠페인 커밋은 30, 로그 끝은 32였고 증빙 확인 후 최종 커밋은 33이었다. 실시간 세 파티션의 커밋 합은 매회 168이었고 재시도·DLQ는 0건이었다. 실제 FCM과 단말 수신은 검증 범위 밖이다.

서울 시간 16시 54분에 기존 인스턴스 한 대를 시작했고 17시 21분에 중지를 확인했다. 결과 회수와 해시 대조 후 서버의 임시 실행 폴더, 2222 리스너와 두 임시 인바운드 규칙을 제거했다. 기존 규칙과 다른 인스턴스의 중지 상태를 확인했다.

### 캠페인 조회 요청률과 실시간 API 지연

2026-12-15에 [직전 실험](#서울-ec2와-로컬의-실시간-api-지연-비교)에서 의심한 캠페인 조회 부하의 영향을 로컬 Mac에서 비교했다. **실시간 API p95는 제한 없음 92.815ms, 합산 초당 최대 400건에서 37.356ms였다.** 첫 실행에선 시간 초과로 한 회차가 중단됐다. 그때 완료한 세 회도 합치면 제한 적용 p95가 69.754ms여서 50ms가 안정적으로 유지되지는 않았다. 시간은 실시간 알림 POST를 시작한 뒤 HTTP 202 본문을 받을 때까지다. [실험 원자료](experiments/prepared-fcm-local-realtime-read-rate-2026-12-15.json)

**바꾼 조건**

- [테스트 조회 클라이언트](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyCampaignReadLoad.java) 8개가 대기 Worker의 같은 캠페인을 계속 조회한다. 기본값 0은 응답 직후 다음 GET을 보낸다. 400은 여덟 클라이언트가 공유하는 상한이다. [Java 21 단조 시계](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/lang/System.html#nanoTime())로 직전 허가에서 최소 2.5ms 경과했는지 확인하고 대기 중에 쓰지 못한 횟수는 이월하지 않는다. HTTP 응답을 기다리는 동안 다른 클라이언트도 허가를 받을 수 있다. 실제 서비스의 요청 제한과 알림 발송 정책은 그대로다.
- 400건/초는 서울의 직전 관측치인 약 1,100건/초보다 충분히 낮은 대조 조건으로 선택했다. 최적값은 측정하지 않았다. 측정한 최소 허가 간격은 2.501375ms였다. 완료율은 성공한 GET 합계를 조회 구간의 총시간으로 나눴다.
- Mac arm64, Java 21, Gradle 8.14.5, Docker 29.9.2(CPU 10개, 메모리 약 7.75GiB)에서 매회 새 MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11을 사용했다. MySQL 현재 대기 조회는 모든 회차에서 0회였다. JDBC 계측과 MySQL 완료 이력 조회는 유지했다.
- 캠페인 Worker 2개, Kafka 세션 8초·하트비트 500ms·편도 추가 지연 50ms를 고정했다. 31번째 캠페인의 모의 FCM 수락 응답을 끊고 담당 Worker를 강제 종료했다. 앞선 알림의 증빙 등록은 대기 Worker가 미확정 상태를 읽은 뒤 최소 6초간 보류했다. 실시간 클라이언트는 160ms 이상 간격으로 요청했다.
- [테스트 옵션](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)은 네 회차에 대한 초당 GET 허가 상한을 [JUnit 5.12.2 반복 순서](https://docs.junit.org/5.12.2/user-guide/index.html#writing-tests-repeated-tests)에 맞춰 받는다. 0 또는 20~9,999 사이 정수를 사용한다. 예열 조건은 10초 안에 조회 100건이다. 단위 테스트와 실험은 진행 중인 작업 사본을 별도 디렉터리에 복사해 실행했다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimePollOrder=0000 -PpreparedFcmRealtimeReadRps=0,400,400,0 preparedFcmRealtimeTrial
# 첫 실행의 테스트 XML을 별도로 보관한 뒤 다음 순서로 실행한다.
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimePollOrder=0000 -PpreparedFcmRealtimeReadRps=400,0,0,400 preparedFcmRealtimeTrial
```

**첫 실행 중단과 재실행 기준**

첫 실행은 3회 통과 후 4회차의 담당 Worker 증빙 대기 구간에서 실시간 알림 검증이 10초를 넘겼다. 예열 8건과 정상 32건은 Mock 영수증·MySQL·Kafka까지 대조했다. 다음 32건은 202 응답을 받았지만 최종 결과를 확정할 수 없었다. 당시에는 영수증 수, Kafka 커밋 합계, 발행한 Outbox 수를 한 조건에서 검사해 어느 값이 부족했는지 기록이 없다. 아래 표는 최초 시도에서 검증까지 끝난 구간만 보여 준다.

| 최초 회차 | 상한 | GET/초 | 예열 제외 검증 건수 | API p95 (ms) | 50ms 초과 | 결과 |
|---|---:|---:|---:|---:|---:|---|
| 1 | 없음 | 2934.42 | 160 | 147.752 | 35 | 통과 |
| 2 | 400 | 322.37 | 160 | 74.608 | 15 | 통과 |
| 3 | 400 | 286.82 | 160 | 170.742 | 36 | 통과 |
| 4 | 없음 | 미집계 | 32 | 281.797 | 29 | 담당 Worker 대기 중 시간 초과 |

[실시간 계측 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyRealtimeProbe.java)에서 같은 조건이 만료되면 당시의 Mock 호출·고유 영수증 수와 직후에 읽은 Kafka 커밋·발행 건수, 해당 구간의 API 응답 시간을 별도로 출력하고 원래 예외를 다시 던지게 했다. 시간 제한과 통과 기준은 유지했다. 앞선 시도는 통째로 분리하고 두 순서 모두 처음부터 다시 실행했다.

**재실행 결과**

0110은 제한 없음 → 400 → 400 → 제한 없음, 1001은 역순이다. 네 회씩 각각 8분 2초, 8분 3초 걸렸다. 예열 8건을 뺀 회차별 160건을 조건마다 640건씩 모아 95% 순위를 올림해 p95를 계산했다. 미확정 구간은 조건별 384건이다. 영수증 p95는 실시간 요청 시작부터 HTTP Mock 파일 기록까지다. 별도 표시가 없는 시간 단위는 ms다.

| 합산 GET 상한 | 실제 GET/초 | CPU 사용률(%) | API 중앙값 | API p95 | 50ms 초과 | 미확정 중 p95 | 영수증 p95 | 기준 충족 회차 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 제한 없음 | 3,756.3 | 96.99 | 24.136 | 92.815 | 126/640 (19.7%) | 82.307 | 845.590 | 0/4 |
| 최대 400 | 327.3 | 51.9 | 8.980 | 37.356 | 21/640 (3.3%) | 29.147 | 573.150 | 3/4 |

| 회차 | 상한 | 실제 GET/초 | CPU 사용률(%) | API p95 | 50ms 초과 / 160 | 미확정 중 p95 | MySQL 이력 일치 / 160 | 인계까지 | 후속 수락까지(초) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 없음 | 2,828.3 | 98.56 | 108.054 | 46 | 83.417 | 160 | 8208 | 16.529 |
| 2 | 400 | 328.0 | 54.24 | 50.158 | 9 | 30.184 | 158 | 8674 | 18.353 |
| 3 | 400 | 328.7 | 48.09 | 32.221 | 3 | 44.715 | 160 | 8663 | 18.178 |
| 4 | 없음 | 4,019.9 | 96.89 | 165.288 | 38 | 165.288 | 157 | 8216 | 17.210 |
| 5 | 400 | 322.9 | 46.65 | 25.071 | 4 | 25.071 | 157 | 8181 | 15.739 |
| 6 | 없음 | 4,167.9 | 95.94 | 61.617 | 18 | 64.106 | 160 | 8846 | 17.730 |
| 7 | 없음 | 4,060.8 | 96.67 | 82.307 | 24 | 112.030 | 160 | 8813 | 17.782 |
| 8 | 400 | 329.7 | 58.02 | 41.297 | 5 | 40.066 | 160 | 8355 | 16.399 |

인계와 후속 수락은 담당 Worker 종료 명령부터 측정했다. 인계 시각은 Kafka 파티션이 대기 Worker에 할당된 시각이다. 후속 캠페인은 앞선 수락 증빙을 등록해야 진행할 수 있다.

| 실행 순서 | 무제한 p95 | 제한 p95 | 무제한 50ms 초과 | 제한 50ms 초과 | 무제한 CPU(%) | 제한 CPU(%) |
|---|---:|---:|---:|---:|---:|---:|
| 0110 | 115.589 | 38.468 | 84 | 12 | 97.67 | 51.12 |
| 1001 | 72.712 | 29.949 | 42 | 9 | 96.3 | 52.71 |

각 순서에서 인접한 두 회를 짝지어 제한 적용 p95에서 제한 없음 p95를 뺀 값은 -57.90, -133.07, -36.55, -41.01ms였다. 총 4쌍 중 4쌍에서 제한 적용 p95가 낮았다.

| 구간 (각 조건 128건) | 무제한 p95 | 제한 p95 | 무제한 50ms 초과 | 제한 50ms 초과 |
|---|---:|---:|---:|---:|
| 정상 | 108.054 | 101.659 | 26 | 10 |
| 담당 Worker 증빙 대기 | 83.417 | 30.184 | 29 | 4 |
| 인계 중 | 55.679 | 37.356 | 8 | 2 |
| 인계 후 증빙 대기 | 112.030 | 18.369 | 29 | 1 |
| 복구 후 | 146.029 | 37.034 | 34 | 4 |

**지연 구간과 해석**

| 구간 | 무제한 중앙값 | 무제한 p95 | 제한 중앙값 | 제한 p95 |
|---|---:|---:|---:|---:|
| API 시간과 필터 시간의 차이 | 1.65 | 7.14 | 0.97 | 4.07 |
| 서블릿 필터 안에서 저장 호출을 제외한 시간 | 2.09 | 6.18 | 1.47 | 3.89 |
| 저장 메서드 전체 | 19.59 | 83.63 | 6.32 | 28.35 |
| JDBC 연결 획득 | 0.01 | 0.09 | 0.01 | 0.03 |
| 자동 커밋 상태 조회·변경 | 3.04 | 18.28 | 1.06 | 4.91 |
| JDBC SQL 4회 합계 | 8.70 | 38.88 | 2.64 | 13.55 |
| JDBC 커밋 | 5.44 | 26.16 | 1.75 | 7.08 |
| JDBC SQL과 커밋의 합계 | 14.92 | 63.91 | 4.50 | 20.42 |
| MySQL SQL 4회 합계 | 2.73 | 13.40 | 1.09 | 5.09 |
| MySQL 커밋 | 4.18 | 20.67 | 1.32 | 5.43 |
| JDBC SQL·커밋과 서버의 시간 차이 | 6.76 | 33.88 | 1.86 | 9.76 |
| 문장에 포함된 파일 쓰기·동기화 | 2.37 | 11.75 | 0.74 | 3.20 |
| 그중 바이너리 로그 동기화 | 2.20 | 11.10 | 0.70 | 2.81 |

- 서버 문장 시간은 MySQL 이력이 일치한 제한 없음 637건과 제한 적용 635건에서 계산했다. 모든 요청을 API 분포에 포함했다. 각 행은 요청별 시간에서 별도로 계산하며 포함 관계인 구간을 더하지 않는다. 서블릿 필터 구간에는 요청 검증과 응답 처리, 스케줄링 대기가 섞일 수 있다.
- API 50ms 초과 중 JDBC SQL·커밋이 절반을 넘긴 경우는 제한 없음 102/126건, 제한 적용 13/21건이었다. InnoDB 행 잠금 대기 횟수와 누적 시간은 두 조건에서 모두 증가하지 않았다.
- Mac 전체의 CPU 사용률은 `top -l 0 -s 1 -n 0`으로 읽었다. 첫 누적 표본은 제외했다. 테스트 출력 시각과 구간 경과 시간으로 추정한 40개 구간에 완전히 들어간 표본 간격을 사용했다. 제한 없음 75개, 제한 적용 69개에서 유휴율을 뺀 사용률을 시간 가중 평균했다. 영수증·커밋 확인과 다른 프로세스도 포함된다. 조회를 줄이면 CPU 사용량과 공유 DB 부하가 함께 바뀌어 지연 감소 중 CPU만의 기여도는 알 수 없다.

**판정과 한계**

- 재실행한 8회에서 제한을 적용한 쪽의 전체 API p95는 59.8% 낮았다. 제한 적용 회차의 p95는 50.158, 32.221, 25.071, 41.297ms로 4회 중 3회가 50ms 이내였다. 정상 구간만 모으면 p95는 101.659ms였다. 제한 적용 후에도 50ms를 넘긴 21건 중 10건이 이 구간에 몰렸다.
- 중단 전 완료분까지 합친 11회에서는 제한 없음 112.030ms(5회·800건), 제한 적용 69.754ms(6회·960건)였다. 이 경우 회차별 기준 충족은 각각 0/5회와 3/6회다. 조건별 표본 수가 다르며 중단된 회차는 포함하지 않았다. 부하를 제한하는 방향은 효과가 있었으나 400건/초 상한을 운영 기본값으로 정할 근거는 부족하다.
- 재실행 8회에서 담당 Worker 종료 전 불필요한 재할당은 없었다. 인계 후 증빙을 등록하기 전까지 캠페인 커밋은 30, 로그 끝은 32였다. 마지막 커밋은 매회 33이었다. 후속 수락까지 10초 이내는 0/8회였다. 이 시간에는 인계 후 최소 6초의 의도적인 대기가 포함된다.
- 위 8회에서 캠페인 264건과 실시간 1,344건(예열 64건 포함)의 Mock 영수증이 MySQL과 일치했다. 유실·중복 수락·추가 호출은 0건이었다. 실시간 Kafka 커밋은 매회 세 파티션 합계 168, 재시도와 DLQ는 0건이었다. 최초 중단 구간의 32건과 실제 FCM 단말 전달은 이 판정 범위에 포함하지 않는다.
- 최종 소스의 단위 테스트 22개와 모의 FCM 복구·트래픽 분리 통합 테스트 9개를 새로 실행해 통과했다. 별도 사본에서는 예열 영수증 8건보다 하나 더 기다리도록 조건만 바꿨다. 예상대로 10초 제한에서 실패하고 `FCM_REALTIME_TIMEOUT`에 호출 8건, 영수증 8건, 직후 커밋 합계 8과 발행 8건이 남았다. Gradle에는 실패 1개와 `--fail-fast`로 건너뛴 1개가 기록됐다. 이 확인에서는 진단 출력과 예외 전파만 검증했다. 최초 중단의 원인은 아직 모른다.
- 앱 동작을 변경하지 않았다. 서울 EC2에서는 이 제한 조건을 아직 시험하지 않았다. [같은 호스트의 200건/초와 400건/초 비교](#캠페인-조회-상한-200건과-400건-비교)를 이어서 진행했다.

### 캠페인 조회 상한 200건과 400건 비교

2026-12-15에 [직전 실험](#캠페인-조회-요청률과-실시간-api-지연)의 400건/초 상한을 절반으로 줄였을 때 같은 Mac에서 실시간 API p95가 50ms 이내로 유지되는지 확인했다. **로컬 캠페인 조회 상한을 초당 200건과 400건으로 바꿔 측정한 8회 모두 실시간 API p95가 50ms 이내였다.** 200건/초에서 전체 p95가 7.608ms 낮았지만, 50ms를 넘긴 요청은 오히려 3건 많았다. 조회 상한을 절반으로 낮추면 긴 지연이 일관되게 줄어든다는 근거는 부족하다. [요청별 시간과 검증 결과](experiments/prepared-fcm-local-realtime-read-200-400-2026-12-15.json)

| 조회 상한/초 | 실제 GET/초 | CPU (%) | API 중앙값 (ms) | API p95 (ms) | 50ms 초과 | 50ms 이내 회차 | 미확정 중 API p95 (ms) | 실시간 Mock 수락 p95 (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 168.3 | 41.22 | 8.198 | 33.427 | 23/640 | 4/4 | 33.797 | 487.274 |
| 400 | 326.6 | 47.30 | 8.214 | 41.035 | 20/640 | 4/4 | 33.146 | 518.627 |

**측정 방법**

- 대기 Worker로 보내는 캠페인 GET만 바꿨다. 8개 클라이언트가 하나의 상한을 공유하며 관측한 최소 허가 간격은 각각 5.004875ms와 2.503667ms였다. 성공한 GET 수를 전체 조회 시간으로 나눠 실제 조회량을 계산했다. 실시간 POST는 클라이언트 한 개가 160ms 이상 간격으로 보냈다. GET 상한은 알림 발송 속도를 제한하지 않는다.
- Mac arm64, Java 21, Gradle 8.14.5, Docker 29.9.2(CPU 10개, 메모리 약 7.75GiB)에서 매회 새 MySQL 8.4.8, Redis 7.4.11, Kafka 4.0.2를 사용했다. 캠페인 Worker 2개와 실시간 Worker 1개, 캠페인 Kafka 편도 추가 지연 50ms·세션 8초·하트비트 0.5초를 유지했다. MySQL 현재 대기 조회는 0회였고 JDBC 시간과 MySQL 완료 이력은 계속 수집했다.
- 캠페인 30건 처리 후 실시간 예열 8건과 정상 32건을 보냈다. 모의 FCM이 31번째 캠페인을 수락한 직후 응답을 끊고 담당 Worker를 강제 종료했다. 종료 전 증빙 대기, 인계 중, 인계 후 증빙 대기, 복구 후에도 실시간 32건씩을 보냈다. API 시간은 POST 시작부터 HTTP 202 본문 수신까지, Mock 수락은 같은 시작점부터 영수증 동기화까지다.
- 예열을 제외한 회차당 160건, 조건별 640건, 조건별 각 구간 128건에서 지연을 정렬해 각각 152번째, 608번째, 122번째 값을 p95로 썼다. 한 회차의 구간별 p95는 32건 중 31번째 값이다. 50ms 기준은 성능 판정에 사용했다. 정합성 테스트의 성공과 별도로 평가했다.
- 호스트 CPU는 `top -l 0 -s 1 -n 0`의 첫 누적 표본을 제외하고 40개 실시간 구간 안에 들어간 표본 간격 68개와 72개로 시간 가중 평균했다. 구간 끝에는 영수증·커밋 검증 시간이 포함되며 Mac의 다른 프로세스도 함께 집계된다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimePollOrder=0000 -PpreparedFcmRealtimeReadRps=200,400,400,200 preparedFcmRealtimeTrial
# 첫 실행의 JUnit XML을 별도로 보관한 뒤 순서를 뒤집는다.
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimePollOrder=0000 -PpreparedFcmRealtimeReadRps=400,200,200,400 preparedFcmRealtimeTrial
```

**회차별 결과**

| 회차 | 상한/초 | 실제 GET/초 | CPU (%) | API p95 (ms) | 50ms 초과/160건 | 정상 p95 (ms) | 재할당 (ms) | 종료부터 후속 수락 (초) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 200 | 168.3 | 49.1 | 37.684 | 7 | 83.614 | 8505 | 17.193 |
| 2 | 400 | 324.0 | 43.72 | 41.006 | 4 | 17.980 | 8285 | 17.744 |
| 3 | 400 | 322.6 | 59.64 | 46.877 | 8 | 45.285 | 8448 | 16.159 |
| 4 | 200 | 166.8 | 46.61 | 33.427 | 6 | 64.567 | 8373 | 17.268 |
| 5 | 400 | 330.2 | 41.96 | 29.832 | 3 | 65.665 | 8265 | 16.707 |
| 6 | 200 | 169.4 | 31.79 | 18.026 | 2 | 15.619 | 8282 | 16.550 |
| 7 | 200 | 168.8 | 37.29 | 32.272 | 8 | 29.265 | 8186 | 16.395 |
| 8 | 400 | 329.7 | 44.32 | 26.015 | 5 | 16.777 | 8484 | 16.515 |

- 앞 4회(8분 30초)의 조건별 p95는 200건/초에서 37.289ms, 400건/초에서 45.509ms였다. 뒤 4회(7분 31초)는 각각 27.237ms와 27.679ms였다. 인접한 두 회차씩 묶으면 200건/초가 3쌍, 400건/초가 1쌍에서 낮았다.
- 직전 400건/초 재실행의 전체 p95는 37.356ms, 정상 p95는 101.659ms였다. 당시 중단 전 완료분까지 포함한 400건/초의 p95는 69.754ms였다. 이번 자료는 새로 실행한 8회만 포함한다. 이전 중단 구간의 32건은 여전히 미확정이다.

**어느 구간에서 50ms를 넘겼나**

| 구간 | 200 API p95 (ms) | 400 API p95 (ms) | 200 초과 건수 | 400 초과 건수 | 200 JDBC SQL·커밋 p95 (ms) | 400 JDBC SQL·커밋 p95 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| 정상 | 62.141 | 43.394 | 7 | 4 | 22.68 | 25.94 |
| 담당 Worker 증빙 대기 | 70.756 | 27.679 | 9 | 2 | 37.35 | 13.83 |
| 인계 중 | 34.885 | 25.351 | 4 | 1 | 18.58 | 15.76 |
| 인계 후 증빙 대기 | 27.209 | 45.412 | 1 | 4 | 12.31 | 19.19 |
| 복구 후 | 19.710 | 61.094 | 2 | 9 | 10.73 | 44.70 |

정상 구간에서 50ms를 넘긴 요청은 200건/초에서 7건, 400건/초에서 4건이었다. 이 중 JDBC SQL·커밋이 API 시간의 절반을 넘긴 요청은 양쪽 모두 4건이었다. MySQL 내부 문장 시간이 절반을 넘긴 요청은 11건 중 0건이었다. 정상 구간의 400건/초 p95는 전보다 낮았지만 5회차에서는 65.665ms였다.

가장 크게 튄 구간은 7회차(200건/초)의 담당 Worker 증빙 대기였다. 32건 중 6건이 50ms를 넘겼다. 6건 모두 MySQL 이력과 연결됐다. JDBC SQL·커밋이 API 시간의 절반을 넘긴 요청은 3건이고, MySQL 내부 문장이 절반을 넘긴 요청은 없었다.

- 구간 p95에 해당하는 32번째 요청은 250.507ms 중 JDBC SQL·커밋이 195.04ms였다. 같은 문장의 MySQL 내부 시간은 65.96ms였다.
- 최장 요청인 25번째는 577.257ms 중 자동 커밋 상태 관련 호출이 182.60ms, 서블릿 필터 안에서 저장 호출을 제외한 시간이 191.79ms였다. MySQL 내부 SQL·커밋은 22.16ms였다.

| 구간 (ms) | 200 중앙값 | 200 p95 | 400 중앙값 | 400 p95 |
|---|---:|---:|---:|---:|
| 저장 호출을 제외한 필터 시간 | 1.48 | 5.32 | 1.42 | 4.55 |
| JDBC 연결 획득 | 0.01 | 0.07 | 0.01 | 0.03 |
| 자동 커밋 상태 조회·변경 | 0.89 | 4.55 | 0.93 | 5.18 |
| JDBC SQL 4회 합계 | 2.23 | 13.13 | 2.39 | 14.40 |
| JDBC 커밋 | 1.51 | 5.38 | 1.62 | 6.19 |
| JDBC SQL 4회와 커밋 합계 | 3.86 | 19.33 | 4.08 | 21.41 |
| MySQL SQL 4회 합계 | 0.96 | 4.89 | 1.01 | 4.93 |
| MySQL 커밋 | 1.20 | 4.23 | 1.32 | 4.65 |
| JDBC SQL·커밋과 서버 문장 합계의 차이 | 1.55 | 9.56 | 1.65 | 10.06 |
| 문장에 포함된 파일 쓰기·동기화 | 0.70 | 2.28 | 0.73 | 2.74 |

아래는 50ms 초과 요청 중 MySQL 문장 5개를 일치시킨 요청만 비교한 값이다. ‘과반’은 해당 시간이 API 시간의 절반을 넘긴 요청 수다. JDBC는 SQL 4회와 커밋을 합쳤다. 차이는 요청별 JDBC 시간에서 MySQL 내부 문장 시간을 뺀 뒤 중앙값을 구했다.

| 상한/초 | 이력 일치/초과 | JDBC 과반 | MySQL 과반 | 파일 쓰기·동기화 과반 | API 중앙값 (ms) | JDBC 중앙값 (ms) | MySQL 중앙값 (ms) | 차이 중앙값 (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 22/23 | 13 | 0 | 0 | 78.95 | 53.80 | 15.59 | 25.96 |
| 400 | 20/20 | 15 | 2 | 0 | 67.61 | 49.21 | 22.94 | 26.75 |

- 전체 API와 JDBC 통계에는 각각 640건을 사용했다. MySQL 내부 통계에는 완료 이력과 연결된 639건과 640건을 사용했다. InnoDB 행 잠금 대기 횟수와 누적 시간은 8회 모두 증가하지 않았다. 파일 쓰기·동기화는 해당 문장에 기록된 대기만 포함한다. 위 구간들은 서로 겹치며 각 행의 p95를 더할 수 없다.
- 50ms 초과 43건 중 6회차 인계 구간의 한 건은 MySQL 이력 조회가 `STALE`로 끝나 서버 시간 분석에서 제외했다. 이력을 대조한 42건 중 JDBC SQL·커밋이 API 시간의 절반을 넘긴 요청은 28건, MySQL 내부 문장이 절반을 넘긴 요청은 2건이었다. 기록된 파일 쓰기·동기화가 전체 시간의 절반을 넘긴 사례는 없었다. JDBC와 MySQL 시간 차이에는 드라이버 처리, 컨테이너 통신, 스레드 실행 대기와 계측 오차가 함께 들어간다. [JVM과 요청 스레드 측정](#실시간-api의-jvm-정지와-요청-스레드-대기)을 이어서 진행했다.

**복구 결과와 범위**

- 8회 모두 담당 Worker 종료 전에 불필요한 재할당이 없었다. 종료 요청부터 재할당 콜백까지 10초 이내는 8/8회였다. 인계 후 증빙을 최소 6초간 의도적으로 보류했다. 이 대기를 포함해 후속 캠페인이 10초 안에 수락된 회차는 0/8회였다.
- 매회 증빙 등록 전에는 커밋 30, 로그 끝 32를 유지했고 최종 커밋은 33이었다. 실시간 Kafka 커밋은 세 파티션 합계 168, 재시도·DLQ는 0건이었다. 캠페인 264건과 예열 64건을 포함한 실시간 1,344건의 Mock 호출·영수증과 MySQL 결과가 일치했다. 유실·추가 호출·중복 수락 및 검증 시간 초과는 0건이었다.
- 별도 사본에서 단위 테스트 22개와 위 통합 실험 8회를 새로 실행했고 모두 통과했다. 실험은 이전 단계의 컴파일 결과를 재사용했다. 앱과 테스트 코드는 그대로다. 전체 Gradle 테스트, 원격 CI, AWS, 실제 FCM 발송·단말 수신은 이번에 검증하지 않았다.

### 실시간 API의 JVM 정지와 요청 스레드 대기

2026-12-15에 같은 Mac에서 캠페인 조회 상한을 400건/초로 고정했다. **실시간 API 640건 중 50ms를 넘은 4건에서 필터 처리 중 GC 정지는 없었다. 3건은 MySQL 소켓에서 응답을 읽는 시간이 API 시간의 절반을 넘었다.** 4건 모두 MySQL 내부 SQL 4회와 커밋을 합친 시간은 절반 이하였다. 응답을 기다리는 동안의 DB 실행, 통신, 스레드가 다시 실행되기까지의 대기를 이 표본만으로는 분리할 수 없다. [실험 자료](experiments/prepared-fcm-local-realtime-jvm-400-2026-12-15.json)

**50ms 초과 요청 4건**

단위는 ms다. 순번은 예열을 포함해 매회 1부터 다시 센다. 필터는 서버에서 실시간 POST 처리를 감싼 구간이고, CPU는 이 구간을 담당한 스레드가 사용한 CPU 시간이다. MySQL 내부는 완료 이력에서 일치한 SQL 4회와 커밋의 합계다.

| 회차 | 순번 | API | 필터 | CPU | GC 정지 | 세이프포인트 | MySQL 소켓 읽기 | MySQL 내부 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 162 | 224.254 | 220.510 | 5.005 | 0.000 | 2.684 | 199.251 | 83.764 |
| 2 | 42 | 110.490 | 85.950 | 7.465 | 0.000 | 0.000 | 47.600 | 11.547 |
| 4 | 61 | 108.517 | 81.127 | 5.649 | 0.000 | 0.000 | 59.570 | 21.021 |
| 1 | 161 | 52.310 | 51.098 | 4.091 | 0.000 | 0.000 | 44.802 | 18.049 |

- **1회차 162번**은 복구 뒤 요청이다. JDBC에서 알림 INSERT는 84.510ms, Outbox INSERT는 61.554ms였다. 같은 두 문장이 MySQL 안에서 각각 73.486ms와 5.425ms 걸렸다. 같은 요청에서도 두 호출의 차이가 크게 달랐다. [SQL 실행 순서](../src/main/java/dev/jinhyeon/notificationlab/outbox/SubmissionService.java)
- **2회차 42번**은 소켓 읽기가 절반을 넘지 않은 유일한 초과 요청이다. API와 필터 시간의 차이는 24.540ms였고 필터 안에서 저장 호출을 제외한 시간은 약 32.09ms였다. 이 구간을 더 분리하지 않아 원인을 확정할 수 없다.
- 소켓 읽기에는 DB가 응답을 준비하는 동안의 대기도 포함될 수 있다. JDBC·소켓·서버 시간은 겹치며 자동 커밋 전환 등은 이력에서 대조한 다섯 문장 밖에 있다. 소켓 시간에서 서버 시간을 뺀 값을 네트워크 지연으로 해석할 수 없다.

**어떻게 측정했나**

- [직전 400건/초 실험](#캠페인-조회-상한-200건과-400건-비교)과 같은 Mac에서 대기 Worker를 조회하는 클라이언트 8개의 합산 상한을 고정했다. 매회 실시간 클라이언트 하나가 160ms 이상 간격으로 POST를 보냈다. 실시간 API 지연은 클라이언트 요청 시작부터 202 본문을 받기까지다. 각 회차의 예열 8건을 제외하고 5개 구간에서 32건씩 측정했다. 160건 중 152번째, 640건 중 608번째 값을 각각 회차와 전체 p95로 썼다.
- Java 21.0.6, Gradle 8.14.5, Docker 29.9.2(CPU 10개·메모리 약 7.75GiB), MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11을 사용했다. 캠페인 Worker 2개, 실시간 Worker 1개, 캠페인 Kafka 세션 8초·하트비트 0.5초·편도 추가 지연 50ms를 유지했다. MySQL 현재 대기 조회를 끄고 JDBC 계측과 완료 이력 조회를 유지했다.
- [실시간 앱의 테스트 필터](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeAdmissionProcess.java)에서 요청 순번별로 [Java 21 JFR 이벤트](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jfr/jdk/jfr/Event.html)를 남겼다. 클라이언트와 앱의 서로 다른 시계는 순번으로 연결했다. 스레드 CPU 시간은 필터 호출 전후 [ThreadMXBean](https://docs.oracle.com/en/java/javase/21/docs/api/java.management/java/lang/management/ThreadMXBean.html#getCurrentThreadCpuTime())으로 읽었다. 필터 바깥의 지연은 이 관측으로 설명할 수 없다.
- [계측 코드](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeJvmObservation.java)는 [Recording](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jfr/jdk/jfr/Recording.html)의 크기를 32MiB로 제한하고 자식 JVM 종료 후 [RecordingFile](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jfr/jdk/jfr/consumer/RecordingFile.html)을 읽는다. 요청 스레드에서 1ms 이상 걸린 대기·모니터·소켓 이벤트만 잡고 MySQL은 연결 상대 포트로 구분했다. 기록이 0이어도 1ms 미만의 짧은 대기는 있을 수 있다.
- GC 정지는 `jdk.GCPhasePause`로 계산했다. [OpenJDK 21.0.6의 세이프포인트 처리](https://github.com/openjdk/jdk21u/blob/jdk-21.0.6%2B7/src/hotspot/share/runtime/safepoint.cpp)에서 같은 ID의 시작과 종료를 연결했다. 이 범위는 JVM이 스레드 실행을 정지시키고 재개하는 과정도 포함하므로 해당 스레드가 구간 내내 멈췄다고 볼 수는 없다. 요청과 겹치는 부분만 남기고 중첩되는 구간은 합집합으로 계산했다.
- 이 옵션은 실험 전용이며 기본은 꺼져 있다. JFR 원본은 JUnit 임시 폴더 안에서만 읽었다. 결과에는 합성 순번과 시간·건수만 남기며 수신자, 메시지, 토큰, 스레드 ID, 주소, 스택과 JFR 원본을 저장소에 넣지 않는다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeJfr=true -PpreparedFcmRealtimePollOrder=0000 \
  -PpreparedFcmRealtimeReadRps=400,400,400,400 preparedFcmRealtimeTrial
```

**회차별 결과**

| 회차 | 실제 GET/초 | API p95 (ms) | 50ms 초과 | 초과 중 GC 겹침 | 초과 중 세이프포인트 겹침 | 초과 중 MySQL 소켓 읽기 과반 | 재할당 (ms) | 종료부터 후속 수락 (초) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 330.2 | 27.212 | 2 | 0 | 1 | 2 | 8173 | 15.557 |
| 2 | 328.1 | 17.249 | 1 | 0 | 0 | 0 | 8563 | 15.772 |
| 3 | 332.1 | 13.299 | 0 | 0 | 0 | 0 | 8509 | 15.989 |
| 4 | 331.5 | 17.242 | 1 | 0 | 0 | 1 | 8685 | 17.270 |

| 구간 | 직전 400건/초 API p95 (ms) | 이번 API p95 (ms) | 이번 50ms 초과/128건 | 구간 p95 50ms 이내 회차 |
|---|---:|---:|---:|---:|
| 정상 | 43.394 | 17.242 | 0 | 4 |
| 담당 Worker 증빙 대기 | 27.679 | 21.897 | 2 | 4 |
| 인계 중 | 25.351 | 15.614 | 0 | 4 |
| 인계 후 증빙 대기 | 45.412 | 17.686 | 0 | 4 |
| 복구 후 | 61.094 | 23.867 | 2 | 3 |

직전 4회는 실제 초당 조회 326.6건, 호스트 CPU 47.30%, API p95 41.035ms였고 20건이 50ms를 넘었다. 이번 4회는 각각 초당 330.5건, 30.06%, 18.628ms, 4건이었다. CPU는 이전처럼 각 실시간 구간 안에 완전히 들어온 호스트 `top` 표본 74개를 시간 가중 평균했다. 두 실험은 실행 시점이 다르며 JFR을 켠 효과를 따로 분리하지 않았다.

**어떤 대기가 보였나**

첫 예열 요청부터 마지막 실시간 요청까지 네 회차를 합치면 GC 정지 38회, 세이프포인트 186회였다. 사이의 유휴 시간도 포함한다. 예열 제외 640건 중 필터가 GC 정지와 겹친 요청은 5건으로 모두 50ms 이내였다. 세이프포인트와 겹친 요청은 10건이었다. 이 중 50ms를 초과한 1건의 겹침은 2.684ms였다. 요청별 JFR 구간 길이와 기존 필터 시간의 절대 차이는 p95 2.417µs였다.

단위는 ms다. 50ms 이하 636건과 초과 4건의 중앙값은 각각 오름차순 318번째, 2번째 관측값이다. ‘과반’은 해당 시간이 API 시간의 절반을 초과한 요청 수다. 행별 시간은 서로 겹칠 수 있다.

| 구간 | 50ms 이하 중앙값 | 초과 중앙값 | 초과 최댓값 | 초과 중 과반 |
|---|---:|---:|---:|---:|
| 실시간 API | 7.523 | 108.517 | 224.254 | 4 |
| API와 필터 시간의 차이 | 0.936 | 3.744 | 27.390 | 0 |
| 서블릿 필터 | 6.493 | 81.127 | 220.510 | 4 |
| 요청 스레드 CPU | 2.448 | 5.005 | 7.465 | 0 |
| GC 정지 | 0.000 | 0.000 | 0.000 | 0 |
| 세이프포인트 구간 | 0.000 | 0.000 | 2.684 | 0 |
| 스레드 대기(park) | 0.000 | 0.000 | 0.000 | 0 |
| 모니터 진입·대기 | 0.000 | 0.000 | 0.000 | 0 |
| 스레드 sleep | 0.000 | 0.000 | 0.000 | 0 |
| MySQL 소켓 읽기 | 1.462 | 47.600 | 199.251 | 3 |
| MySQL 소켓 쓰기 | 0.000 | 0.000 | 0.000 | 0 |
| 다른 소켓 입출력 | 0.000 | 0.000 | 0.000 | 0 |
| JDBC SQL 4회와 커밋 | 3.465 | 37.904 | 169.093 | 2 |
| 자동 커밋 상태 조회·변경 | 0.694 | 12.447 | 34.254 | 0 |
| MySQL 내부 SQL 4회와 커밋 | 1.993 | 18.049 | 83.764 | 0 |
| 문장 안의 파일 쓰기·동기화 | 0.645 | 2.191 | 8.352 | 0 |

모든 측정 건을 MySQL 이력에 연결했다. InnoDB 행 잠금 대기 횟수와 누적 시간은 증가하지 않았다. 파일 쓰기·동기화는 다섯 문장 안에 기록된 대기만 포함한다. 4건에서는 스레드 park, 모니터 진입·대기, sleep이 1ms 이상 기록되지 않았다. [JDBC 호출별 소켓 읽기 측정](#실시간-api의-jdbc-호출별-mysql-소켓-읽기)을 이어서 진행했다.

**정합성과 검증 범위**

- 캠페인 31번째의 모의 FCM 수락 직후 응답을 끊었다. 담당 Worker를 강제 종료하기 전에는 불필요한 재할당이 없었고 종료 후에는 매회 10초 안에 재할당됐다. 인계 후 증빙을 최소 6초간 보류했다. 이 시간을 포함하면 후속 수락은 15.557~17.270초로 10초 이내인 회차는 없었다.
- 미확정 동안 Kafka 커밋은 30, 로그 끝은 32였고 증빙 등록과 후속 처리 후 커밋은 33이었다. 실시간 커밋은 매회 세 파티션 합계 168, 재시도·DLQ는 0건이었다. 캠페인 132건과 예열 32건을 포함한 실시간 672건에서 Mock 호출·영수증과 MySQL 결과가 일치했다. 유실·추가 호출·중복 수락·검증 시간 초과는 0건이었다.
- 실시간 API p95는 18.628ms, 캠페인 미확정 중에는 17.686ms였다. 같은 요청 시작부터 실시간 HTTP Mock이 영수증을 동기화할 때까지는 p95 451.351ms였다. 실제 FCM이나 단말 수신은 측정하지 않았다.
- [구간 중첩·소켓 포트·누락 및 중복 검증](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeJvmObservationTest.java)을 포함한 단위 테스트 25개, 위 장애 실험 4회가 통과했다. JFR을 켜려면 MySQL 계측도 켜야 한다. 별도 Gradle dry-run 3가지는 설정 검사에만 사용했다. 운영 코드는 바꾸지 않았다.

### 실시간 API의 JDBC 호출별 MySQL 소켓 읽기

2026-12-15에 직전 실험의 실시간 앱 JFR 계측을 JDBC 호출별로 확장했다. **4회 모두 실시간 API p95는 50ms 이내였지만, 담당 Worker가 모의 FCM 수락 증빙을 기다릴 때는 4회 중 3회가 50ms를 넘었다.** 가장 느린 두 요청은 MySQL 내부 문장 이력을 연결하지 못했다. [요청별 시간과 정합성 자료](experiments/prepared-fcm-local-realtime-jdbc-reads-400-2026-12-15.json)

**어느 호출에서 응답을 기다렸나**

단일 호출을 기준으로 보면 네 회차 모두 커밋에서 소켓 읽기 합계가 가장 컸다. 50ms를 넘긴 16건만 보면 네 SQL의 읽기 합계가 네 회차 모두 커밋이나 자동 커밋 전환보다 컸다. 16건 중 14건에서 MySQL 응답을 읽는 시간이 API 시간의 절반을 넘었다.

| 호출 구분 | 640건 읽기 합계 (ms) | 비중 | 50ms 초과 16건 읽기 합계 (ms) | 비중 |
|---|---:|---:|---:|---:|
| SQL 실행 4회 | 1630.04 | 44.2% | 783.48 | 51.7% |
| 커밋 | 1441.43 | 39.1% | 353.92 | 23.3% |
| 자동 커밋 조회·변경 | 602.63 | 16.3% | 372.68 | 24.6% |
| 그 외 JDBC | 12.82 | 0.3% | 5.80 | 0.4% |
| 호출 바깥 | 0.00 | 0.0% | 0.00 | 0.0% |

비중의 분모는 각 집단에서 기록한 MySQL 소켓 읽기 합계(3686.92ms·1515.88ms)다. 요청별로 합한 뒤 계산했으며 네 SQL은 각각 한 번씩 실행한다. 아래 표에서 ‘읽기 관측’은 640건 중 해당 호출에서 1ms 이상 소켓 읽기가 관측된 요청 수다. 읽기가 관측되지 않은 요청은 읽기 시간 0으로 포함했다. MySQL 내부 p95는 완료 문장 이력을 대조한 637건을 사용했다.

| 호출 | 읽기 관측 | 읽기 합계 (ms) | 비중 | 읽기 p95 (ms) | 초과 16건 합계 (ms) | 초과 중 비중 | MySQL 내부 p95 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 알림 저장 | 162 | 707.01 | 19.2% | 3.96 | 341.63 | 22.5% | 2.08 |
| 발송 구분 변경 | 93 | 308.20 | 8.4% | 2.15 | 158.19 | 10.4% | 0.67 |
| 발송 작업 저장 | 80 | 239.91 | 6.5% | 1.79 | 115.13 | 7.6% | 0.65 |
| Outbox 저장 | 110 | 374.92 | 10.2% | 2.38 | 168.52 | 11.1% | 1.25 |
| 커밋 | 528 | 1441.43 | 39.1% | 5.20 | 353.92 | 23.3% | 3.96 |
| 자동 커밋 상태 조회 | 0 | 0.00 | 0.0% | 0.00 | 0.00 | 0.0% | — |
| 자동 커밋 해제 | 70 | 450.77 | 12.2% | 1.95 | 306.11 | 20.2% | — |
| 자동 커밋 복원 | 47 | 151.86 | 4.1% | 1.38 | 66.57 | 4.4% | — |
| 기타 JDBC 호출 | 5 | 12.82 | 0.3% | 0.00 | 5.80 | 0.4% | — |

- 자동 커밋 해제에서 기록된 450.77ms 중 306.11ms가 초과 16건에서 발생했다. 2회차 61번은 API 190.992ms 중 이 호출의 소켓 읽기가 100.15ms였다. 기존 MySQL 이력은 SQL 4회와 커밋만 연결하므로 자동 커밋 변경의 서버 실행 시간은 알 수 없다.
- 2회차 57번은 Outbox 저장의 읽기 86.94ms와 해당 INSERT의 서버 실행 74.49ms가 관측됐다. 소켓을 읽는 동안에도 서버가 작업할 수 있다. 두 시간은 겹칠 수 있어 더하지 않으며 차이를 통신 지연으로 단정하지 않는다.
- 3회차 41번은 API 253.526ms 중 커밋 응답 읽기가 152.26ms였다. 41·42번은 이력 조회가 `STALE`, 43번은 `UNMATCHED`였다. [이력 조회 코드](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservation.java)는 문장 이력이 비어 있거나 다음 요청이 이미 시작됐을 때 `STALE`을 기록한다. 현재 자료에서는 두 원인을 구분할 수 없다. 세 건 모두 API와 JFR 집계에는 포함했다.
- 초과 16건 중 이력과 연결된 14건에서 MySQL 내부 SQL 4회와 커밋이 API 시간의 절반을 넘은 사례는 1건이었다. InnoDB 행 잠금 대기 횟수·누적 시간은 증가하지 않았다. 초과 요청의 필터 구간과 겹친 GC 정지도 없었다.

**어느 시점에 느려졌나**

아래 표의 읽기 합계는 그 구간에서 50ms를 초과한 요청만 포함한다. 각 구간은 32건씩 4회 측정했다.

| 구간 | API p95 (ms) | 50ms 초과/128건 | p95 충족 회차 | SQL 4회 (ms) | 커밋 (ms) | 자동 커밋 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| 정상 | 31.593 | 1 | 4 | 24.19 | 18.39 | 7.71 |
| 담당 Worker 증빙 대기 | 81.658 | 11 | 1 | 522.33 | 296.68 | 242.29 |
| 인계 중 | 19.704 | 1 | 4 | 93.59 | 23.65 | 31.67 |
| 인계 후 증빙 대기 | 23.795 | 0 | 4 | 0.00 | 0.00 | 0.00 |
| 복구 후 | 36.934 | 3 | 4 | 143.37 | 15.20 | 91.02 |

담당 Worker의 증빙 대기 구간에서 회차별 p95는 40.681·178.894·209.371·81.658ms였다. 같은 미확정 건을 인계받은 Worker가 대기할 때는 128건 모두 50ms 이내였다. 두 단계는 실행 순서와 살아 있는 Worker 수가 다르다. 이 실험만으로 증빙 확인 작업의 영향을 따로 추정하기는 어렵다.

| 회차 | GET/초 | API p95 (ms) | 50ms 초과/160건 | 읽기 합계가 가장 큰 호출 | 초과 건에서 가장 큰 호출 | 전체 읽기 합계 (ms) | 재할당 (ms) | 종료부터 후속 수락 (초) |
|---:|---:|---:|---:|---|---|---:|---:|---:|
| 1 | 327.6 | 31.760 | 3 | 커밋 | 커밋 | 795.46 | 8279 | 17.188 |
| 2 | 330.0 | 39.251 | 6 | 커밋 | 자동 커밋 해제 | 1305.72 | 8795 | 17.294 |
| 3 | 330.2 | 37.529 | 5 | 커밋 | 커밋 | 1137.11 | 8393 | 17.007 |
| 4 | 329.8 | 23.241 | 2 | 커밋 | 커밋 | 448.64 | 8176 | 16.920 |

직전 400건/초 실험과 비교하면 실제 조회는 초당 330.47건에서 329.41건, 실시간 API p95는 18.628ms에서 32.941ms, 50ms 초과는 4건에서 16건이었다. 호스트 CPU 평균 사용률도 30.06%에서 40.73%로 달라졌다. 시점과 호스트 부하가 달라 추가 계측 비용과 앱의 변동을 구분할 수 없다. [이력 누락 재현과 보완 결과](#실시간-api의-mysql-완료-이력-누락-재현과-보완)에서 같은 연결의 연속 요청과 세션 종료를 구분했다.

**측정 조건**

- [직전 JFR 실험](#실시간-api의-jvm-정지와-요청-스레드-대기)과 같은 Mac, Java 21.0.6, Gradle 8.14.5, Docker 29.9.2, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11에서 4회 실행했다. 대기 Worker를 조회하는 8개 클라이언트에 합산 초당 400건을 허용했다. 실시간 POST는 별도 클라이언트 하나가 160ms 이상 간격으로 보냈다. 캠페인 Worker 2개, 실시간 Worker 1개, 세션 8초·하트비트 0.5초·캠페인 Kafka 편도 추가 지연 50ms를 유지했다.
- [테스트용 JDBC 관찰자](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservation.java)에서 기존 호출 시작·종료 지점에 [JFR 이벤트](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jfr/jdk/jfr/Event.html)를 추가했다. [호출별 계산](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeJdbcReads.java)은 요청 순번으로 JDBC 호출을 묶고 해당 요청을 처리한 자바 스레드에서 MySQL 포트로 연결한 소켓의 읽기 시간을 호출별로 합산한다. 한 번의 읽기가 1ms 이상일 때만 수집한다. 0ms는 이 조건을 만족한 읽기가 없다는 뜻이다.
- [실시간 접수 코드](../src/main/java/dev/jinhyeon/notificationlab/outbox/SubmissionService.java)의 네 SQL을 실행 순서로 구분한다. 자동 커밋은 실제 `getAutoCommit()`, `setAutoCommit(false)`, `setAutoCommit(true)` 호출을 구분한다. 같은 요청 안에서 겹치거나 순서가 틀린 호출을 거부하고, JDBC 구간에 포함되지 않은 읽기를 따로 센다. SQL 본문·요청 값·스레드 ID·소켓 주소와 JFR 파일은 결과에 포함하지 않는다.
- 4회 동안 예열 포함 672건의 JDBC 호출 12,096개를 대조했다. 실시간 API는 POST 시작부터 HTTP 202 본문 수신까지 측정했다. 각 회차 예열 8건을 제외한 160건씩 총 640건, JDBC 호출 11,520개를 분석했다. p95는 각각 정렬한 152번째와 608번째 값이다. MySQL 현재 대기 조회는 끄고 완료 이력 계측을 유지했다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeJfr=true -PpreparedFcmRealtimePollOrder=0000 \
  -PpreparedFcmRealtimeReadRps=400,400,400,400 preparedFcmRealtimeTrial
```

**정합성과 검증 범위**

- 매회 캠페인 31번째를 모의 FCM이 수락한 직후 응답을 끊고 담당 Worker를 강제 종료했다. 종료 전 불필요한 재할당은 없었다. 종료 후에는 4회 모두 10초 안에 재할당됐고 인계 뒤 최소 6초간 증빙을 보류했다. 이 대기를 포함한 후속 캠페인 수락은 16.920~17.294초였다.
- 미확정 동안 커밋 30·로그 끝 32를 유지했고 증빙 등록 및 후속 처리 후 33까지 커밋했다. 실시간 커밋은 매회 세 파티션 합계 168, 재시도와 DLQ는 0건이었다. 캠페인 132건과 실시간 672건에서 Mock 호출·영수증·MySQL 결과를 대조해 누락·중복 수락·추가 호출이 없음을 확인했다. 실시간 API p95는 32.941ms, 같은 시작점부터 실시간 HTTP Mock 영수증 동기화까지 p95는 490.561ms였다.
- [경계·중첩·다른 스레드 검증](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeJdbcReadsTest.java)과 [실제 JFR 파일 및 루프백 소켓 검증](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeJvmObservationTest.java)을 포함한 선택 단위 테스트 38개, 장애 통합 4회가 모두 통과했다. 검증 시간 초과는 없었다. 기존 실험용 JFR 옵션을 켠 경우에만 JDBC 호출별 소켓 읽기를 기록한다. 운영 코드와 발송 정책은 그대로다. 실제 FCM이나 단말 도착은 측정하지 않았다.

### 실시간 API의 MySQL 완료 이력 누락 재현과 보완

2026-12-15에 같은 연결로 다음 요청을 처리했을 때 실시간 API의 MySQL 이력을 놓치는 경우를 재현했다. **보완 후 장애 실험 4회에서 예열 포함 672건의 SQL과 커밋을 모두 대조했다.** 일반 부하에서는 이력 조회보다 다음 요청이 먼저 시작된 사례가 없었다. 지연 시의 동작은 별도 재현으로 확인했다. [요청별 측정값과 재현 결과](experiments/prepared-fcm-local-realtime-history-400-2026-12-15.json)

**누락을 어떻게 재현했나**

[직전 실험](#실시간-api의-jdbc-호출별-mysql-소켓-읽기) 3회차의 41·42번째 요청은 각각 253.526ms와 209.371ms였다. 두 건 모두 `STALE`, 다음 요청은 `UNMATCHED`였다. 당시 코드에서는 조회 결과가 비었거나 조회하는 동안 다음 요청이 시작되면 같은 상태로 버렸다. 같은 연결에 두 트랜잭션이 남으면 SQL 종류와 직전 이벤트 번호만으로는 어느 요청인지 결정할 수 없었다. 당시 원자료에는 반환 행 수가 없어 두 건의 정확한 누락 원인과 서버 실행 시간은 복원할 수 없다.

로컬 MySQL 8.4.8에서 같은 물리 연결로 네 번의 트랜잭션을 실행했다. 처음 두 건은 관찰 스레드만 멈추고 연속 커밋했다. 별도 연결에서 `INSERT → UPDATE → INSERT → INSERT → COMMIT`이 두 번 남은 것을 확인한 뒤 관찰을 재개했다. 세 번째는 대조군이다. 네 번째는 커밋 후 연결을 닫고 해당 세션이 사라진 것을 확인한 뒤 조회했다. 전후 각각 12행이 저장됐다.

| 요청 | 조건 | 수정 전 | 수정 후 | 조회된 문장 수 | 순번 일치 | SQL 4개와 커밋 대조 |
|---|---|---|---|---:|---:|---|
| 1 | 2번까지 커밋한 뒤 조회 | STALE | PARTIAL | 16 | 4 | 가능, 파일 대기 일부 불확실 |
| 2 | 같은 연결에 1번과 2번이 공존 | UNMATCHED | MATCHED | 16 | 4 | 가능 |
| 3 | 단독 조회 | MATCHED | MATCHED | 16 | 4 | 가능 |
| 4 | 커밋 직후 연결 종료 | STALE | EMPTY | 0 | 0 | 불가 |

[테스트용 JDBC 프록시](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/DeliveryTiming.java)는 실시간 DB 계측을 켠 경우에만 네 SQL 앞에 실험 순번(1~168)을 [일반 주석](https://dev.mysql.com/doc/refman/8.4/en/comments.html)으로 붙인다. [관찰자](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservation.java)가 별도 연결에서 [문장 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-statements-history-table.html)의 주석 일치 여부를 확인한다. 같은 스레드에서 해당 순번의 네 문장과 바로 다음 커밋이 유일하게 일치해야 직전 처리 위치를 갱신한다. 관찰 지연과 다음 요청 진입을 따로 기록한다. SQL 본문과 연결 식별자는 내보내지 않는다.

문장 16개·[대기 이벤트](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-history-table.html) 64개를 스레드별로 유지한다. 이력이 비면 `EMPTY`, 행은 있지만 순서가 불완전하거나 후보가 여럿이면 `UNMATCHED`다. 문장 다섯 개가 일치해도 대기 이력이 덮였을 가능성이 있으면 `PARTIAL`로 남기고 파일 대기 합계를 비워 둔다. 시간 비교 집계에는 `MATCHED`만 포함한다.

**동일 조건 재실행**

같은 Mac에서 합성 캠페인 조회 8개 클라이언트 합산 상한 400건/초, 실시간 POST 한 클라이언트, 캠페인 Worker 2개, 실시간 Worker 1개, 세션 8초·하트비트 0.5초, 캠페인 Kafka 편도 추가 지연 50ms를 유지했다. JFR과 완료 이력을 켜고 MySQL 현재 대기 폴링은 껐다. 4회에 7분 18초 걸렸다. 각 회차 예열 8건을 제외한 160건씩 총 640건에서 POST 시작부터 HTTP 202 응답 본문 수신까지 측정했다. p95는 회차별 152번째, 전체 608번째 값이다.

| 회차 | 실제 조회/초 | API p95 (ms) | 50ms 초과 | 문장 대조 | 대기까지 대조 | 다음 요청 진입 | 이력 조회 p95 (ms) | 재할당 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 330.34 | 12.356 | 1 | 160 | 160 | 0 | 1.493 | 8239 |
| 2 | 331.90 | 12.069 | 0 | 160 | 160 | 0 | 1.181 | 8601 |
| 3 | 298.24 | 13.588 | 1 | 160 | 160 | 0 | 1.694 | 8372 |
| 4 | 294.55 | 12.330 | 0 | 160 | 160 | 0 | 1.262 | 8651 |

| 구간 (각 128건) | 직전 p95 (ms) | 이번 p95 (ms) | 이번 50ms 초과 | p95 50ms 이내 회차 |
|---|---:|---:|---:|---:|
| 정상 | 31.593 | 12.085 | 1 | 4 |
| 담당 Worker 증빙 대기 | 81.658 | 13.849 | 1 | 4 |
| 인계 중 | 19.704 | 14.198 | 0 | 4 |
| 인계 후 증빙 대기 | 23.795 | 11.277 | 0 | 4 |
| 복구 후 | 36.934 | 12.648 | 0 | 4 |

예열 제외 640건에서 관찰 작업의 큐 대기 p95는 0.061ms, 문장 이력 조회 p95는 1.495ms, 최장은 13.380ms였다. 이 조회는 커밋 성공 후 다른 연결에서 비동기로 수행한다. 실시간 API 지연에 더하지 않는다. 직전에는 637/640건을 대조했고 이번에는 640/640건을 대조했다.

실시간 API p95는 직전 32.941ms에서 이번 12.617ms로, 50ms 초과는 16건에서 2건으로 바뀌었다. 실제 조회량은 초당 329.41건에서 313.75건으로, Mac CPU 사용률 표본 평균은 40.73%에서 24.65%로 낮아졌다. 조회량은 대기 Worker에 보내는 캠페인 상태 조회 기준이다. 실행 시점과 부하가 달랐고 실험용 SQL 주석의 비용도 분리하지 않았다. 이번 결과로 서비스의 처리 속도가 개선됐다고 판단할 수 없다.

**50ms를 넘은 두 요청**

| 회차 | 요청 순번 | 구간 | API (ms) | MySQL 소켓 읽기 (ms) | JDBC SQL·커밋 (ms) | MySQL SQL 4개 (ms) | MySQL 커밋 (ms) | 내부 파일 쓰기·동기화 (ms) | 이력 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---|
| 1 | 23 | 정상 | 90.394 | 76.410 | 52.320 | 7.275 | 23.333 | 19.209 | MATCHED |
| 3 | 58 | 담당 대기 | 75.995 | 35.615 | 30.299 | 3.893 | 2.108 | 1.396 | MATCHED |

- 1회차 23번에서는 MySQL이 커밋에 쓴 23.333ms 중 바이너리 로그 동기화가 16.964ms였다. 전체 640건에서 동기화가 10ms를 넘은 경우는 이 한 건이었다. JDBC 자동 커밋 상태 조회·변경에도 26.424ms가 걸렸다.
- 3회차 58번에서는 발송 구분을 갱신하는 `UPDATE`의 JDBC 소켓 읽기가 18.584ms였지만 MySQL 내부 실행은 0.704ms였다. 연결 획득에 15.295ms가 걸렸고 필터 처리 중 스레드 대기는 12.554ms였다. 둘의 겹침 여부나 커넥션 풀 고갈 여부는 확인되지 않았다.
- MySQL 내부의 네 SQL과 커밋이 API 시간에서 차지한 비율은 각각 33.9%와 7.9%였다. 4회 모두 InnoDB 행 잠금 대기 카운터 증가는 없었다. JDBC 소켓 읽기는 응답을 기다리는 구간으로 서버 실행 시간과 겹칠 수 있다. JFR에 기록한 1ms 이상 읽기와 SQL 실행 시간, 파일 대기를 더하거나 그 차이를 모두 네트워크 지연으로 해석하면 안 된다.
- 50ms를 넘긴 요청 중 자동 커밋 상태 조회·변경에 10ms 넘게 걸린 경우는 직전 7/16건, 이번 1/2건이었다. 현재 대조하는 네 SQL과 커밋에는 자동 커밋 전환이 빠져 있다. [자동 커밋 전환 실험](#실시간-api의-자동-커밋-전환과-mysql-실행-시간)에서 서버 시간까지 대조했다.

**정합성과 검증 범위**

- 매회 캠페인 31번째 알림에서 모의 FCM 수락 후 응답이 유실된 상황을 만들고 담당 Worker를 강제 종료했다. 4/4회에서 10초 안에 재할당됐다. 증빙을 기다릴 때 Kafka 커밋은 30, 로그 끝은 32로 유지됐고 증빙 등록과 후속 처리 후 33까지 커밋했다.
- 모의 캠페인 132건과 예열 포함 실시간 672건에서 유실·추가 호출·중복 수락·검증 시간 초과는 각각 0건이었다. 실시간 영수증과 최종 오프셋 합계는 매회 168건씩이었고 재시도와 DLQ는 0건이었다. 실제 단말 수신은 검증 범위 밖이다.
- 격리된 사본에서 임시 MySQL 재현 전후 각 1회, [회귀 테스트](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservationTest.java)를 포함한 단위 테스트 42개, 장애 통합 4회를 새로 실행했다. 통합 실험은 기존 컴파일 결과를 사용했다. 운영 코드·트랜잭션·발송 정책은 유지했다. 전체 Gradle 테스트, 원격 CI, AWS, 실제 FCM은 실행하지 않았다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeJfr=true -PpreparedFcmRealtimePollOrder=0000 \
  -PpreparedFcmRealtimeReadRps=400,400,400,400 preparedFcmRealtimeTrial
```

### 실시간 API의 자동 커밋 전환과 MySQL 실행 시간

2026-12-16에 로컬 장애 실험을 4회 반복했다. **자동 커밋 두 전환에 JDBC에서 합계 10ms 넘게 걸린 요청은 640건 중 13건이었고, MySQL에서 두 명령의 실행 시간 합계가 10ms를 넘긴 경우는 없었다.** 애플리케이션에서 오래 기다린 요청의 원인을 서버의 `SET` 실행만으로 설명하기 어렵다. [요청별 시간과 정합성 자료](experiments/prepared-fcm-local-realtime-autocommit-400-2026-12-16.json)

**실시간 API가 50ms를 넘긴 이유**

- 실시간 POST 640건 중 19건이 50ms를 넘겼다. 그중 10건은 자동 커밋 상태 조회·변경에 10ms 넘게 걸렸다. 이 19건에서 관련 JDBC 시간을 모두 빼도 16건은 여전히 50ms를 넘었다. 이는 다른 시간을 고정한 산술 비교이며 설정 변경 후의 예상 성능으로 쓸 수 없다.
- 초과 19건 중 18건에서 MySQL 소켓 읽기가 API 시간의 절반을 넘었다. 서버에서 실행한 일곱 문장(자동 커밋 해제, 쓰기 4개, 커밋, 자동 커밋 복원)이 절반을 넘은 요청은 1건이었다. InnoDB 행 잠금 대기 카운터는 네 회차 모두 증가하지 않았다.
- 초과 요청에서 기록한 소켓 읽기 합계 중 쓰기 4개가 51.7%, 커밋이 22.0%, 자동 커밋 조회·변경이 26.2%였다. 소켓 읽기는 응답을 기다리는 구간으로 서버 실행 시간과 겹친다. JDBC와 서버 실행 시간의 차이에는 드라이버 처리, 통신, 스레드 스케줄링과 계측 비용 등이 포함될 수 있다.

| 전환 | 대조 건수 | JDBC 중앙값 | MySQL 중앙값 | JDBC p95 | MySQL p95 | 요청별 차이 p95 | JDBC 10ms 초과 | MySQL 10ms 초과 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 자동 커밋 해제 | 640 | 0.459 | 0.047 | 2.593 | 0.183 | 2.276 | 9 | 0 |
| 자동 커밋 복원 | 640 | 0.336 | 0.031 | 1.665 | 0.147 | 1.513 | 4 | 0 |
| 두 전환 합계 | 640 | 0.817 | 0.081 | 4.718 | 0.307 | 4.478 | 13 | 0 |

시간 단위는 ms다. 두 전환의 합과 JDBC에서 MySQL 시간을 뺀 차이는 각각 요청별로 먼저 계산한 뒤 백분위수를 구했다. MySQL 두 전환의 합은 최장 2.327ms였다. `getAutoCommit()`은 상태 조회이므로 두 전환과 분리했다. JDBC p95는 0.026ms였고 이 호출에서 1ms 이상 소켓 읽기는 관측되지 않았다. 기존 세 호출 합산 계측(`autoNs`)은 p95 4.730ms로, 두 전환의 JFR 구간 합계와 측정 경계가 다르다.

**각 전환의 JDBC 시간이 가장 길었던 요청**

| 전환 | 회차 | 요청 순번 | 구간 | API (ms) | JDBC (ms) | MySQL (ms) | 해당 호출의 소켓 읽기 (ms) |
|---|---:|---:|---|---:|---:|---:|---:|
| 해제 | 1 | 164 | 복구 후 | 340.658 | 187.254 | 1.876 | 187.019 |
| 복원 | 3 | 144 | 복구 후 | 171.013 | 26.376 | 0.183 | 26.229 |

가장 느린 1회차 164번 요청에서 일곱 문장은 총 21.874ms였다. 해당 요청은 별도 컨테이너가 시작되기 전이었다. 3회차 복구 직후에는 32건 중 6건이 50ms를 넘었다. 이 6건에서 쓰기 SQL을 실행한 JDBC 호출 24회의 합계는 261.99ms, 커밋 합계는 122.36ms였으며 두 전환 중 소켓 읽기 합계도 119.20ms였다.

**회차와 구간별 비교**

| 회차 | 캠페인 조회/초 | API p95 (ms) | 50ms 초과 | 두 전환 대조 | 미확정 중 API p95 (ms) | 두 전환 JDBC p95 (ms) | 두 전환 MySQL p95 (ms) | 재할당 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 329.97 | 35.500 | 3 | 160 | 26.682 | 3.525 | 0.295 | 8062 |
| 2 | 329.10 | 19.319 | 1 | 160 | 32.480 | 2.101 | 0.215 | 8188 |
| 3 | 328.43 | 41.217 | 8 | 160 | 32.235 | 7.035 | 0.346 | 8343 |
| 4 | 314.28 | 36.203 | 7 | 160 | 74.077 | 5.547 | 0.369 | 8675 |

| 구간 (각 128건) | 직전 API p95 (ms) | 이번 API p95 (ms) | 이번 50ms 초과 | 이번 p95 50ms 이내 회차 |
|---|---:|---:|---:|---:|
| 정상 | 12.085 | 31.235 | 2 | 4 |
| 담당 Worker 증빙 대기 | 13.849 | 34.675 | 5 | 3 |
| 인계 중 | 14.198 | 36.111 | 3 | 3 |
| 인계 후 증빙 대기 | 11.277 | 36.203 | 2 | 4 |
| 복구 후 | 12.648 | 59.100 | 7 | 3 |

- 직전 대비 실제 캠페인 조회는 초당 313.75건에서 325.39건, 전체 실시간 API p95는 12.617ms에서 35.500ms, 50ms 초과는 2건에서 19건이었다. 네 회차 모두 회차 전체 p95는 50ms 이내였지만, 4회차의 증빙 대기 74.077ms와 인계 중 144.705ms, 3회차의 복구 후 98.872ms는 기준을 넘었다.
- Mac 전체 CPU 사용률 표본 평균은 직전 24.65%에서 이번 50.96%로 높아졌다. Docker 이벤트에서 00시 09분 13초(KST)에 이 실험에 속하지 않는 MySQL과 Redis가 시작됐다. 시점은 Gradle 출력 기준 3회차 복구 구간과 겹친다. 당시 실행 중이던 다른 컨테이너는 변경하지 않았다. 이번 실험의 MySQL·Kafka·Redis는 각각 4개씩 제거된 것을 확인했다.
- 해당 구간 전까지의 448건은 API p95 32.235ms, 50ms 초과 6건, 두 전환 p95는 JDBC 3.024ms와 MySQL 0.282ms였다. 3회차 복구 구간 전체와 4회차를 합친 192건은 API p95 64.787ms, 50ms 초과 13건이었다. 구간 구성과 실행 순서가 달라 지연 증가를 외부 부하나 계측 변경 탓으로 단정할 수 없다. [별도 연결과 대조한 후속 실험](#실시간-api와-별도-mysql-연결의-동시-응답-대기)에서 같은 시간대의 응답 대기를 비교했다.

예열 포함 672건 모두 자동 커밋 두 전환과 SQL·커밋 이력이 남았다. 예열 중 2건은 파일 대기 이력만 일부 불확실했다. 이력 조회가 끝나기 전에 다음 요청이 들어온 3건도 해당 순번의 문장을 확인했다. 전체 12,096개 JDBC 호출을 검증했다.

**자동 커밋 복원까지 관찰하는 방법**

1. [실시간 접수](../src/main/java/dev/jinhyeon/notificationlab/outbox/SubmissionService.java)에서는 Spring이 JDBC 연결의 자동 커밋 상태를 확인하고 해제한 뒤 알림 저장, 발송 구분 변경, 발송 작업 저장, Outbox 저장을 순서대로 실행한다. 커밋 후 자동 커밋을 복원하고 연결을 반환한다. [MySQL의 자동 커밋과 트랜잭션](https://dev.mysql.com/doc/refman/8.4/en/innodb-autocommit-commit-rollback.html)
2. [기존 관찰자](#실시간-api의-mysql-완료-이력-누락-재현과-보완)는 JDBC 커밋 성공 직후에 조회를 예약했다. 로컬 임시 MySQL에서 커밋 후 복원 전에 관찰 대기열을 비우자 이미 결과 한 건이 생성돼 있었다. 별도 연결에서 확인한 이력은 `COMMIT`으로 끝났고 복원 뒤에야 `SET autocommit=1`이 나타났다.
3. [수정한 관찰자](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservation.java)는 트랜잭션 정리를 포함하는 접수 호출이 성공한 뒤 별도 연결로 이력을 조회한다. 같은 재현에서 복원 전 0건, 복원 후 1건이 기록됐다. 같은 연결에서 관찰을 늦추고 두 건을 연이어 처리한 경우까지 합해 세 건 모두 해제·복원 시간이 남았다. 그중 한 건은 파일 대기 이력만 일부 불확실했다. 두 재현 모두 합성 테이블에 9행이 저장됐다.
4. Gradle과 드라이버 바이트코드에서 Connector/J 9.7.0과 두 명령을 확인했다. [드라이버 설정](https://dev.mysql.com/doc/connector-j/en/connector-j-connp-props-performance-extensions.html)에 따라 전송 여부가 달라질 수 있다. MySQL 8.4.8의 [스레드별 최근 완료 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-statements-history-table.html)에서 순번을 표시한 네 SQL과 커밋에 바로 붙은 `SET autocommit=0`과 `SET autocommit=1`만 대조한다. 순서, 스레드, 실행 성공, 타이머를 확인하며 누락된 값은 비워 둔다. [문장 실행 시간](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-statements-current-table.html)은 `TIMER_WAIT` 피코초를 밀리초로 환산했다. 원문 SQL과 연결 정보는 결과에 담지 않았다.

**재실행 조건과 검증 범위**

- 이전과 같은 로컬 Mac에서 캠페인 조회 8개 클라이언트 합산 상한 400건/초, 실시간 POST 한 클라이언트, 캠페인 Worker 2개, 실시간 Worker 1개, 세션 8초, 하트비트 0.5초, 캠페인 Kafka 편도 추가 지연 50ms를 유지했다. JFR과 완료 이력은 켜고 현재 대기 폴링은 껐다. 4회 총 7분 33초이 걸렸다.
- API 시간은 실시간 POST 시작부터 HTTP 202 응답 본문 수신까지다. 매회 168건 중 예열 8건을 뺀 160건, 총 640건이다. 회차별 p95는 정렬한 152번째, 전체 p95는 608번째 값이다. 캠페인 조회량은 대기 Worker에 보내는 상태 조회 횟수다.
- 담당 Worker의 31번째 캠페인 요청에서 모의 FCM 수락 후 응답을 끊고 프로세스를 강제 종료했다. 10초 안에 재할당된 횟수는 4/4회였다. 수락 미확정 동안 캠페인 Kafka 커밋은 30, 로그 끝은 32였고 증빙 등록과 후속 처리 후 33까지 커밋했다. 실시간 커밋 합계는 매회 168이었고 재시도와 DLQ는 0건이었다.
- 모의 캠페인 132건과 예열 포함 실시간 672건에서 유실·추가 호출·중복 수락·검증 시간 초과는 0건이었다. 단말 도착은 검증 범위 밖이다.
- 격리한 사본에서 임시 MySQL 재현 전후 각 1회, [전환 대조 테스트](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeDbObservationTest.java)를 포함한 선택 단위 테스트 47개, [장애 통합 실험](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java) 4회를 새로 실행했다. 컴파일 결과를 재사용했고 실패와 건너뜀은 없었다. 운영 코드, 트랜잭션과 발송 정책은 유지했다. 전체 Gradle 테스트, 원격 CI, AWS, 실제 FCM 발송은 실행하지 않았다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeJfr=true -PpreparedFcmRealtimePollOrder=0000 \
  -PpreparedFcmRealtimeReadRps=400,400,400,400 preparedFcmRealtimeTrial
```

### 실시간 API와 별도 MySQL 연결의 동시 응답 대기

2026-12-16 · [첫 실행 A 원자료](experiments/prepared-fcm-local-realtime-select-400-overlap-2026-12-16.json) · [재측정 B, 중단 기록과 통합 분석](experiments/prepared-fcm-local-realtime-select-400-2026-12-16.json)

**실시간 쓰기가 늦어질 때, 별도 연결에서 테이블을 읽지 않는 `SELECT 1`도 느려질까?** 캠페인 조회 상한을 초당 400건으로 유지하고, [이전 자동 커밋 실험](#실시간-api의-자동-커밋-전환과-mysql-실행-시간)에 독립 조회 한 개를 추가했다. 운영 코드와 MySQL 내구성 설정은 그대로 뒀다.

#### 측정 결과

두 번의 실행에서 각각 네 회를 시도했다. B4는 요청 도중 중단되어 아래 분포에서 제외하고 별도 기록했다. 예열 8건을 제외한 각 160건의 클라이언트 POST 시작부터 HTTP 202 응답까지를 측정했다. p95는 각 집단의 개별 관측값을 정렬한 뒤 95% 순위를 올림해 구했다. 목표는 회차별 50ms 이하다.

| 회차 | 다른 컨테이너 | 캠페인 조회/초 | Mac CPU % | API p95 ms | 최대 ms | 50ms 초과 건 | 그중 느린 조회와 동시 대기 | 별도 조회 수¹ | 재할당 ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A1 | 있음 | 302.24 | 45.02 | 21.663 | 218.193 | 4 | 3 | 3454 | 8388 |
| A2 | 일부 | 298.87 | 84.06 | 88.811 | 383.257 | 26 | 10 | 3491 | 8281 |
| A3 | 없음 | 297.08 | 30.53 | 19.991 | 359.582 | 2 | 2 | 3503 | 8629 |
| A4 | 없음 | 297.48 | 31.72 | 15.878 | 111.245 | 2 | 1 | 3453 | 8080 |
| B1 | 없음 | 297.8 | 29.84 | 12.837 | 154.962 | 1 | 1 | 3530 | 8803 |
| B2 | 없음 | 298.45 | 32.05 | 12.653 | 42.416 | 0 | 0 | 3509 | 8845 |
| B3 | 있음 | 298.53 | 31.93 | 16.140 | 37.102 | 0 | 0 | 3518 | 8667 |

¹ 첫 예열 필터 시작부터 마지막 필터 종료까지 걸친 조회 수다. 캠페인 조회량은 8개 클라이언트의 GET 처리량이다. 별도 조회는 이 수에 포함하지 않는다.

| 집단 | 실시간 요청 | 캠페인 조회/초 | Mac CPU % | API p95 ms | 통과 회차 | 50ms 초과 | 그중 조회와 겹침 | 그중 동시 대기 | 그중 느린 조회와 동시 대기 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 별도 컨테이너 미관측 4회 | 640 | 297.7 | 31.01 | 14.686 | 4 | 5 | 5 | 5 | 4 |
| 다른 컨테이너 관측 3회 | 480 | 299.86 | 53.66 | 58.146 | 2 | 30 | 30 | 30 | 13 |
| 완료 7회 | 1120 | 298.64 | 40.8 | 37.445 | 6 | 35 | 35 | 35 | 17 |

- 첫 실행 A의 640건은 p95 51.969ms, 재측정 B의 완료한 480건은 13.057ms였다. 다른 MySQL·Redis 컨테이너가 관측되지 않은 A3·A4·B1·B2에서 정상, 담당 대기, 인계 중, 인계 후 대기, 복구 후의 p95는 각각 18.585, 12.218, 16.992, 15.878, 12.919ms였다.
- Docker 시작·종료 시각을 보고 사후에 회차를 나눴다. 별도 컨테이너는 A1 내내, A2 정상·담당 대기, B3 동안 관측됐다. A2에서 26건이 50ms를 넘겼고 이 중 14건은 별도 컨테이너 종료 이후의 세 구간에 있었다. B3은 160건 모두 50ms 이내였다. 실행 여부만으로 부하의 크기나 원인을 판정할 수 없다.
- Mac CPU는 Gradle이 각 단계의 완료를 보고한 시각과 단계 소요 시간으로 추정한 구간에 온전히 들어오는 `top` 표본만 썼다. 표본 간격으로 가중한 호스트 전체 사용률이며 다른 작업도 포함한다. 네 회에서도 호스트를 독점했다는 보장은 없다.

#### 두 연결이 동시에 기다린 시간

[독립 조회 코드](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeSelectProbe.java)는 실시간 JVM에서 애플리케이션 풀과 분리한 스레드와 물리 연결로 같은 MySQL에 `SELECT 1`을 보낸다. 결과 한 행을 확인하고 10ms 후 다음 조회를 시작한다. 조회 수는 한 프로세스에서 최대 24,000회다. [JFR 수집 코드](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeJvmObservation.java)에서 두 스레드의 시간을 같은 기준으로 맞춘다. [Java 21 이벤트 시간](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jfr/jdk/jfr/consumer/RecordedEvent.html)과 [Connector/J 연결·읽기 설정](https://dev.mysql.com/doc/connector-j/en/connector-j-connp-props-networking.html)을 참고했다. 테스트 런타임은 Corretto 21.0.6, Connector/J 9.7.0, MySQL 8.4.8이다.

- **조회와 겹침**은 서버 필터 구간과 독립 조회 구간이 일부라도 겹친 요청이다. 클라이언트의 50ms 기준과 필터 구간은 시작·끝이 다르다.
- **동시 대기**는 1ms 이상 기록된 MySQL `SocketRead`를 각 스레드의 필터 또는 조회 구간에 맞춰 자르고, 같은 스레드에서 겹친 시간을 한 번만 센 뒤 양쪽이 겹친 시간이 요청당 합계 1ms 이상인 경우다. **느린 조회와 동시 대기**는 소요 시간이 10ms를 넘는 독립 조회에 한해 같은 계산을 했다. 10ms는 비교용 기준이다.
- 긴 요청은 여러 조회와 만날 기회가 많다. 그래서 필터 안에서 시작한 첫 조회만 따로 비교했다. 필터 안에서 시작한 조회가 없는 경우는 첫 조회 통계에서 제외했다.

| 집단 | API 시간 | 요청 | 조회와 겹침 | 필터 중 조회 시작 | 첫 조회 10ms 초과 | 첫 조회 p95 ms | 동시 대기 |
|---|---|---:|---:|---:|---:|---:|---:|
| 별도 컨테이너 미관측 4회 | 50ms 초과 | 5 | 5 | 5 | 2 | 103.015 | 5 |
| 별도 컨테이너 미관측 4회 | 50ms 이하 | 635 | 344 | 312 | 0 | 1.308 | 15 |
| 완료 7회 | 50ms 초과 | 35 | 35 | 35 | 10 | 97.618 | 35 |
| 완료 7회 | 50ms 이하 | 1085 | 665 | 610 | 1 | 2.437 | 85 |

요청 길이의 영향을 더 줄이기 위해 서버 필터 시작부터 **20ms 동안** 처음 시작한 조회 한 개로도 대조했다. 응답이 먼저 끝나더라도 20ms를 유지하므로 이 비교는 시간상 가까운 조회를 보는 용도다. 기록이 잘리는 각 회차 마지막 요청은 제외했다. 완료 7회의 50ms 초과군은 조회가 시작된 28건 중 6건, 50ms 이하군은 1,078건 중 1건에서 조회가 10ms를 넘었다. 초과군 7건에는 이 시간 안에 시작한 조회가 없었다.

다른 컨테이너가 관측되지 않은 네 회에서 50ms를 넘긴 다섯 건의 내역이다. 단위는 ms다. 순번은 회차의 예열을 포함한다. 가장 긴 조회에는 필터 시작 전에 시작한 조회도 포함한다.

| 회차 | 순번 | 구간 | API | API 쪽 MySQL 읽기 | 겹친 조회 수 | 가장 긴 조회 | 동시 읽기 합계 | MySQL 내부 7문장 |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| A3 | 22 | 정상 | 359.582 | 328.541 | 7 | 112.526 | 153.844 | 237.822 |
| B1 | 104 | 인계 중 | 154.962 | 64.695 | 7 | 10.130 | 21.639 | 35.998 |
| A4 | 61 | 담당 대기 | 111.245 | 51.854 | 4 | 15.804 | 17.353 | 9.986 |
| A3 | 53 | 담당 대기 | 58.761 | 19.025 | 2 | 21.710 | 2.037 | 1.939 |
| A4 | 121 | 인계 후 대기 | 57.586 | 52.412 | 4 | 8.769 | 17.140 | 18.687 |

- A3의 22번째 요청은 MySQL 내부에서도 알림 INSERT 181.496ms, COMMIT 54.329ms가 걸렸다. COMMIT 중 binlog 동기화는 46.813ms였다. A3의 53번째 요청은 7문장 합계가 1.939ms인데 클라이언트에서 58.761ms였다. 내부 실행 시간과 소켓 읽기는 겹칠 수 있어 더하지 않는다.
- 내부 7문장은 실시간 API 연결의 자동 커밋 해제, 쓰기 4회, COMMIT, 자동 커밋 복원이다. 완료한 7회에서 이 합계가 API 시간의 절반을 넘긴 경우는 50ms 초과 35건 중 3건이었다. API 쪽 MySQL 읽기가 절반을 넘긴 경우는 27건이었다. 7회 모두 InnoDB 행 잠금 대기 카운터 증가량은 0이었다.
- 독립 조회도 함께 늦어지는 경우가 있었다. 같은 JVM, Mac, Docker 네트워크, MySQL을 공유하므로 어느 계층이 원인인지는 더 구분해야 한다. [POST 타임아웃과 별도 JVM 후속 검증](#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조)에서 다시 비교했다.

#### 중단된 B4와 정합성 검증 범위

- B4에서 예열 8건과 정상 32건은 실시간 HTTP Mock 호출·영수증이 각각 40건, Kafka 커밋은 7 + 18 + 15 = 40이었다. 정상 구간 32건의 p95는 261.451ms였다. 담당 Worker가 증빙을 기다리는 구간에서 [실시간 POST](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyRealtimeProbe.java#L120)의 5초 제한에 걸렸고, 종료 중 캠페인 GET에서도 시간 초과가 확인됐다.
- 기존 진단은 POST가 모두 성공하고 영수증·오프셋을 기다리다 실패했을 때 출력된다. 이번에는 그 전에 중단돼 마지막 구간의 성공한 요청 수, 수락 여부, 최종 오프셋 및 별도 조회와 겹친 시간을 확정할 수 없다. B4는 통합 테스트 실패로 남기고 완료 통계와 분리했다.
- 2026-12-16 KST 기준 B4 중 Mac에 00시 37분 08초 잠자기, 00시 37분 10초와 00시 48분 39초 깨우기 기록이 있다. 시간 초과된 POST의 시작 시각은 남지 않아 원인은 단정하지 않는다.
- [장애 통합 실험](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java#L1327)을 완료한 7회에서 모의 FCM 수락 직후 응답을 끊고 담당 Worker를 종료했다. 대기 Worker의 재할당은 8.080~8.845초였다. 미확정 중 캠페인 Kafka 커밋 30과 로그 끝 32를 확인했다. 증빙 등록과 후속 처리 후 33까지 커밋했다. 의도적인 증빙 대기를 포함한 종료 요청부터 다음 캠페인 수락까지는 15.493~17.505초였다.
- 모의 캠페인 231건과 예열 포함 실시간 1,176건의 유실·추가 호출·중복 수락은 0건이었다. 실시간 최종 오프셋 합계는 매회 168, 재시도와 DLQ는 0건이었다. 수락은 모의 공급자 영수증 기록까지의 결과다. 단말 도착은 검증하지 않았다.

#### 재현과 검증

격리한 작업 사본에서 [독립 조회 대조 테스트](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeSelectProbeTest.java)를 포함한 선택 단위 테스트 52개가 새로 실행돼 모두 통과했다. JFR을 끈 채 독립 조회만 켠 구성은 예상대로 거부됐다. 아래 명령을 두 번 실행했다. 각 실행에서 컴파일 결과를 재사용했고 장애 실험은 새로 수행했다. 첫 실행은 Gradle이 성공한 뒤 임시 수집기의 마지막 복사에 실패해 원본 XML을 별도로 보존하고 대조했다. 재측정은 B4 실패로 Gradle이 실패했다. 사용한 MySQL·Kafka·Redis 테스트 컨테이너는 제거됐다. 기존 컨테이너는 건드리지 않았다. 전체 테스트, 원격 CI, AWS, 실제 FCM은 실행하지 않았다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeJfr=true -PpreparedFcmRealtimeSelectProbe=true \
  -PpreparedFcmRealtimePollOrder=0000 -PpreparedFcmRealtimeReadRps=400,400,400,400 \
  preparedFcmRealtimeTrial
```

### 실시간 POST 타임아웃 기록과 두 JVM의 MySQL 응답 대조

2026-12-16 · [통제 실험과 두 JVM 비교 원자료](experiments/prepared-fcm-local-realtime-post-timeout-cross-jvm-2026-12-16.json) · [이전 B4 중단 기록](#중단된-b4와-정합성-검증-범위)

#### 1회차 — HTTP 202 응답을 받지 못했을 때 남는 증거

이전 B4에서는 [실시간 요청 도구](../src/test/java/dev/jinhyeon/notificationlab/provider/StandbyRealtimeProbe.java)가 POST를 모두 보낸 뒤에야 영수증·오프셋 대기 예외를 처리했다. 전송 도중 발생한 `HttpTimeoutException`은 이 경로에 도달하지 않았다. 실시간 40건 이후의 결과는 이 실험으로 소급해 확정할 수 없다.

- [기록 코드](../src/test/java/dev/jinhyeon/notificationlab/provider/RealtimeTrialJournal.java)는 실행마다 새 JSONL 파일을 만들어 각 단계 시작과 검증 완료를 동기 기록한다. POST 시간 초과가 나면 먼저 그 순간의 관측값을 쓰고, 이후 Kafka와 DB를 독립적으로 읽어 두 번째 기록을 남긴다. 진단 중 오류는 원래 예외에 첨부한다. 일반 실험에서 시간 초과는 계속 실패로 처리한다.
- [테스트 전용 서버 필터](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeAdmissionProcess.java)로 10번째 요청의 처리 후 HTTP 응답을 6.5초 보류했다. 예열 8건과 9번째 응답은 정상 경로다. 10번째 요청에서 클라이언트의 5초 제한을 넘긴 것을 확인하는 통제 실험이다. 이전 Mac 잠자기 원인을 재현한 것은 아니다. [Java 21 HTTP 요청 제한](https://docs.oracle.com/en/java/javase/21/docs/api/java.net.http/java/net/http/HttpRequest.Builder.html#timeout(java.time.Duration))
- 시점별 확인 수준이 다르다. 아래 세 행의 건수는 누적값이다.

| 시점 | 마지막 검증 완료 순번 | 202 확인 | 응답 미확정 | Mock 호출·고유 영수증 | Kafka 커밋 합계 |
|---|---:|---:|---|---:|---:|
| 예열 검증 완료 | 8 | 8 | 없음 | 8·8 | 8 |
| POST 타임아웃 5.006초 | 8 | 9 | 10번째 | 10·10 | 이 시점에 조회 전 |
| 후속 조회 | 8 | 9 | 10번째 | 10·10 | 10 |

10번째 요청의 멱등 키로 MySQL의 알림을 조회해 Mock 영수증과 일치하는 것을 확인했다. 키와 수신자·알림 ID는 내보내지 않는다. DB에 저장된 영수증과 파일이 10건 모두 일치했고 Outbox 발행 10건, Kafka 커밋 4·4·2와 각 로그 끝이 일치했다. 재시도·DLQ·추가 호출·중복 수락·유실은 0건이었다. 클라이언트의 응답은 미확정으로 보존했다. 해당 32건 구간 중 남은 30건은 미전송으로 분리했다. 관측 코드가 재발송하거나 오프셋을 변경하지 않는다.

#### 2·3회차 — 같은 MySQL을 두 JVM에서 동시에 조회

**검증할 가설**은 지연이 실시간 앱 JVM 안에만 국한된다면 같은 시각에 다른 JVM에서 보낸 가벼운 조회까지 함께 늦어질 필요가 없다는 것이다. 앱 JVM의 [독립 조회](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeSelectProbe.java)를 대조군으로 유지하고 [별도 테스트 JVM](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SeparateJvmSelect.java)에서도 같은 쿼리를 실행했다. 두 관측은 매 회차 동시 측정했다. 별도 JVM에는 테스트 클라이언트와 Mock도 있다. 같은 Mac, Docker, MySQL을 공유한다.

- 두 JVM에 각각 전용 스레드와 별도 물리 연결을 두고 `SELECT 1` 응답 한 행을 확인한 뒤 10ms를 쉬었다. 연결당 최대 24,000회다. MySQL 8.4.8, Connector/J 9.7.0과 Java 21.0.6을 사용했다. 같은 합성 장애 흐름에서 캠페인 조회 8개 클라이언트 합산 상한 400건/초, Kafka 편도 지연 50ms, 세션 8초, 하트비트 0.5초와 현재 대기 폴링 비활성을 유지했다.
- [JFR 이벤트 시각](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jfr/jdk/jfr/consumer/RecordedEvent.html#getStartTime())을 맞춰 336건 전부 서버 필터 진입 시점이 해당 클라이언트 호출 구간 안에 드는지 검증했다. JVM마다 스레드 번호를 분리했다. 서로 다른 JVM의 `nanoTime()` 원점은 비교에 쓰지 않았다. 대조 조회는 첫 예열 필터부터 마지막 필터 종료까지 겹친 조회를 포함한다.
- 각 회차의 예열 8건은 정합성 검증에 포함하고 API p95에서는 제외했다. 실시간 API는 클라이언트 POST부터 202 응답까지, 수락은 같은 POST부터 Mock의 영수증 동기 쓰기 완료까지다. p95는 각 집단에서 정렬한 뒤 95% 순위를 올림해 계산했다.

| 회차 | 캠페인 조회/초 | 측정 중 Mac CPU | API p95 | API 최대 | 50ms 초과 | Mock 수락 p95 | Worker 재할당 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2 | 301.51 | 25.77% | 12.935ms | 66.036ms | 1/160 | 421.979ms | 8.847초 |
| 3 | 297.71 | 27.81% | 14.834ms | 29.296ms | 0/160 | 453.476ms | 8.415초 |

| 회차 | 앱 JVM 조회 수 | 앱 p95 | 앱 10ms 초과 | 테스트 JVM 조회 수 | 테스트 p95 | 테스트 10ms 초과 |
|---|---:|---:|---:|---:|---:|---:|
| 2 | 3,539 | 0.851ms | 8 | 3,528 | 0.853ms | 7 |
| 3 | 3,502 | 0.847ms | 0 | 3,509 | 0.858ms | 1 |

#### 해석과 남은 가설

- 2회차에서 50ms를 넘긴 요청이 한 건뿐이라 같은 조건으로 한 번 더 측정했다. 합산 p95는 12.989ms였다. 유일한 초과는 2회차 복구 후 순번 160번이었다. 이 요청은 66.036ms 중 API 쪽 MySQL 소켓 읽기가 49.814ms였다. MySQL 내부 쓰기 4개·커밋·자동 커밋 설정 2개의 합은 19.608ms였다. 두 시간은 겹치므로 더하지 않는다. 해당 요청에서 앱 GC 정지와 세이프포인트 중첩은 0이었다. 두 회차 모두 InnoDB 행 잠금 대기 카운터 증가량은 0이었다.
- 이 요청과 겹친 가장 긴 `SELECT 1`은 앱 JVM 9.694ms, 테스트 JVM 10.473ms였다. 1ms 이상 기록된 MySQL 소켓 읽기 구간을 각 요청·조회 구간으로 자르고 중복을 합친 뒤 교집합을 계산했다. API 읽기와 각각 겹친 시간은 14.482ms와 16.543ms였다. API 쪽과 두 독립 조회가 모두 같은 순간에 읽기를 기다린 시간은 1.465ms였다.
- 별도 JVM의 기록 시각에 가정상 −1ms와 +1ms를 적용하면 API와 해당 JVM의 중첩은 15.543~17.543ms였다. 세 연결 모두의 중첩은 0.465~3.192ms로 1ms 기준 판정이 달라진다. 이 범위는 시계 오차를 측정한 값이 아니다.
- 전체 320건 중 세 연결이 동시에 1ms 이상 읽기를 기다린 요청은 보정 없이 6건이고, 그중 5건은 50ms 이내였다. 조회가 겹치지 않은 경우는 정상 표본으로 간주하지 않았다. 다른 JVM에서도 지연이 관측돼 앱 JVM의 정지만으로 설명하기 어렵지만, 초과 표본이 1건이라 호스트 스케줄링·Docker 연결·MySQL 실행 중 주원인을 결정할 수 없다. [후속 실험](#두-jvm의-select-1-왕복과-mysql-문장-실행-시간)에서 두 조회의 서버 내부 시간을 따로 대조했다.

#### 정합성, 원자료와 재개 지점

- 캠페인 31번째 요청의 Mock 수락 직후 응답을 끊고 담당 Worker를 종료했다. 수락 미확정 동안 Kafka 커밋은 30, 로그 끝은 32였고 증빙 등록과 후속 처리 후 33까지 커밋했다. 종료 요청부터 후속 캠페인의 수락까지는 의도적으로 증빙을 기다린 시간까지 포함해 16.453초와 15.391초였다. 증빙 등록 시작부터는 1.321초와 0.690초였다.
- 두 회차의 캠페인 66건·실시간 336건은 유실·중복 수락·추가 호출이 없었고 미확정 캠페인도 남지 않았다. 실시간 최종 오프셋은 각각 56·43·69, 52·59·57로 합계 168이었다. 두 회차의 실시간 재시도와 DLQ는 없었다. 통제 실험을 합치면 모의 캠페인 66건·실시간 346건이다. 단말 도착은 관측하지 않았다.
- KST 01시 15분부터 01시 23분 사이 세 번을 실행했다. 매번 시작 전 확인한 실행 중인 Docker 컨테이너 및 Java·DB 작업 수는 0이었다. 시작 직전 Mac CPU 사용률은 10.57%, 10.23%, 17.35%였다. 표의 CPU는 단계 구간 안에 들어온 `top` 표본의 시간 가중값이다. 호스트 전체 수치이므로 다른 앱의 영향이 포함된다. 실행 중 다른 컨테이너 시작과 Mac 잠자기 기록은 없었고 실험용 MySQL·Kafka·Redis·Ryuk는 각각 세 개씩 제거됐다. `caffeinate -i`는 실행 프로세스에만 적용했다.
- 첫 단계 선택 단위 테스트 54개를 실행했고, 두 JVM 비교를 추가하고 같은 범위에 두 건을 더해 56개를 다시 실행했다. 모두 통과했다. [선택 통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)는 컴파일 결과를 재사용해 세 번 모두 새로 실행했고 실패·건너뜀이 없었다. 첫 통제 실험은 JVM 간 대조 코드를 추가하기 전에 수행해 원자료에 당시의 소스 해시를 별도로 보존했다. 전체 Gradle 테스트, 원격 CI, AWS, 실제 FCM은 실행하지 않았다.
- `build/reports/preparedFcmRealtimeProbeTrial/progress/trial-*.jsonl`은 매 실행마다 따로 생성된다. 기존 4회 실험의 경로는 `build/reports/preparedFcmRealtimeTrial/progress/`다. 원자료의 `timeout.journal`, `comparisons[].journal`에 이번 실행의 각 행을 보존했다. `rows`는 요청별 측정, `appQueries`와 `testQueries`는 두 JVM의 상대 시각·소요 시간과 소켓 읽기 구간이다. 원본 JFR·식별자·요청 본문은 내보내지 않는다.
- **재개 지점**. 세 실험은 종료했다. 1회차는 의도한 `POST_TIMEOUT`과 `AFTER_TIMEOUT`을 확인했고 2·3회차는 `recovered`의 `VERIFIED` 및 최종 JUnit 통과까지 확인했다. 중단 시 마지막 완전한 JSONL 행을 보존한다. `verifiedThrough`까지를 완료로 두고 `confirmed202`·`unconfirmedPost`·`phaseNotSent`를 구분한다. 후속 증거가 없는 요청은 미확정으로 둔다. 프로세스 강제 종료로 단계 시작만 남으면 진행 중이던 단계 전체를 미검증으로 둔다. 임시 DB와 Kafka가 끝난 회차는 중간 순번부터 재전송하지 않고 해당 회차만 새 합성 데이터로 처음부터 측정한다.

아래 두 명령은 각각 통제 실험과 두 JVM 비교 한 번을 선택한다. 이번 비교는 두 번째 명령으로 두 회차를 측정했다. Gradle 태스크에 해당 옵션과 테스트 이름을 함께 지정한다.

```sh
caffeinate -i ./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeTiming=true preparedFcmRealtimeProbeTrial \
  --tests '*PreparedFcmCampaignIntegrationTest.recordsUnconfirmedPostWithoutSendingItAgain'

caffeinate -i ./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeTiming=true -PpreparedFcmRealtimeJfr=true \
  -PpreparedFcmRealtimeSelectProbe=true -PpreparedFcmRealtimePollOrder=0000 \
  -PpreparedFcmRealtimeReadRps=400,400,400,400 preparedFcmRealtimeProbeTrial \
  --tests '*PreparedFcmCampaignIntegrationTest.comparesIndependentSelectsAcrossJvms'
```

### 두 JVM의 SELECT 1 왕복과 MySQL 문장 실행 시간

2026-12-16 · [조건·시점별 진행 기록과 조회별 원자료](experiments/prepared-fcm-local-realtime-select-server-2026-12-16.json) · [이전 두 JVM 비교](#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조)

**가벼운 조회의 JDBC 왕복이 길어질 때 MySQL이 같은 문장을 처리한 시간도 함께 늘어나는지** 확인했다. 두 회차의 독립 조회 15,362건에서 JDBC p95는 1.427ms, MySQL 내부 p95는 0.140ms였다. JDBC가 10ms를 넘긴 100건에서 MySQL 내부가 10ms를 넘긴 경우는 1건, JDBC의 절반을 넘긴 경우는 2건이었다. 같은 시점의 실제 알림 쓰기에는 별도로 긴 대기가 있었다.

#### 1회차 — 조회 이력의 정확도와 계측 비용

[이력 수집기](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SelectHistory.java)는 테스트 전용이다. 앱 JVM과 테스트 JVM에서 각각 동일한 MySQL에 전용 연결로 `SELECT 1`을 보낸다. SQL 주석에 역할과 조회 순번만 추가한다. 각 연결에서 한 행을 확인한 뒤 10ms 쉬며 최대 24,000건으로 제한한다.

- Connector/J 9.7.0의 연결 번호로 MySQL의 [물리 세션과 스레드](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-threads-table.html)를 확인한다. 이력 조회용 연결은 별도다. [문장 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-statements-history-table.html) 16개를 유지하는 테스트 DB에서 8개마다 읽고 종료 시 나머지를 회수한다. 읽기 대기열은 두 묶음으로 제한했다.
- 완료된 문장 중 스레드와 SQL 전체가 일치하고 이벤트 번호가 증가하는 한 건만 고른다. 누락은 빈 값으로 남기고 관측 구간 중 누락·중복·역순·잘못된 세션은 검증 실패로 처리한다. [오류 검증 테스트](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SelectHistoryTest.java)와 원자료의 `position`으로 확인할 수 있다. 세션 번호·SQL 원문·알림 식별자는 내보내지 않는다.
- JFR의 나노초와 MySQL의 [피코초 단위 TIMER_WAIT](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-timing.html)을 같은 단위로 변환했다. 임시 MySQL의 12ms 대기 문장은 MySQL 15.183ms, JDBC 38.257ms였다. 이는 단위 확인용이며 성능 통계에서 제외했다.
- [계측 비용 대조](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SelectHistoryCalibrationTest.java)에서 같은 두 연결을 유지해 왼쪽은 끔→켬→켬→끔, 오른쪽은 반대로 배정했다. 각 구간에 연결별 예열 16건 후 96건씩 측정했다. 아래 수치는 ms다.

| 구간 | 일반 JDBC p95 | 계측 JDBC p95 | 변화 |
|---|---:|---:|---:|
| 1 | 1.190 | 1.211 | +1.8% |
| 2 | 2.338 | 2.089 | −10.6% |
| 3 | 1.268 | 1.044 | −17.7% |
| 4 | 1.522 | 1.734 | +14.0% |
| 각 384건 합산 | 1.652 | 1.620 | −1.9% |

계측 조회 384건이 모두 연결됐다. 매 8번째 호출 직후 이력 조회 작업을 넘기는 데 걸린 시간은 p95 0.089ms, 별도 이력 조회 48회의 p95는 2.477ms였다. 두 세션 모두 같은 MySQL을 사용하므로 위 비교에는 이력 조회가 시스템 전체에 더하는 비용이 남아 있다. 구간별 차이의 방향도 달라 성능 개선으로 해석하지 않는다.

#### 2·3회차 — 기존 로컬 부하에서 재현

MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11, Java 21을 사용했다. 캠페인 조회 클라이언트 8개, 합산 상한 400건/초, Kafka 편도 지연 50ms, 세션 8초, 하트비트 0.5초를 유지했다. 기존 실시간 API 현재 대기 폴링은 끈 채 완료 문장 이력만 조회했다. 예열 8건을 제외하고 회차마다 160건을 측정했다. 아래 API 시간은 POST부터 HTTP 202까지이며 Mock 수락은 영수증의 동기 쓰기 완료까지다. p95는 정렬한 개별 표본의 95% 순위를 올림해 구했다.

| 회차 | 실제 캠페인 조회/초 | Mac CPU | API p95 | 정상 32건 | 미확정 96건 | 복구 후 32건 | 50ms 초과 | Mock 수락 p95 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | 327.70 | 39.78% | 29.113ms | 19.115ms | 54.560ms | 9.483ms | 5 | 448.093ms |
| 3 | 331.24 | 37.88% | 31.848ms | 34.490ms | 16.356ms | 75.823ms | 4 | 454.867ms |

아래는 API의 서버 필터와 일부라도 겹친 독립 조회만 골라 **조회 전체 소요 시간**을 비교한 결과다. 조회별로 JDBC에서 MySQL 시간을 뺀 뒤 그 차이의 p95를 구했다. 표 안의 시간은 모두 ms다. 한 요청과 여러 조회가 겹치거나 조회가 하나도 없을 수 있다. 집단별로 회차·연결·순번이 같은 조회는 한 번만 센다. 미확정 소계는 담당 대기, 인계 중, 인계 후 대기를 합한 값이다.

| 구간 | API 수 | API p95 | 50ms 초과 | 앱 조회 수 | JDBC p95 | MySQL p95 | 차이 p95 | 테스트 조회 수 | JDBC p95 | MySQL p95 | 차이 p95 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 정상 | 64 | 21.559 | 0 | 50 | 3.444 | 0.151 | 3.339 | 50 | 3.551 | 0.127 | 3.510 |
| 담당 대기 | 64 | 54.560 | 4 | 65 | 32.022 | 0.439 | 28.329 | 68 | 25.423 | 0.427 | 25.309 |
| 인계 중 | 64 | 22.093 | 0 | 53 | 2.667 | 0.217 | 2.575 | 45 | 1.516 | 0.190 | 1.390 |
| 인계 후 대기 | 64 | 29.569 | 2 | 48 | 25.404 | 0.170 | 25.375 | 42 | 30.251 | 0.225 | 30.127 |
| 미확정 소계 | 192 | 29.569 | 6 | 166 | 25.404 | 0.217 | 21.866 | 155 | 23.451 | 0.270 | 23.309 |
| 복구 후 | 64 | 48.786 | 3 | 60 | 28.192 | 0.238 | 28.140 | 59 | 34.154 | 0.458 | 34.043 |
| 전체 | 320 | 31.848 | 9 | 276 | 22.564 | 0.219 | 21.866 | 264 | 15.546 | 0.252 | 15.431 |

#### 긴 요청에서 무엇이 느렸나

첫 예열 필터 시작부터 마지막 필터 종료까지의 관측 구간에는 요청 사이에 실행한 조회도 포함했다. 앱 7,676건과 테스트 JVM 7,686건을 전부 대조했다. MySQL 쪽이 더 길었던 테스트 JVM 2회차 순번 5,819는 JDBC 0.538792ms, MySQL 0.556611ms였다. 측정 경계·시계가 달라 생길 수 있는 음수 차이 −0.017819ms도 그대로 보존했다. JDBC와 MySQL 시간의 차이에는 네트워크, DB가 문장 처리를 시작하기 전 대기, 응답 처리와 스레드 스케줄링 등이 포함될 수 있다.

다음은 API 50ms 초과 9건 각각의 시간이다. 각 JVM에서 가장 긴 조회 한 건을 골라 **같은 조회의** MySQL 내부 시간을 오른쪽에 붙였다. API 7문장은 쓰기 4회·COMMIT·자동 커밋 전환 2회다. 단위는 ms다.

| 회차 | 순번 | API | API 7문장 합 | 앱 JDBC | 앱 MySQL | 테스트 JDBC | 테스트 MySQL |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3 | 155 | 275.176 | 194.994 | 78.132 | 3.349 | 89.927 | 9.652 |
| 2 | 51 | 198.065 | 53.637 | 39.161 | 0.175 | 59.027 | 0.151 |
| 2 | 127 | 162.453 | 11.616 | 48.631 | 0.087 | 56.457 | 3.021 |
| 3 | 107 | 100.764 | 17.045 | 36.572 | 0.137 | 47.312 | 1.548 |
| 3 | 153 | 75.823 | 24.925 | 22.564 | 0.119 | 34.154 | 0.111 |
| 3 | 156 | 67.316 | 24.314 | 28.192 | 0.052 | 27.204 | 0.032 |
| 2 | 54 | 62.128 | 8.829 | 27.762 | 0.712 | 15.468 | 0.037 |
| 2 | 47 | 60.576 | 42.885 | 7.626 | 1.260 | 15.546 | 0.079 |
| 2 | 65 | 54.560 | 5.007 | 36.680 | 23.072 | 37.204 | 4.321 |

- 초과한 9건과 겹친 73개 조회 중 JDBC 10ms 초과는 38건, MySQL 내부 10ms 초과는 1건이었다. 2회차 순번 51의 경우 두 JVM 모두 조회 왕복이 길었지만 해당 문장 자체는 0.2ms 이내에 끝났다.
- 직접 쓰는 API는 별도로 봐야 한다. 9건 중 2건에서 MySQL 내부 7문장 합이 API 시간의 절반을 넘었다. 3회차 순번 155의 Outbox INSERT는 125.024ms였고 이 안에서 InnoDB 데이터 파일 동기화 한 건이 85.167ms였다. 이어진 COMMIT은 66.633ms였다. 중첩된 파일 대기를 SQL 시간에 더하지 않았다. 두 회차 모두 InnoDB 행 잠금 대기 카운터는 증가하지 않았다.
- 직전 비교에서 실제 조회량은 초당 301.51·297.71건, Mac CPU는 25.77·27.81%, API 합산 p95는 12.989ms였다. 이번에는 상한이 같아도 실제 조회량과 CPU가 더 높았다. 이력 수집 연결의 추가 읽기는 두 시험 프로세스의 전체 수명 동안 4,086회, p95 3.202ms였다. 이 수치에는 시작과 종료 준비도 포함된다. 순차 실행만으로 계측이 증가분을 얼마나 설명하는지 알 수 없다.
- **다음 후보**는 캠페인 조회량을 두 조건에서 실제로 유지할 수 있는 수준으로 고정하고, 호스트 부하가 비슷한 구간에서 이력 수집을 끄고 켜는 순서를 바꿔 비교하는 것이다. 9건으로 주원인을 확정하거나 운영 코드·인덱스·내구성 설정을 바꾸지 않았다.

#### 정합성과 실행 상태

- 2·3회차에서 담당 Worker를 강제 종료한 후 각각 8.388초·8.684초에 재할당됐다. 캠페인 미확정 동안 Kafka 커밋 30과 로그 끝 32를 유지한 뒤 증빙 등록과 후속 처리 후 33까지 커밋했다. 증빙 등록 시작부터 후속 수락까지 2.573초·2.274초였다.
- 모의 캠페인 66건과 예열 포함 실시간 336건의 Mock 영수증·DB 결과가 일치했다. 유실·추가 호출·중복 수락·최종 미확정은 0건이었다. 실시간 Kafka 오프셋은 각각 58·53·57과 60·52·56으로 합계 168이었다. 재시도·DLQ는 없었다. 단말 도착은 검증 범위 밖이다.
- KST 02시 21분~02시 27분, 각 실행 직전에 확인한 다른 컨테이너와 Java·DB 작업은 0개였다. 시작 직전 CPU는 11.65%·16.41%·17.72%였다. 측정 중에는 다른 컨테이너 시작과 Mac 잠자기가 관측되지 않았다. 실험용 MySQL 3개, Kafka·Redis 각 2개와 정리용 Ryuk 3개가 제거됐다. `caffeinate -i`는 실행 중인 로컬 프로세스에만 적용했다.
- 선택 단위 테스트 58개와 통제·장애 실험 3회가 새로 실행돼 실패·건너뜀 없이 통과했다. 실험은 컴파일 결과를 재사용했다. 운영 코드, 외부 환경, 시스템 설정은 유지했다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 실행하지 않았다.
- **재개 지점**은 통제 실험 4개 구간 완료와 두 장애 실험의 `recovered` 검증 완료다. 세 번의 JUnit 결과까지 모두 확인했다. 요청 중단 시 [타임아웃 기록 방식](#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조)에 따라 마지막 검증 지점과 미확정 요청을 분리한다. JFR 또는 이력 파일 미완성 시 해당 회차의 시간 대조는 미검증으로 두고 새 격리 환경에서 그 회차만 재측정한다. 과거 B4의 미확정 상태는 유지한다.
- 원자료의 `calibration.blocks`에 비용 대조군, `runs[].journal`에 진행 기록이 있다. `rows`의 `appPositions`·`testPositions`는 같은 회차·역할의 `appQueries`·`testQueries` 4번째 값인 순번을 가리킨다. 5번째 값은 MySQL 내부 시간이다. `summary.apiDetails`에는 느린 API 9건의 SQL과 파일 대기가 있다.

아래 명령으로 통제 실험 한 번과 장애 비교 한 번을 각각 선택한다. 두 번째 명령을 같은 옵션으로 두 번 실행했다.

```sh
caffeinate -i ./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeTiming=true preparedFcmRealtimeProbeTrial \
  --tests '*SelectHistoryCalibrationTest.measuresCollectionCostWithCrossedSessions'

caffeinate -i ./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeTiming=true -PpreparedFcmSelectHistory=true \
  -PpreparedFcmRealtimeJfr=true -PpreparedFcmRealtimeSelectProbe=true \
  -PpreparedFcmRealtimePollOrder=0000 -PpreparedFcmRealtimeReadRps=400,400,400,400 \
  preparedFcmRealtimeProbeTrial --tests '*PreparedFcmCampaignIntegrationTest.comparesIndependentSelectsAcrossJvms'
```

### 독립 SELECT 이력 수집 비용과 실시간 API 지연

2026-12-16 · [회차별 원자료와 진행 기록](experiments/prepared-fcm-local-realtime-observer-cost-2026-12-16.json) · [이전 서버 내부 시간 대조](#두-jvm의-select-1-왕복과-mysql-문장-실행-시간)

**실시간 API p95는 추가 이력 수집을 켰을 때 22.067ms, 껐을 때 11.156ms였다.** 두 회차 모두 50ms 이내였다. 켠 회차에는 다른 테스트가 동시에 실행됐고 전체 호스트 CPU도 높았다. 첫 대조군은 계측 종료에 실패해 동일 조건으로 완성된 비교는 한 쌍이다. 관측된 10.911ms 차이 중 수집 때문에 늘어난 시간은 확정할 수 없다.

#### 무엇을 바꿨나

[직전 실험](#두-jvm의-select-1-왕복과-mysql-문장-실행-시간)에서는 캠페인 조회 상한을 초당 400건으로 같게 둬도 실제 처리량이 298~331건/초였다. 이번에는 별도 두 연결이 MySQL의 `events_statements_history`에서 **독립 조회 이력을 8건마다 읽어 오는 비용**을 비교했다. 실시간 알림 쓰기의 SQL·파일 대기 이력, MySQL의 Performance Schema 자체, JFR, 두 JVM의 역할과 순번을 적은 SQL 주석은 모두 유지했다. 20ms 간격의 현재 대기 조회는 껐다. 이 결과로 서버의 전체 계측 기능을 끈 효과를 추정할 수 없다.

- [실험용 일정](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/FixedProbeSchedule.java)은 `-PpreparedFcmFixedReads=true`일 때만 사용한다. 앱과 테스트 JVM의 독립 MySQL 연결이 모두 준비되면 하나의 시작 파일로 게이트를 연다. 각 JVM은 자체 단조 시계로 마감 시각을 계산한다. 서로 다른 JVM의 `nanoTime` 값은 빼지 않는다.
- 같은 110초 동안 클라이언트 8개가 캠페인 GET을 합산 초당 250건 목표로 전송한다. 시작 간격 하한은 2.5ms다. HTTP 200과 대상 캠페인 ID가 모두 일치한 응답만 센다. 두 JVM은 각각 12.5ms 간격으로 `SELECT 1`을 실행해 한 행을 검증한다. 측정 종료 후 남은 조회를 채우는 동안 다른 조건은 유지했다. 전체 건수, 10초 단위 실행 분포, 마지막 시작 시각과 실시간 구간 포함 여부를 확인한다.
- 매회 새 로컬 MySQL·Kafka·Redis와 합성 데이터를 사용한다. Worker 2대, 세션 8초, 하트비트 0.5초, Kafka 연결 편도 지연 50ms를 고정한다. 캠페인 30건을 처리한 뒤 실시간 8건을 예열한다. 최소 160ms 간격으로 정상, 담당 Worker의 영수증 대기, 강제 종료와 인계, 인계 후 영수증 대기, 복구 후에 32건씩 측정한다. 정상 30건 이후 다음 캠페인에서 수락 응답 유실을 한 번 주입한다.
- 실시간 API는 클라이언트 POST부터 HTTP 202까지 측정한다. 예열을 뺀 160건을 정렬한 뒤 152번째가 전체 p95다. 장애 구간은 중간 세 구간 96건을 합쳐 다시 계산했다. 각 구간의 p95를 평균하지 않았다. 50ms를 넘은 요청은 별도로 셌다. Mock 수락과 기기 도착은 구분한다.

#### 첫 회차 중단과 비교 대상

순서는 끔 → 켬 → 끔이었다. 1회차에서 실시간 168건과 캠페인 33건의 검증이 끝난 뒤 GET 27,500건이 완료됐지만, 두 독립 조회의 완료 신호를 기다리던 5초 제한에 걸렸다. `StandbyCampaignReadLoad.awaitProbes` 시간 초과와 테스트 JVM의 `Incomplete independent MySQL probe`가 기록됐다. 조회 건수와 최종 JFR 대조가 미확정이다. 이때 실시간 p95는 35.243ms, 50ms 초과는 5/160건, 측정 구간 호스트 CPU는 57.43%였다. **이 값은 아래 차이 계산에서 제외했다.**

1회차에는 조회 종료 뒤 10ms를 더 기다렸다. 예를 들어 조회가 4ms 걸리면 다음 시작은 빨라도 14ms 뒤라 12.5ms 목표와 충돌한다. 마지막 알림 검증 뒤 다른 컨테이너가 시작한 기록도 있다. 두 원인의 기여도는 구분하지 못했다. 2·3회차는 직전 조회 **시작**부터 최소 10ms, 첫 시작부터 순번별 12.5ms 일정, 직전 응답 완료를 모두 지킨다. 종료 제한은 연장하지 않았다. 800건마다 진행 신호를 남기고 종료 시 각 역할의 확인 가능한 최소 완료 건수와 GET 완료 건수를 출력한다.

#### 같은 일정으로 완료한 두 회차

두 회차 모두 110초 목표 구간의 10초 단위 GET 허가량은 11번 모두 2,500건이었고, 최종 응답 검증은 27,500건씩 완료했다. 앱과 테스트 JVM의 조회는 각각 8,800건이었다. 2회차에는 17,600건 모두 MySQL의 일치하는 문장 이력이 있었고 3회차에는 이 수집을 껐다.

| 항목 | 2회차 켬 | 3회차 끔 |
|---|---:|---:|
| GET 종료까지 경과 시간, 완료 신호 확인 포함 | 110.212초 | 110.147초 |
| GET 시작 허가의 예정 시각 대비 지연 p95 | 32.605ms | 1.878ms |
| 마지막 GET 시작 허가 | 109.997초 | 110.000초 |
| 앱 JVM의 마지막 독립 조회 시작 | 109.937초 | 110.027초 |
| 테스트 JVM의 마지막 독립 조회 시작 | 109.935초 | 109.980초 |
| 110초 구간 Mac CPU | 54.75% | 25.29% |
| 실시간 5개 측정 구간 Mac CPU | 45.49% | 25.72% |
| 실시간 필터 요청 스레드 CPU 시간 p95 | 4.479ms | 4.418ms |
| 실시간 API 7개 MySQL 문장 합 p95 | 6.522ms | 3.779ms |
| 실시간 POST부터 HTTP Mock 수락까지 p95 | 461.962ms | 449.119ms |

전체 읽기 건수와 계획한 간격은 같다. 실제 시작 시각에는 편차가 있다. 3회차 앱 조회 중 3건은 첫 JFR 문장 시작 기준 110초를 지나 시작됐다. 2·3회차의 활성 알림 검증은 GET 시작 후 각각 88.978초·87.946초에 끝났다. 두 회차 모두 그동안 조회 부하는 계속됐다.

| 실시간 API 왕복 (ms) | 표본 | p50 | p90 | p95 | p99 | 최대 | 50ms 초과 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 켬 | 160 | 7.820 | 17.633 | 22.067 | 54.257 | 61.460 | 2 |
| 끔 | 160 | 6.855 | 10.019 | 11.156 | 18.154 | 30.981 | 0 |

| 구간 | 각 표본 | 켬 p95 (ms) | 끔 p95 (ms) | 켬 / 끔 50ms 초과 | 켬 / 끔 Mac CPU |
|---|---:|---:|---:|---:|---:|
| 정상 | 32 | 17.285 | 11.848 | 0 / 0 | 49.42% / 33.25% |
| 담당 Worker 대기 | 32 | 22.067 | 12.228 | 1 / 0 | 32.55% / 26.62% |
| 인계 중 | 32 | 25.548 | 10.994 | 0 / 0 | 70.69% / 27.01% |
| 인계 후 대기 | 32 | 32.654 | 14.225 | 1 / 0 | 44.18% / 20.81% |
| 미확정 중 세 구간 합산 | 96 | 25.548 | 12.369 | 2 / 0 | — |
| 복구 후 | 32 | 11.644 | 9.526 | 0 / 0 | 23.71% / 19.79% |

- **관측한 수집 비용**은 연결마다 준비 단계의 세션 확인 1회와 측정 중 이력 조회 1,100회다. 두 연결에서 실행한 이력 조회 2,200회의 중앙값은 0.849ms, p95는 4.126ms, 최대는 91.340ms였다. 10ms 초과는 37회였다. 별도 스레드의 조회 시간은 요청과 병렬로 겹칠 수 있으므로 이 값을 API 지연에 더하지 않는다.
- 실시간 관측 창에서 앱의 독립 조회 JDBC p95는 켬 1.810ms(3,580건), 끔 0.794ms(3,732건)였다. 테스트 JVM에서는 각각 1.804ms(3,585건), 0.760ms(3,737건)였다. 실시간 API의 MySQL 7개 문장은 두 회차 모두 160건 전부 매칭됐다. 두 회차 모두 InnoDB 행 잠금 대기 횟수와 시간이 늘지 않았다.
- 켠 회차에서 50ms를 넘긴 두 요청의 왕복은 54.257ms와 61.460ms였다. 이 중 MySQL 소켓 읽기는 45.883ms와 55.024ms, MySQL 내부 7문장 합은 15.727ms와 27.829ms였다. 소켓 대기와 서버 실행 시간은 겹친다. 2건으로 병목을 확정하지 않는다.
- **호스트 부하가 달랐다.** 시작 때 다른 컨테이너와 Java·DB 프로세스는 모두 0개였다. 2회차에는 실행 약 35~110초에 다른 컨테이너 두 개가 겹쳐 정상 구간부터 인계 후 대기 일부까지 영향을 받았을 수 있다. 실시간 검증 종료 뒤 조회 일정이 끝나기 전에도 두 개가 새로 시작했다. 3회차는 다른 컨테이너가 40초간 보이지 않은 뒤 시작했고 실행 중에도 추가 시작이 관측되지 않았다. 호스트 CPU는 Gradle 진행 로그로 추정한 각 구간 안에 온전히 포함된 `top` 표본 18개씩을 지속 시간으로 가중했다. 각각 약 20.96초·20.78초를 포함하며 Mac 전체 사용률이다.
- 두 회차 모두 다른 컨테이너와 겹치지 않은 복구 후에는 CPU 차이가 3.92%p, API p95 차이가 2.118ms였다. 구간당 32건이며 순서 교차를 완성하지 못했다. 수집기를 끄면 10.911ms를 절약한다고 결론 내릴 수 없다. 다음 별도 실험에서는 다른 테스트가 없는 시간에 최종 일정으로 **끔 → 켬**을 측정한다. 각 구간의 호스트 부하와 수집 스레드 CPU도 함께 확인한다. 운영 코드와 DB 설정은 유지한다.

#### 정합성과 재개 지점

- 1·2·3회차의 Worker 강제 종료 후 재할당까지 각각 8.552초·8.277초·8.445초가 걸렸다. 캠페인 수락 미확정 시 Kafka 커밋 30과 로그 끝 32를 유지했다. 증빙을 등록하고 후속 작업까지 끝내면 커밋이 33에 도달했다. 등록 시작부터 후속 수락까지 2.526초·1.174초·2.670초였다.
- 매회 캠페인 33건과 예열 포함 실시간 168건에서 호출 수, 고유 영수증, DB 결과와 오프셋을 검증했다. 실시간 Kafka 최종 오프셋은 순서대로 `65/52/51`, `54/54/60`, `44/69/55`였다. 세 회차 합산 캠페인 99건·실시간 504건에서 유실·추가 호출·중복 수락·최종 미확정은 각각 0건이었다. 실시간 재시도와 DLQ도 없었다.
- KST 02시 39분~02시 54분, 격리한 로컬 복사본에서 선택 단위 테스트를 최초 62개, 수정 후 63개 새로 실행해 모두 통과했다. 합성 장애 실험은 컴파일 산출물을 재사용했고 시험 본체는 3회 새로 실행했다. 1회차 계측 종료 실패, 2·3회차 성공, 건너뜀 0회였다. 실시간 POST 시간 초과는 없었다. 운영 소스와 기존 작업은 보존했다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 실행하지 않았다.
- 3회 모두 `recovered` 검증이 끝났다. 재발송할 알림은 없다. 1회차의 독립 조회 완료 건수와 이전 B4의 미확정 결과는 그대로 남긴다. 이번 묶음은 3회에서 종료했다. 실험 중 잠자기는 관측되지 않았고 시험 컨테이너는 정리됐다. 다른 컨테이너와 시스템 설정에는 손대지 않았다.

#### 재실행과 중단 시 확인

`build/reports/preparedFcmRealtimeProbeTrial/progress/` 아래 각 실행의 JSONL은 기존 파일에 덮어쓰지 않는다. `START`와 `VERIFIED`를 대조하고, 시간 초과 시 `verifiedThrough`, `confirmed202`, `unconfirmedPost`, `phaseNotSent`와 후속 DB·Kafka 증거를 확인한다. [기존 시간 초과 처리](#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조)를 유지했다. 확인 전 재발송하지 않는다. 조회 완료 신호가 누락되면 `FCM_FIXED_PROGRESS`는 확인된 하한만 제공한다. 알림 검증 성공과 계측 성공을 따로 판정한다.

원자료의 `excluded`는 1회차의 진행 기록과 진단 근거, `runs`는 동일한 도구로 완료한 회차다. `fixedReads`의 마지막 칸은 110초 이후 시작 건수다. GET은 허가 시각, 독립 조회는 JVM별 첫 JFR 문장 시작 시각을 기준으로 계산했다. `appQueries`·`testQueries`는 첫 예열 필터부터 마지막 실시간 필터까지의 조회만 담으므로 창 안의 건수는 달라질 수 있다. 시간 경계에서 제외된 조회도 전체 건수 검증에 포함했다. `journal`, `rows`, `cpuSamples`, `dockerEvents`와 수집을 켠 회차의 `appHistory`·`testHistory`에서 근거를 확인할 수 있다.

아래 기본 명령은 독립 조회의 상세 이력을 끈 채 한 회 실행한다. 수집을 켰던 진단 회차를 재현할 때만 `-PpreparedFcmSelectHistory=true`를 추가한다. [기본값 검증](#기본-실행에서-독립-조회-상세-이력-끄기)에서 두 JVM의 동작을 확인했다. 실험 중에만 `caffeinate -i`를 적용했다.

```sh
caffeinate -i ./gradlew --offline --no-daemon --console=plain --max-workers=3 --info \
  -PpreparedFcmRealtimeTiming=true -PpreparedFcmFixedReads=true \
  -PpreparedFcmRealtimeJfr=true \
  -PpreparedFcmRealtimeSelectProbe=true -PpreparedFcmRealtimePollOrder=0000 \
  -PpreparedFcmRealtimeReadRps=400,400,400,400 preparedFcmRealtimeProbeTrial \
  --tests '*PreparedFcmCampaignIntegrationTest.comparesIndependentSelectsAcrossJvms'
```

### 다른 테스트 컨테이너 없이 독립 조회 이력 끔과 켬 비교

2026-12-16 · [요청별 원자료와 진행 기록](experiments/prepared-fcm-local-realtime-observer-reverse-2026-12-16.json) · [이전 세 회차와 실행 명령](#독립-select-이력-수집-비용과-실시간-api-지연)

**실시간 API p95는 끔 19.269ms, 켬 26.597ms로 두 회차 모두 50ms 이내였다.** 차이는 7.328ms였다. 이전에 다른 컨테이너가 없던 끔 회차의 p95는 11.156ms였다. 설정이 같은 끔 회차끼리도 8.113ms 차이가 났다. 이번 한 쌍으로 상세 이력 수집이 지연에 미치는 영향을 확정하지 않는다.

#### 대조 조건과 실제 읽기량

- 서울 시간 03시 46분~03시 52분에 [이전 명령](#독립-select-이력-수집-비용과-실시간-api-지연)에서 `-PpreparedFcmSelectHistory=false` → `true` 순서로 한 번씩 실행했다. 직전 성공 회차별 Gradle 인자와 소스·설정 18개 파일의 SHA-256이 일치했다. 같은 순번 주석을 단 `SELECT 1`을 두 JVM에서 실행했다. 켠 회차만 별도 연결 두 개가 8건마다 상세 이력을 읽었다. API의 완료 문장과 파일 대기 수집, JFR은 유지했고 현재 대기 조회는 끈 상태였다.
- 두 회차의 시작 직전 Docker 컨테이너는 0개였다. 매회 새 MySQL·Kafka·Redis와 정리용 Ryuk의 시작·제거를 각각 확인했다. 이외 컨테이너가 시작한 기록은 없었다. 다른 실험이 겹치면 정합성 기록을 보존하고 해당 회차를 비교에서 빼기로 했다. 이번에 제외한 회차는 없다.
- 최초 프로세스 확인에서 누락된 Java 프로세스 하나가 두 회차의 프로세스 트리 표본 47개·46개에 잡혔다. 6일 이상 실행 중이었고 측정 구간을 포함한 5초 간격 관측에서 모두 대기 상태, CPU 0.0%였다. 약 91초·131초 동안 누적 CPU 증가분은 0.03초·0.06초여서 유휴 상태로 판단했다. 짧은 작업과 Mac의 다른 부하까지 배제할 수는 없다. 실행 프로세스에만 `caffeinate -i`를 적용했으며 잠자기·깨우기 기록은 없었다.

| 항목 | 끔 | 켬 |
|---|---:|---:|
| 8개 클라이언트의 GET 정상 응답 | 27,500 | 27,500 |
| GET 종료 확인까지 걸린 시간 | 110.130초 | 110.136초 |
| 실제 초당 GET 완료량 | 249.70 | 249.69 |
| GET 시작 허가 10초 구간별 최소~최대 | 2,498~2,502 | 2,457~2,543 |
| 앱 / 테스트 JVM 독립 조회 | 8,800 / 8,800 | 8,800 / 8,800 |
| 이력 추가 조회 | 0 | 2,200 |
| Mac CPU, 실시간 측정 구간 | 32.26% | 39.14% |
| Mac CPU, 110초 전체 구간 | 36.64% | 34.87% |
| API 필터 요청 스레드 CPU 시간 p95 | 4.440ms | 5.256ms |

두 회차 모두 110초 일정, GET 목표 초당 250건·상한 400건, 각 JVM의 독립 조회 목표 초당 80건·시작 간격 하한 10ms를 유지했다. 10초별 실제 시작 시각에는 편차가 있었다. 각 조회는 한 행을 검증했고 JFR 순번과 완료 건수를 대조했다. 켠 회차는 MySQL 이력 17,600건이 모두 연결됐다. 추가 조회 2,200회의 p95는 2.271ms, 10ms 초과는 12회였다. 이 시간에는 응답 대기가 포함되며 수집 스레드의 CPU 시간은 따로 측정하지 않았다.

Mac CPU는 시작·종료 시각을 Gradle 로그로 추정하고 해당 구간에 온전히 포함된 `top` 표본을 시간으로 가중했다. 실시간 5개 측정 구간은 각각 17개 표본으로 19.812초와 19.829초를 포함했다. 측정 중에는 켬이 6.88%p 높았지만 110초 전체에서는 1.77%p 낮았다. 호스트 CPU 증가분을 수집기의 CPU 비용으로 해석하지 않는다.

#### 실시간 지연 분포와 50ms 초과 표본

예열 8건을 제외하고 각 구간에 32건씩 보냈다. API는 실시간 POST부터 HTTP 202까지의 왕복이다. p95는 정렬한 값 중 전체 160건의 152번째, 장애 중 96건의 92번째다. 지속 시간의 단위는 ms다.

| 회차 | 표본 | p50 | p90 | p95 | p99 | 최대 | 50ms 초과 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 끔 | 160 | 6.590 | 12.625 | 19.269 | 59.222 | 80.843 | 2 |
| 켬 | 160 | 7.305 | 16.644 | 26.597 | 60.282 | 217.440 | 3 |

| 구간 | 각 표본 | 끔 p95 | 켬 p95 | 끔 / 켬 50ms 초과 | 끔 / 켬 Mac CPU |
|---|---:|---:|---:|---:|---:|
| 정상 | 32 | 8.377 | 47.978 | 0 / 1 | 27.56% / 46.38% |
| 담당 Worker 대기 | 32 | 8.787 | 25.415 | 0 / 0 | 23.24% / 44.55% |
| 인계 중 | 32 | 21.331 | 28.177 | 1 / 1 | 29.74% / 38.79% |
| 인계 후 대기 | 32 | 29.146 | 34.139 | 0 / 1 | 50.72% / 34.23% |
| 미확정 중 세 구간 합산 | 96 | 21.834 | 28.177 | 1 / 2 | — |
| 복구 후 | 32 | 14.963 | 16.030 | 1 / 0 | 30.65% / 33.63% |

| 회차 | 순번과 구간 | API | API의 MySQL 소켓 읽기 | MySQL 내부 7문장 합 | 앱 / 테스트 JVM의 최장 독립 조회 왕복 |
|---|---|---:|---:|---:|---:|
| 끔 | 77 인계 중 | 59.222 | 45.542 | 17.608 | 11.060 / 11.786 |
| 끔 | 149 복구 후 | 80.843 | 67.955 | 6.616 | 22.194 / 24.650 |
| 켬 | 15 정상 | 60.257 | 52.818 | 14.847 | 12.925 / 10.877 |
| 켬 | 96 인계 중 | 217.440 | 161.253 | 10.755 | 90.886 / 59.826 |
| 켬 | 111 인계 후 대기 | 60.282 | 52.275 | 15.549 | 8.820 / 14.229 |

- 순번은 예열을 포함한다. 각 요청의 필터 구간과 겹친 독립 조회 중 가장 긴 한 건의 전체 시간을 JVM별로 표시했다. 켬 96번에서 앱 5,629번째와 테스트 JVM 5,630번째의 MySQL 내부 실행은 각각 0.152ms·2.577ms였다. API와 두 독립 연결의 MySQL 소켓 읽기가 동시에 겹친 구간의 합은 138.170ms였다. 테스트 JVM의 시각을 ±1ms 옮겨도 각각 136.878ms·137.970ms였다. 세 경로가 함께 응답을 기다렸지만 전송, 호스트 스케줄링, DB 내부 실행 전 대기 중 어디서 지연됐는지 분리할 수 없다.
- 두 회차 전체 측정 요청 320건 모두 MySQL 7문장을 대조했다. InnoDB 행 잠금 대기 횟수와 시간 증가분은 각각 0이었다. 소켓 대기와 문장 실행 시간은 겹친다. HTTP Mock 영수증 저장까지의 별도 실시간 p95는 끔 454.657ms, 켬 463.655ms였다. 실제 기기 도착은 측정하지 않았다.

#### 검증 완료와 재개 지점

- 캠페인 응답 유실 후 담당 Worker 강제 종료부터 재할당까지 끔 8.451초·켬 8.280초가 걸렸다. 미확정 중 Kafka 커밋 30과 로그 끝 32를 확인했다. 영수증 증빙 등록 시작부터 다음 캠페인 수락까지 각각 1.128초·1.153초였고 마지막 후속 처리 뒤 두 회차 모두 33까지 커밋했다.
- 캠페인 66건과 예열 포함 실시간 336건의 고유 영수증·DB·공급자 호출 수가 일치했다. 유실·중복 수락·추가 호출·최종 미확정은 각각 0건이었다. 실시간 Kafka 최종 오프셋은 끔 `55/56/57`, 켬 `58/60/50`이었고 재시도·DLQ는 없었다.
- 두 회차의 `START`·`VERIFIED` 24개를 저장된 JSONL과 JUnit 출력에서 대조했다. 모두 `recovered`에서 실시간 168건의 202 응답과 영수증을 확인했다. POST·조회 완료 신호 시간 초과는 없었다. 원자료의 `journal`은 중간 상태, `postOver50`은 느린 요청, `fixedReads`와 `cpuIntervals`는 조회 일정과 CPU 근거다. 중단 시에는 [기존 타임아웃 처리](#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조)에 따라 마지막 검증 완료와 미확정 요청을 분리한다. 앞선 첫 회차의 조회 건수와 B4의 미확정 기록은 그대로 유지했다.
- 선택 단위 테스트 63개와 합성 장애 실험 2회가 새로 통과했다. 실험은 컴파일 결과를 재사용했다. 건너뜀은 없었다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 실행하지 않았다. 운영 코드와 시스템 설정은 변경하지 않았다.
- **이번 두 회차로 종료했다.** 이전 켬 회차에는 다른 테스트가 겹쳐 비교 쌍으로 합산하지 않았다. 수집 비용을 더 좁혀 볼 때는 같은 일정과 비슷한 호스트 부하에서 켬 → 끔 역순 한 쌍을 별도로 측정한다. 다른 테스트가 겹치거나 조회량이 맞지 않는 회차는 정합성 기록을 보존하고 성능 비교에서 제외한다. 수집 스레드 자체의 CPU도 별도로 측정한 뒤 설정 변경을 판단한다.

### 독립 조회 이력 켬과 끔 역순 비교 및 수집 스레드 CPU

2026-12-16 · [실험 원자료와 진행 기록](experiments/prepared-fcm-local-realtime-observer-cpu-2026-12-16.json) · [지난 끔 → 켬 비교](#다른-테스트-컨테이너-없이-독립-조회-이력-끔과-켬-비교)

**순서를 바꿔도 전체 실시간 API p95는 이력을 켠 회차가 더 높았다.** 켬과 끔의 차이는 지난 7.328ms에서 이번 4.264ms로 줄었다. 이번에는 50ms를 넘은 요청이 양쪽 모두 1건이었다. 미확정 장애 구간만 보면 켬 14.208ms, 끔 15.800ms로 전체와 방향이 달랐다.

| 순서 | 추가 이력 | 각 표본 | API p50 | p95 | p99 | 최대 | 50ms 초과 | 실시간 구간 Mac CPU |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 지난 1회차 | 끔 | 160 | 6.590 | 19.269 | 59.222 | 80.843 | 2 | 32.26% |
| 지난 2회차 | 켬 | 160 | 7.305 | 26.597 | 60.282 | 217.440 | 3 | 39.14% |
| 이번 1회차 | 켬 | 160 | 7.266 | 20.101 | 46.063 | 54.505 | 1 | 30.41% |
| 이번 2회차 | 끔 | 160 | 6.915 | 15.837 | 31.461 | 71.344 | 1 | 40.51% |

시간 단위는 ms다. API는 실시간 POST부터 HTTP 202까지 측정했다. 두 비교에서 각 설정의 320건을 합쳐 다시 계산한 p95는 켬 24.708ms, 끔 16.327ms였다. 50ms 초과는 4건과 3건이었다. 호스트 부하와 순서가 다르고 수집 스레드 CPU는 이번에만 계측했다. 설정별로 두 회차가 전부여서 이 차이를 일반적인 수집 비용으로 쓰기 어렵다.

#### 수집 스레드는 CPU를 얼마나 썼나

[SelectHistory](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SelectHistory.java)의 독립 조회 이력 전용 스레드에서 [JDK 21 ThreadMXBean](https://docs.oracle.com/en/java/javase/21/docs/api/java.management/java/lang/management/ThreadMXBean.html#getCurrentThreadCpuTime())으로 현재 스레드 CPU 누적값을 읽었다. 같은 스레드에서 첫 작업 시작부터 마지막 작업 종료까지의 차이를 구했다. 각 작업의 시작과 끝에서도 차이를 구해 조회, 결과 매칭, JDBC 자원 반환에 쓴 CPU를 계산했다. 스레드가 바뀌거나 누적값이 음수이거나 감소하면 해당 실험을 실패 처리한다.

| 수집 스레드 | 이력 조회 | 누적 CPU | 작업 중 CPU 합 | 작업당 CPU p95 | 작업당 경과 시간 p95 | 110초 동안 코어 1개 대비 |
|---|---:|---:|---:|---:|---:|---:|
| 앱 JVM | 1,100 | 238.364ms | 200.105ms | 0.362ms | 2.277ms | 0.217% |
| 테스트 JVM | 1,100 | 203.868ms | 178.138ms | 0.332ms | 2.094ms | 0.185% |
| 두 스레드 합계 또는 전체 작업 p95 | 2,200 | 442.232ms | 378.243ms | 0.350ms | 2.188ms | 0.402% |

- 누적 CPU에는 작업 사이에 스레드가 사용한 CPU 63.989ms가 포함된다. 2,200회 작업의 경과 시간 합은 2,250.721ms, 그중 작업 중 CPU를 뺀 합은 1,872.478ms였다. 이 차이에는 응답 대기, 스케줄링과 측정 경계 차이가 섞인다. 두 스레드가 병렬로 동작해서 경과 시간을 API 시간에 더할 수 없다.
- 끔에서는 추가 이력 수집 스레드 두 개를 만들지 않았다. 두 설정 모두 MySQL Performance Schema, 실시간 API의 7문장 이력과 파일 대기, JFR과 독립 조회를 유지했다. 이번 측정 범위에는 MySQL 서버가 이력 SQL 실행에 쓴 CPU와 공통 API 계측 스레드의 CPU는 포함되지 않는다. CPU 카운터를 읽는 비용도 일부 들어간다.
- 호스트 CPU는 이번엔 켬이 10.10%p 낮았다. 110초 전체 구간도 켬 32.29%·끔 43.00%였다. 실시간 구간에서는 Gradle 진행 시각 안에 포함된 `top` 표본 20개·18개를 시간 가중했다. 관측 길이는 23.584초·20.925초다. 한 코어 기준인 수집 스레드 사용률과 Mac 전체 사용률은 분모가 다르다. 두 수집 스레드의 CPU만으로 API p95 차이를 설명할 근거는 부족하다.

#### 일정과 50ms 초과 요청

- [이전 실행 명령](#독립-select-이력-수집-비용과-실시간-api-지연)으로 `-PpreparedFcmSelectHistory=true` → `false`를 각각 한 번 실행했다. 직전과 같은 110초 일정, GET 클라이언트 8개, 초당 목표 250건·상한 400건, 각 JVM의 독립 조회 12.5ms 간격이었다. 지난 두 회차와 비교한 파일 18개 중 수집기와 해당 단위 테스트 2개만 변경했다. 두 회차의 코드는 같았다.
- 회차마다 GET 27,500건의 결과와 캠페인 ID를 확인했고 앱과 테스트 JVM에서 각각 8,800건의 독립 조회를 확인했다. GET 완료 신호까지 포함한 처리량은 켬 249.57건/초, 끔 249.63건/초였다. 10초 단위 GET 시작 허가량은 2,499~2,501건과 2,500건이었다. 켬에서는 17,600건 전부 MySQL 이력과 연결됐다.
- 실시간 8건을 예열한 뒤 아래 다섯 구간에서 각각 32건씩 측정했다. 장애 합산 p95는 중간 세 구간의 원자료 96건으로 계산했다.

| 구간 | 켬 p95 (ms) | 끔 p95 (ms) | 켬 / 끔 50ms 초과 |
|---|---:|---:|---:|
| 정상 | 22.894 | 16.327 | 1 / 1 |
| 담당 Worker 대기 | 10.617 | 15.872 | 0 / 0 |
| 인계 중 | 10.531 | 9.586 | 0 / 0 |
| 인계 후 대기 | 26.953 | 14.257 | 0 / 0 |
| 미확정 중 세 구간 합산 | 14.208 | 15.800 | 0 / 0 |
| 복구 후 | 35.214 | 24.026 | 0 / 0 |

두 초과 요청은 모두 정상 구간이었다. 예열 포함 켬 40번은 API 54.505ms 중 MySQL 소켓 읽기 37.507ms, MySQL 내부 7문장 합 16.747ms였다. 끔 25번은 각각 71.344ms, 62.503ms, 16.668ms였다. 소켓 읽기와 문장 시간은 겹친다. 전체 320건의 API 문장을 대조했으며 두 회차 모두 InnoDB 행 잠금 대기 시간·건수가 증가하지 않았다.

#### 정합성, 격리와 재개 지점

- 04시 03분~04시 09분 KST에 두 회차를 마쳤다. 각 시작 전 컨테이너 0개, 실행 중 MySQL·Kafka·Redis·Ryuk 각 1개만 확인했다. Docker 이벤트로 실험 컨테이너 8개의 시작과 제거를 확인했다. 다른 테스트와 겹쳐 제외한 회차는 없었다. 장기 실행 Java 프로세스 한 개는 47개·46개 표본에서 대기 상태, CPU 0.0%로 관측됐고 누적 CPU 증가분은 0.06초·0.05초였다. 다른 프로세스에 손대지 않았고 실험에만 `caffeinate -i`를 적용했다. 잠자기 기록은 없었다.
- 캠페인 수락 응답이 유실된 뒤 담당 Worker를 종료하고 재할당까지 켬 8.138초·끔 8.636초가 걸렸다. 미확정 중 Kafka 커밋 30·로그 끝 32를 지켰다. 증빙 등록을 시작하고 후속 캠페인이 수락되기까지 1.808초·2.300초였다. 두 회차 모두 마지막 커밋은 33이었다.
- 지난 비교와 이번 비교는 각각 캠페인 66건과 예열 포함 실시간 336건을 검증했다. 양쪽 모두 유실·중복 수락·추가 호출·최종 미확정 0건이었다. 이번 실시간 오프셋은 켬 `72/47/49`, 끔 `61/53/54`로 합계 각각 168이었다. 실시간 재시도·DLQ도 없었다. 로컬 Mock 수락까지의 검증이며 실제 단말 도착은 측정하지 않았다.
- 선택 단위 테스트 66개와 합성 장애 실험 2회가 새로 통과했다. 컴파일 결과를 실험에서 재사용했고 건너뜀은 없었다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 실행하지 않았다. 운영 코드와 DB 설정은 유지했다.
- 두 회차 모두 `recovered`에서 실시간 168건의 202 응답·영수증·오프셋을 대조했다. 진행 기록 24개가 JUnit 출력과 일치했고 POST·조회 종료 신호 타임아웃은 없었다. 원자료의 `runs[].readerCost`와 `appHistory.polls`·`testHistory.polls`에 스레드별 CPU, `postOver50`에 초과 요청, `journal`에 중간 기록이 있다. 중단 시 기존 [타임아웃 처리](#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조)에 따라 마지막 검증과 미확정 요청을 분리한다. 이전 B4와 과거 조회 종료 실패의 미확정 기록은 유지한다.
- **이번 비교는 종료했다.** 상세 이력은 필요할 때만 켜는 기존 방식을 유지한다. 수집용 SQL과 공통 대기를 구분한 후속 결과는 다음 절에 기록했다.

### 상세 이력 조회의 서버 비용과 세 연결의 동시 대기

2026-12-16 · [재분석 자료와 SQL 대조 96쌍](experiments/prepared-fcm-local-realtime-reader-sql-2026-12-16.json) · [끔 → 켬](#다른-테스트-컨테이너-없이-독립-조회-이력-끔과-켬-비교) · [켬 → 끔](#독립-조회-이력-켬과-끔-역순-비교-및-수집-스레드-cpu)

**상세 조회 한 번에 MySQL이 더 일하는 것은 확인했다. 두 비교에서 API p95가 높아진 이유는 미확정이다.** 별도 MySQL에서 같은 시점의 가벼운 조회와 비교한 문장 경과 시간 차이의 중앙값은 0.457ms였다. 이전 부하에서 50ms를 넘은 7건 모두 세 연결의 응답 대기가 겹쳤지만, 그 시간이 요청의 절반을 넘은 건 2건이다. 이력 수집을 꺼도 초과 3건이 있었다.

#### 이전 실험에서 실제로 기록한 SQL

원본 네 회차의 JUnit XML과 진행 파일 해시를 대조했다. 매회 110초 동안 캠페인 GET 27,500회, 앱과 테스트 JVM에서 독립 `SELECT 1` 각 8,800회였다. 총 독립 조회 70,400회 중 켬 두 회차의 35,200회는 MySQL 문장 이력과 전부 연결됐다. 두 설정 모두 API 쪽 이력 조회가 회차당 168회 있었다. 켬에만 별도 수집기 두 개가 시작 전 연결 매핑을 각 한 번 하고 독립 조회 8건마다 이력을 읽었다. **부하 중 추가 수집 SELECT는 회차당 2,200회, 총 4,400회**다. 이는 계측 대상별 횟수다. 전체 DB의 모든 SELECT를 집계하지 않았다.

| 비교 순서 | 독립 조회 JFR 표본 | 독립 JDBC p95 | 독립 MySQL p95 | JDBC 10ms 초과 | 그중 MySQL도 10ms 초과 | 수집용 조회 경과 p95 | 수집용 조회 10ms 초과 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 끔 | 7,173 | 1.090 | 미수집 | 32 | 미수집 | — | — |
| 1 켬 | 7,230 | 1.450 | 0.157 | 29 | 1 | 2.271 | 12 |
| 2 켬 | 7,271 | 1.657 | 0.173 | 41 | 0 | 2.150 | 21 |
| 2 끔 | 7,352 | 1.170 | 미수집 | 23 | 미수집 | — | — |

단위는 ms다. 독립 조회의 JDBC와 MySQL 대조 범위는 첫 예열 필터부터 마지막 필터까지이며 구간 사이의 공백을 포함한다. 켬에서 JDBC 10ms 초과 70건 중 69건은 문장 경과 시간이 10ms 이하였다. 수집용 조회 경과는 각 회차 전체 2,200회의 `queryNs`로 준비와 결과 읽기를 포함한다. 기존 `serverPs`는 해당 수집기가 읽어 온 **독립 조회**의 시간이다. 수집기 자신의 SQL 실행 시간은 이전 부하에서 기록되지 않았다.

#### 같은 요청에서 비교한 API, JDBC와 MySQL

예열 8건을 제외하고 각 160건을 POST 순번으로 연결했다. API는 202 응답까지다. JDBC와 MySQL은 같은 7개 작업인 자동 커밋 해제·알림 INSERT·레인 UPDATE·작업 INSERT·Outbox INSERT·COMMIT·자동 커밋 복원을 요청별로 합친 뒤 각각 p95를 구했다. 아래 시간은 ms다.

| 비교 순서 | API p95 | 50ms 초과 | JDBC 7개 p95 | MySQL 7개 p95 | 세 연결 동시 대기 1ms 이상 | 요청별 동시 대기를 뺀 p95 |
|---|---:|---:|---:|---:|---:|---:|
| 1 끔 | 19.269 | 2 | 12.461 | 6.479 | 3 | 19.269 |
| 1 켬 | 26.597 | 3 | 18.692 | 7.934 | 8 | 25.645 |
| 2 켬 | 20.101 | 1 | 10.940 | 5.847 | 4 | 20.101 |
| 2 끔 | 15.837 | 1 | 10.990 | 5.641 | 1 | 15.837 |

- API, 앱 독립 조회, 별도 JVM 독립 조회의 MySQL 소켓 읽기 시간대가 **셋 모두 겹치는 구간**을 합쳤다. JFR이 기록한 1ms 이상 읽기만 보인다. 소켓 대기는 MySQL 문장 실행 시간과 겹칠 수 있다. 마지막 열은 같은 요청에서 교집합을 빼고 다시 정렬한 민감도 계산이다. 실제로 없앨 수 있는 시간은 알 수 없다.
- 켬에서 끔을 뺀 요청당 **평균** 차이는 첫 비교에서 API +2.784ms, JDBC 7개 +2.124ms, MySQL 7개 +0.693ms, 동시 대기 +0.802ms였다. 역순에서는 각각 +0.571ms, +0.171ms, +0.165ms, −0.078ms였다. 동시 대기 차이의 방향이 바뀌었다. 교집합을 빼도 p95 차이가 6.376ms·4.264ms 남는다. 두 비교 모두 이력 수집의 영향이 어느 정도인지는 확정할 수 없다.
- 정상·미확정·복구 후 표본은 매회 32·96·32건이다. 미확정 중 API p95는 첫 비교에서 끔 21.834ms·켬 28.177ms였고, 역순에서는 켬 14.208ms·끔 15.800ms였다. 두 비교 모두 InnoDB 행 잠금 대기 증가량은 0건이었다.

| 비교와 예열 포함 순번 | API | JDBC 7개 | MySQL 7개 | API 소켓 읽기 | 동시 대기 |
|---|---:|---:|---:|---:|---:|
| 1 끔 #77 | 59.222 | 46.956 | 17.608 | 45.542 | 10.519 |
| 1 끔 #149 | 80.843 | 70.205 | 6.616 | 67.955 | 57.033 |
| 1 켬 #15 | 60.257 | 53.890 | 14.847 | 52.818 | 17.781 |
| 1 켬 #96 | 217.440 | 162.753 | 10.755 | 161.253 | 138.170 |
| 1 켬 #111 | 60.282 | 53.127 | 15.549 | 52.275 | 13.443 |
| 2 켬 #40 | 54.505 | 40.823 | 16.747 | 37.507 | 1.751 |
| 2 끔 #25 | 71.344 | 63.820 | 16.668 | 62.503 | 26.679 |

- 50ms 초과 7건에서 동시 대기 비율의 중앙값은 29.5%였다. 별도 JVM의 시간을 ±1ms 이동해도 7건 모두 1ms 이상 겹쳤다. 50ms 이하에서는 633건 중 9건이 겹쳤다. 긴 요청은 우연히 겹칠 기회도 많다.
- 시간대를 어긋나게 한 대조에서는 끝이 잘릴 수 있는 마지막 요청을 매회 하나씩 제외했다. API 시각을 고정하고 두 독립 조회 기록을 함께 −80ms, 원래 시각, +80ms로 옮겼을 때 교집합이 1ms 이상인 건 각각 636건 중 9·16·17건, 초과 7건 중 4·7·6건이었다. 응답 지연이 길게 이어지면 이동한 대조에서도 겹친다. 관측된 동시성만으로 호스트, Docker, DB, JVM 중 원인을 특정할 수 없다.
- 이전 수집기에는 절대 시작 시각이 없다. [조회 완료 후 제출하는 코드](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/RealtimeSelectProbe.java)를 따라 8번째 조회 종료와 다음 조회 시작 사이에 제출했다고 보고 `queuedNs`를 더했다. 앞뒤 조회를 모두 확보한 1,813/4,400회에서만 범위를 계산했다. 켬의 초과 4건은 이 범위에서 수집 작업과 겹쳤고, 해당 작업이 10ms를 넘은 요청은 #96 한 건이었다. 이 범위로 서버에서 두 문장이 함께 실행됐는지는 알 수 없다.

#### 수집용 SQL 자체를 측정한 별도 대조

이전 자료에 부족한 문장 시간을 확인하려고 [ReaderSqlCostTest](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/ReaderSqlCostTest.java)를 1회 실행했다. 앱 부하와 알림 발송은 추가하지 않았다.

```sh
./gradlew --offline --no-daemon --console=plain --max-workers=3 --info preparedFcmRealtimeProbeTrial \
  --tests '*ReaderSqlCostTest.pairsHistorySqlWithLightweightRead'
```

로컬 MySQL 8.4.8 한 대에서 독립 조회 한 연결을 12.5ms 목표 간격으로 구동했다. 이력 16건을 채운 뒤 조회 8건마다 두 연결에서 [실제 수집용 SQL](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SelectHistory.java)과 `SELECT 1`을 동시에 시작했다. 8쌍씩 연결 역할을 교차했다. 예열 16쌍을 제외한 96쌍에서 각 연결이 수집 역할을 48회씩 맡았다. 두 클라이언트 호출은 96쌍 모두 겹쳤고 시작 시각 차이 p95는 0.017ms였다.

MySQL은 [연결 스레드별로 최근 완료한 문장](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-statements-history-table.html)을 보관한다. 네 번째 연결로 각 블록이 끝난 뒤에만 두 이력을 읽었다. 스레드·순번 주석을 포함한 SQL 전체·이벤트 순서·반환 행 수를 검증했다. [TIMER_WAIT](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-timing.html)는 문장 경과 시간을 나타내며 피코초를 ms로 환산했다. 서버 CPU 사용량은 측정하지 않았다.

| 측정 대상 | MySQL p50 | MySQL p95 | JDBC p50 | JDBC p95 | 검사 / 반환 행 |
|---|---:|---:|---:|---:|---:|
| 가벼운 조회 | 0.071 | 0.214 | 1.112 | 1.987 | 1 / 1 |
| 상세 이력 | 0.559 | 1.122 | 1.637 | 3.125 | 33 / 16 |
| 같은 쌍의 상세 − 가벼운 조회 | +0.457 | +0.930 | +0.446 | +1.473 | — |

각 쌍에서 먼저 차이를 계산했다. 상세 조회의 서버 시간이 96쌍 모두 길었고 두 연결별 차이의 중앙값은 +0.473ms·+0.454ms였다. JDBC는 95쌍에서 더 길었으며 두 조건 모두 10ms 초과는 없었다. 별도 대조는 JVM 한 개, 조회 대상 한 연결, 다른 부하가 없는 조건이다. 기존 4,400회에 이 값을 대입하거나 비동기 조회 시간을 API에 더하지 않는다.

#### 정합성과 종료 지점

- 이전 네 회차의 진행 기록 48개와 JUnit 출력이 일치했다. 모두 `recovered`까지 실시간 168건씩 응답·영수증·발행·오프셋을 확인했다. 캠페인은 회차별 미확정 중 커밋 30·로그 끝 32 유지, 증빙 확인 후 커밋 33이었다. 캠페인 132건과 예열 포함 실시간 672건의 유실·중복 수락·추가 호출·최종 미확정 0건, 실시간 재시도·DLQ·POST 타임아웃 0건이다. 범위는 로컬 Mock 수락까지다.
- 이번에는 04시 22분 KST에 별도 대조만 새로 시작했다. 시작 전 실행 중인 컨테이너와 다른 활성 Java·DB 실험은 없었다. Mac CPU 사용률은 시작 직전 22.2%였다. 장기 대기 Java 한 개는 7개 표본에서 사용률 0.0%였다. 실험 중에만 `caffeinate -i`를 적용했다. Docker 이벤트에서 MySQL과 Ryuk의 시작과 제거를 확인했다. 다른 컨테이너 시작이나 잠자기는 관측되지 않았다.
- 격리한 작업 사본에서 선택 단위 테스트 66개와 SQL 대조 1개를 새로 실행해 통과했다. 건너뜀은 없었다. 운영 코드와 시스템 설정은 유지했다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 실행하지 않았다.
- 결과 파일의 `runs[].rows`는 `definitions.rowColumns` 순서다. `calibration.timeline`과 `blocks`에서 14/14 블록의 저장과 검증을 확인했다. 중단 시 검증되지 않은 블록은 제외하고, 새 세션에서 예열부터 다시 시작한다. 과거 다른 실험의 미확정 기록은 유지한다. 이번 작업은 종료했고 예약한 실행은 없다.
- **판단** 상세 수집은 진단에만 사용한다. 이후 같은 부하에서 수집 연결별 SELECT 횟수와 `SUM_TIMER_WAIT`을 대조한 결과를 다음 절에 기록했다. 현재 결과로 운영 코드를 변경하거나 같은 p95 실험을 반복할 근거는 부족하다.

### 같은 부하에서 상세 이력 수집 연결별 SELECT 누적값

2026-12-16 · [수집 연결 전후 값과 진행 기록](experiments/prepared-fcm-local-realtime-reader-counters-2026-12-16.json) · [직전 SQL 단독 대조](#상세-이력-조회의-서버-비용과-세-연결의-동시-대기)

**상세 이력 수집으로 초당 평균 20회의 SELECT가 추가됐다.** 110초 동안 두 연결에서 측정한 MySQL 문장 경과 시간의 합은 1회차 572.173ms, 2회차 854.105ms였다. 회차마다 실험 밖의 작업도 겹쳐서 전체 API 지연에 대한 인과적 판단은 보류한다.

#### 연결별 전후 대조

[기존 실행 명령](#독립-select-이력-수집-비용과-실시간-api-지연)에서 `-PpreparedFcmFixedReads=true`와 `-PpreparedFcmSelectHistory=true`를 유지했다. 각 회차에 캠페인 GET 27,500회와 독립 `SELECT 1` 17,600회가 완료됐다. 앱 JVM과 테스트 JVM에서 각각 8,800번 독립 조회를 실행하고 8건마다 별도 연결로 이력을 읽었다. 두 회차 모두 상세 수집을 켰다.

| 회차와 수집 연결 | SELECT 전 → 후 | 추가 횟수 | 누적 시간 전 → 후 (ms) | 증가량 (ms) | 1회 평균 (ms) | 반환 행 |
|---|---:|---:|---:|---:|---:|---:|
| 1 앱 JVM | 2 → 1,102 | 1,100 | 0.757 → 266.183 | 265.426 | 0.241 | 17,593 |
| 1 테스트 JVM | 2 → 1,102 | 1,100 | 15.550 → 322.298 | 306.747 | 0.279 | 17,592 |
| 2 앱 JVM | 2 → 1,102 | 1,100 | 1.228 → 412.508 | 411.280 | 0.374 | 17,592 |
| 2 테스트 JVM | 2 → 1,102 | 1,100 | 16.367 → 459.192 | 442.825 | 0.403 | 17,592 |

[SelectHistory](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SelectHistory.java)는 수집 연결 준비 직후와 마지막 비동기 작업 종료 후, 연결을 닫기 전에 [MySQL 8.4의 스레드별 문장 통계](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-statement-summary-tables.html)에서 `statement/sql/select`의 `COUNT_STAR`와 `SUM_TIMER_WAIT`을 읽는다. 두 번의 측정은 쉬고 있는 독립 조회 연결에서 수행한다. 수집 연결에는 측정용 SELECT가 들어가지 않는다. [피코초 단위](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-timing.html) 원값끼리 먼저 뺀 뒤 반올림했다.

- 초기 SELECT 2회는 각 연결의 시작값에 포함돼 증가량에서 제외된다. 전후 스레드 일치, 완료한 조회 수, 읽은 행 수와 MySQL 반환 행 수 일치, 오류 증가 0건을 확인했다. 최근 16건을 8건마다 읽어 이전 행도 포함된다. 각 JVM의 고유 독립 조회 8,800건을 순번으로 대조했다.
- [검증 테스트](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/SelectHistoryTest.java)는 초기 누적값 차감과 스레드 변경·카운터 감소·이력 누락·시간 미계측·SQL 오류를 확인한다. 원자료의 `runs[].readerSelectCounters.app`과 `test`에 `before`, `after`, `delta`를 저장했다. 별도 `appHistory.fullServerPs`와 `testHistory.fullServerPs`는 독립 조회의 시간이다.

#### 실제 비용과 해석 범위

| 회차 | 수집 SELECT 평균 | 수집 MySQL 합 | 수집 클라이언트 합 | 수집 스레드 CPU 합 | 독립 조회 MySQL 합 | API p95 | 50ms 초과 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.260 | 572.173 | 2,128.332 | 478.223 | 975.750 | 13.387 | 0/160 |
| 2 | 0.388 | 854.105 | 3,277.780 | 575.808 | 1,502.112 | 30.246 | 4/160 |

- 시간은 ms다. 수집 SELECT는 독립 조회 건수의 12.5%였고, 누적 문장 시간은 **독립 조회 17,600건에 걸린 문장 시간 대비** 58.6%·56.9%였다. 전체 MySQL 사용률이나 전체 쿼리 중 비중은 측정하지 않았다.
- 일정 1초당 수집 문장 시간의 합은 5.20ms·7.76ms였다. 클라이언트에서 준비부터 결과 읽기까지 잰 합 중 서버 문장 시간이 차지한 비율은 26.9%·26.1%였다. 나머지에는 결과 처리, 전송, 스케줄링과 계측 경계 차이가 섞인다. 두 연결이 병렬로 동작하므로 누적값을 API 지연에 더할 수 없다. 스레드 CPU는 두 JVM의 수집 스레드에서 쓴 시간이다. MySQL CPU 사용량은 확인하지 않았다.
- 실시간 POST부터 202 응답까지 예열 8건을 제외한 p95는 두 회차 모두 50ms 이내였다. 2회차는 정상 구간 32건 중 2건, 인계 후 대기 32건 중 2건이 50ms를 넘었다. 두 구간의 p95는 57.889ms·69.719ms였다. 두 회차 모두 InnoDB 행 잠금 대기는 증가하지 않았다.
- 시작 전에는 각각 다른 컨테이너 0개, 기존 장기 대기 Java 1개였다. 1회차는 110초 부하 중 별도 프로세스가 관측됐고 마지막 구간에 다른 컨테이너가 약 6초 실행됐다. 재측정에서는 준비 중 다른 컨테이너가 모두 종료됐지만 부하 시작 약 31~59초 사이에 외부 Java 프로세스 2~3개가 관측됐다. 110초 동안 Mac 평균 CPU 사용률은 34.14%·47.53%였다. 두 회차 모두 격리된 성능 비교에서 제외했다. 수집 횟수와 누적 시간은 해당 부하에서 실제로 관측한 값이다.
- 기존 단독 대조의 +0.457ms는 같은 시점에 두 SQL을 짝지어 구한 차이의 중앙값이다. 이번 표의 0.260ms·0.388ms는 수집 SQL 자체의 평균이다. 상세 수집은 필요한 진단에만 켜고, 기본 성능 측정에서는 꺼 두는 방식을 유지한다.

#### 정합성과 종료 지점

- 실시간 알림은 회차별 예열 포함 168건씩 202 응답·Mock 영수증·Outbox 발행·Kafka 오프셋을 확인했다. 파티션별 커밋은 1회차 `65/47/56`, 2회차 `53/60/55`였다. 캠페인은 미확정 중 커밋 30·로그 끝 32를 유지하고 증빙 등록 후 커밋 33까지 복구했다. 캠페인 66건·실시간 336건의 유실·중복 수락·추가 호출·최종 미확정은 0건이었다. 실시간 재시도·DLQ·POST 타임아웃도 0건이었다. 실제 단말 도착은 측정하지 않았다.
- 09시 39분~09시 45분 KST에 실행했다. 선택 단위 테스트 68개와 별도 합성 실험 2회를 새로 실행해 통과했다. 컴파일 결과는 부하 실험에서 재사용했고 건너뜀은 없었다. 운영 코드와 시스템 설정은 유지했다. 실행 중에만 `caffeinate -i`를 적용했다. 실험용 MySQL·Kafka·Redis·Ryuk의 제거를 두 회차 모두 확인했다. 다른 작업을 중지하지 않았다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 실행하지 않았다.
- 두 회차 모두 `recovered`까지 진행 기록 24개를 JUnit과 대조했다. 중단 시 마지막 `VERIFIED` 이후 미확정 요청은 [기존 타임아웃 절차](#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조)로 확인하고, 전후 누적값 중 하나라도 빠지면 비용을 계산하지 않는다. 이번 두 회차는 종료했다. 다른 작업과 겹치지 않는 시간이 확보될 때만 격리 비교를 재검토한다.

### 기본 실행에서 독립 조회 상세 이력 끄기

2026-12-16 · [기본값 검증과 진행 기록](experiments/prepared-fcm-local-realtime-history-default-2026-12-16.json) · [앞선 수집 비용 측정](#같은-부하에서-상세-이력-수집-연결별-select-누적값)

[Gradle](../build.gradle)의 `preparedFcmSelectHistory` 기본값은 `false`다. [기본 실행 명령](#독립-select-이력-수집-비용과-실시간-api-지연)에서는 이 옵션을 생략한다. 두 JVM에서 실행한 독립 `SELECT 1`을 각각 MySQL 문장 시간과 연결해야 할 때만 같은 명령에 `-PpreparedFcmSelectHistory=true`를 추가한다. 이 옵션은 `preparedFcmRealtimeProbeTrial`의 독립 조회 진단에만 적용된다. 별도 API 문장 이력, JFR, 현재 대기 조회 설정은 그대로 둔다.

- [통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)가 꺼진 상태에서 `test-history.json`과 `app-history.json` 두 파일이 모두 없는지 확인한다. 새 실행에서 `FCM_HISTORY_MODE enabled=false`를 확인했고 상세 이력 출력은 0건이었다. 두 JVM의 독립 조회는 각 8,800회, 캠페인 GET은 27,500회였다.
- 로컬 합성 장애 실험 1회에서 미확정 중 캠페인 커밋은 30, 로그 끝은 32였다. 수락 증빙을 확인한 뒤 33까지 복구했다. 실시간 오프셋은 `61/52/55`였다. 캠페인 33건과 예열 포함 실시간 168건의 유실·중복 수락·추가 호출·최종 미확정 0건, 실시간 재시도·DLQ·POST 타임아웃 0건을 확인했다. 진행 기록 12개와 JUnit 출력을 대조했다.
- 예열 8건을 뺀 실시간 160건에서 p95는 28.409ms, 50ms 초과는 2건이었다. 기존 컨테이너 한 개를 유지해 이 수치는 설정과 복구 검증의 참고값으로만 기록한다. 상세 수집을 켠 회차와의 속도 비교에는 쓰지 않는다.
- 09시 56분 첫 점검에서는 기존 컨테이너가 있어 실행하지 않았다. 저부하 상태를 확인한 뒤 09시 57분~10시 00분에 기능 검증을 한 번 실행했다. 실험용 MySQL·Kafka·Redis·Ryuk만 정리했다. 통합 테스트 1개와 관련 단위 테스트 68개를 새로 실행해 통과했다. 전체 테스트·CI·AWS·실제 FCM·100만 건 부하는 이번에 실행하지 않았다.

### 확인한 FCM 영수증으로 처리 재개

FCM HTTP v1은 전송 성공 응답의 `name`에 공급자 메시지 이름을 반환한다. 공개 `projects.messages` API에는 Notification-Lab 알림 ID로 이 이름을 조회하는 메서드가 없다. 이미 확보한 수락 기록에서 같은 알림 ID와 공급자 메시지 이름을 확인한 경우에만 아래 로컬 명령을 사용한다. 기존 수락 기록을 확보하지 못하면 `ACCEPTANCE_UNKNOWN`과 Kafka 미커밋 상태가 유지된다. 검증 전용 요청(`validate_only`)의 응답과 Android 앱의 `smokeId`는 공급자 수락 영수증과 별도로 관리한다. [FCM 메시지 API](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages#methods), [전송 응답](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages/send#response-body)

1. 해당 캠페인의 MySQL을 가리키는 `DB_URL`, `MYSQL_USER`, `MYSQL_PASSWORD`를 환경에 설정한다. `DB_URL`에 연결·읽기 제한 시간과 UTC를 적용하려면 `connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&connectTimeout=3000&socketTimeout=5000`을 붙인다.
2. `FCM_RECEIPT_PROJECT`에 확인한 프로젝트 ID를 넣는다. 수락 영수증의 `name`에 숫자 프로젝트 번호가 쓰였다면 프로젝트 번호와 발송에 사용한 Firebase 프로젝트가 일치하는지 확인하고 그 번호를 넣는다. `FCM_PROVIDER_MESSAGE_NAME`에는 확인한 `name` 전체를 넣는다. `CAMPAIGN_ID`와 `NOTIFICATION_ID`에는 같은 수락 건의 캠페인과 알림 ID를 넣는다.

   ```bash
   ./gradlew --no-daemon --console=plain reconcilePreparedFcm \
     --args="$FCM_RECEIPT_PROJECT $CAMPAIGN_ID $NOTIFICATION_ID $FCM_PROVIDER_MESSAGE_NAME"
   ```

3. `RECORDED` 또는 `ALREADY_RECORDED`를 확인한다. 수락 미확정 상태로 대기 중인 Worker는 MySQL에서 저장을 확인하면 같은 Kafka 컨슈머에서 처리를 이어간다. Worker가 꺼져 있으면 같은 MySQL·Kafka와 발송 마커를 사용해 기동한다. 저장된 영수증을 읽은 Worker는 공급자 호출 없이 오프셋을 커밋한다.

명령은 MySQL에만 연결한다. `ACCEPTANCE_UNKNOWN`을 거친 준비형 FCM 단건의 행을 잠그고 영수증과 `accepted_at`을 한 트랜잭션에서 저장한다. `accepted_at`은 수락 근거를 로컬에 등록한 UTC 시각이며 최초 감지 시각은 `fcm_acceptance_unknown_at`에 보존한다. 캠페인에 일치하는 알림 ID와 영수증의 프로젝트 표기를 검증하며, 외부 수락 기록의 출처와 실제 발송 프로젝트는 명령 실행 전에 운영자가 대조한다. 동일한 영수증을 다시 등록하면 `ALREADY_RECORDED`, 기존 영수증과 다르면 `CONFLICTING_RECEIPT`, 미확정 이력이 있는 준비형 FCM 단건을 찾지 못하면 `NO_UNCONFIRMED_BATCH`가 반환된다. [MySQL 8.4 행 잠금](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)

2026-12-11 로컬 실험에서 모의 FCM이 합성 알림 한 건의 알림 ID와 메시지 이름을 자체 기록한 뒤 HTTP 응답을 끊었다. 별도 JVM에서 명령을 실행해 이 기록을 등록하고, MySQL 8.4.8·Kafka 4.0.2와 발송 마커를 유지해 Worker JVM을 재시작했다.

| 시점 | MySQL | Kafka 파티션 0 | 모의 FCM 호출 / 수락 |
| --- | --- | --- | --- |
| 수락 응답 유실 뒤 | `ACCEPTANCE_UNKNOWN`, 영수증 없음 | 끝 1, 커밋 없음 | 1회 / 1건 |
| 확인한 영수증 저장 뒤 | `ACCEPTED`, 최초 감지 시각 보존 | 끝 1, 커밋 없음 | 1회 / 1건 |
| Worker 재시작 뒤 | 같은 알림 ID·메시지 이름과 수락 기록 유지 | 끝 1, 커밋 1, 미처리 0건 | 1회 / 1건 |

다른 알림 ID, 프로젝트 표기 불일치, `PENDING` 행의 입력은 거부됐다. 같은 영수증을 재입력해도 등록 시각이 유지됐고, 내용이 다른 영수증은 기존 값을 덮어쓰지 못했다. 이 실험은 로컬 모의 공급자의 수락과 Kafka 복구를 검증한다.

이 실험은 `24758b0`의 `PreparedFcmCampaignIntegrationTest.confirmedReceiptResumesTheUncommittedRecordWithoutAnotherSend`에서 재현할 수 있다.

### Worker 재시작 없이 확인한 영수증 반영

준비형 FCM이 `ACCEPTANCE_UNKNOWN`을 읽거나 새로 기록하면 전용 Kafka 컨슈머를 일시 정지한다. Spring Kafka는 실패 레코드를 보관하고 대기 중에도 `poll()`을 계속한다. Worker는 현재 대기 중인 묶음 하나를 MySQL에서 2초 간격으로 조회한다. 영수증이 커밋된 `ACCEPTED` 상태를 읽으면 같은 컨슈머를 재개한다. MySQL 조회에 실패하거나 수락 증거를 확보하지 못하면 대기 상태가 유지된다. 첫 미확정 상태 저장에 실패하면 리스너가 중단되며, DB 복구 후 기존 마커를 보존해 다시 시작한다. [Spring Kafka 3.3.16 컨슈머 일시 정지](https://docs.spring.io/spring-kafka/reference/3.3/kafka/pause-resume.html), [실패 레코드 보관 방식](https://docs.spring.io/spring-kafka/reference/3.3/kafka/annotation-error-handling.html#default-error-handler)

2026-12-11 로컬에서 모의 FCM이 합성 알림 한 건을 수락한 직후 응답을 끊고 같은 알림의 Kafka 레코드를 한 번 더 발행했다. 기존 코드에서는 확인한 영수증을 등록해 MySQL의 `ACCEPTED`를 확인한 뒤에도 20초 안에 Kafka 커밋 오프셋 2에 도달하지 못했다.

| 시점 | MySQL | Kafka 파티션 0 | 모의 FCM 호출 / 고유 수락 |
| --- | --- | --- | --- |
| 응답 유실 뒤, 영수증 등록 전 | `ACCEPTANCE_UNKNOWN`, 영수증 없음 | 끝 2, 커밋 없음 | 1회 / 1건 |
| 영수증 등록과 자동 재개 뒤 | `ACCEPTED`, 최초 감지 시각 보존 | 끝 2, 커밋 2, 미처리 0건 | 1회 / 1건 |

영수증 등록 전후에 Worker JVM과 Kafka 그룹 멤버 ID가 같았다. 뒤에 들어간 중복 레코드도 앞선 미확정 건의 영수증이 저장될 때까지 미커밋 상태를 유지했다. 다른 알림 ID·프로젝트·아직 발송을 시작하지 않은 행을 지정한 등록은 거부됐고, 동일한 영수증을 다시 등록해도 기존 수락 기록이 유지됐다.

```bash
./gradlew --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.confirmedReceiptResumesTheSameConsumerWithoutAnotherSend'
```

### FCM 정상 수락 후 MySQL 저장 전 Worker 종료

준비형 FCM Worker는 HTTP 200 응답의 메시지 이름을 검증한 뒤 `${FCM_SEND_MARKER}.receipt.json`에 프로젝트 ID, 알림 ID, 공급자 메시지 이름, 응답을 확인한 UTC 시각을 저장한다. 같은 디렉터리의 임시 파일을 동기 쓰기(`SYNC`)로 기록하고 원자적 이동(`ATOMIC_MOVE`)으로 완성된 영수증을 공개한다. 재시작한 Worker는 프로젝트와 알림 ID가 일치하는 영수증을 사용해 MySQL 저장을 마친다. `AckMode.RECORD`는 MySQL 커밋 후 리스너가 정상 반환했을 때 Kafka 오프셋을 커밋한다. [Java 21 동기 쓰기](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/nio/file/StandardOpenOption.html#SYNC), [원자적 파일 이동](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/nio/file/Files.html#move(java.nio.file.Path,java.nio.file.Path,java.nio.file.CopyOption...)), [Spring Kafka 3.3 오프셋 커밋](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/message-listener-container.html#committing-offsets)

2026-12-11 로컬 Java 21과 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11에서 `PREPARED` 캠페인 한 건으로 재현했다. 모의 FCM은 유효한 메시지 이름이 담긴 HTTP 200을 응답했다. MySQL의 `performance_schema.data_lock_waits`에서 Worker의 영수증 `UPDATE`가 행 잠금에 걸린 것을 확인했다. 잠금을 풀기 전에 Worker JVM을 강제 종료하고 같은 MySQL·Kafka·발송 마커 경로로 새 Worker JVM을 시작했다. 변경 전 코드 `9cf1ffd`는 같은 장애와 재시작 뒤 45초 안에 오프셋 1을 커밋하지 못했다. [MySQL 8.4 잠금 대기 조회](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-data-lock-waits-table.html)

| 시점 | 영수증과 MySQL 상태 | Kafka 파티션 0 | 모의 FCM 호출 / 수락 |
| --- | --- | --- | --- |
| MySQL 쓰기 잠금 대기 | 파일 저장 완료, MySQL 영수증 없음 | 끝 1, 커밋 없음 | 1회 / 1건 |
| Worker 강제 종료 뒤 | `PENDING`, MySQL 영수증 없음 | 끝 1, 커밋 없음 | 1회 / 1건 |
| 새 Worker로 복구 뒤 | `ACCEPTED`, 파일과 MySQL의 알림 ID·메시지 이름·수락 시각 일치 | 끝 1, 커밋 1, 미처리 0건 | 1회 / 1건 |

종료 전 수락한 한 건을 복구했고 재시작 후 추가 HTTP 요청과 중복 수락은 각각 0건이었다. 영수증 파일이 완성되기 전 종료돼 수락 증거를 확보하지 못하면 발송 마커가 같은 알림의 재발송을 막고 기존 `ACCEPTANCE_UNKNOWN` 절차가 적용된다. 검증 범위는 동일한 파일을 보존한 로컬 Worker의 프로세스 재시작과 모의 FCM 수락이다.

```bash
./gradlew --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.acceptedFcmResponseSurvivesWorkerKillBeforeMysqlReceiptCommit'
```

### FCM 정상 응답 후 영수증 파일 완성 전 Worker 종료

2026-12-11에 `4839c43`의 준비형 FCM Worker를 Java 21과 로컬 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11에서 검증했다. 모의 FCM에 합성 알림 한 건을 보내 유효한 메시지 이름을 담은 HTTP 200을 받았다. Java 디버거로 Worker의 동기 쓰기가 끝난 뒤 `Files.move`에 진입하는 지점을 잡고, 최종 영수증 경로로 옮기기 전에 Worker를 강제 종료했다. 멈춘 시점에 임시 파일의 알림 ID와 메시지 이름이 모의 FCM 기록과 일치했고, 최종 영수증 파일은 없었다. [Java 21 중단점](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jdi/com/sun/jdi/request/BreakpointRequest.html)

| 시점 | MySQL | Kafka 파티션 0 | 모의 FCM 누적 호출 / 수락 |
| --- | --- | --- | --- |
| Worker 강제 종료 직후 | `PENDING`, 영수증 없음 | 끝 1, 커밋 없음 | 1회 / 1건 |
| 첫 재시작 후 | `ACCEPTANCE_UNKNOWN`, 최초 감지 시각 기록, 수락 시각과 영수증은 `NULL` | 끝 1, 커밋 없음 | 1회 / 1건 |
| 두 번째 재시작 후 5초 관찰 | `ACCEPTANCE_UNKNOWN`과 최초 감지 시각 유지 | 끝 1, 커밋 없음 | 1회 / 1건 |

두 재시작에서 같은 MySQL·Kafka와 발송 마커 경로를 사용했다. 마지막 관찰 시에도 강제 종료 전에 확인한 임시 파일이 남았고 최종 파일은 없었다. Worker는 발송 마커로 같은 알림의 재발송을 막고 검증된 영수증을 기다렸다. 추가 HTTP 요청과 중복 수락은 각각 0건이었다. 이 결과는 로컬 모의 공급자 수락과 Worker 프로세스 복구에 해당한다. [확인한 영수증 등록 절차](#확인한-fcm-영수증으로-처리-재개)

```bash
./gradlew --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.acceptedFcmResponseRemainsUnknownWhenWorkerDiesBeforeReceiptRename'
```

### 영수증 파일 완성 전 장애 후 수락 기록 등록

2026-12-11에 `968890b`의 Worker를 로컬 Java 21·MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11에서 같은 조건으로 다시 검증했다. 모의 FCM에 합성 알림 한 건을 보내 HTTP 200을 받았고, 임시 영수증을 최종 파일로 옮기기 직전에 Worker를 강제 종료했다. Worker를 다시 띄워 `ACCEPTANCE_UNKNOWN`을 확인하고, 한 번 더 재기동한 Worker에서 미확정 상태와 Kafka 미커밋을 5초간 확인했다.

마지막으로 기동한 Worker가 계속 대기하는 동안 모의 FCM이 자체 기록한 알림 ID와 메시지 이름을 등록했다. Gradle의 `reconcilePreparedFcm` 태스크가 호출하는 등록 명령을 별도 JVM에서 실행해 `RECORDED`를 받았다. MySQL 영수증의 알림 ID와 메시지 이름이 모의 FCM 기록과 일치했고, 최초 미확정 감지 시각도 유지됐다. [영수증 등록 절차](#확인한-fcm-영수증으로-처리-재개)

| 시점 | MySQL | Kafka 파티션 0 | 모의 FCM 누적 호출 / 수락 |
| --- | --- | --- | --- |
| 수락 기록 등록 전 | `ACCEPTANCE_UNKNOWN`, 영수증 없음 | 끝 1, 커밋 없음 | 1회 / 1건 |
| 등록 및 자동 재개 후 | `ACCEPTED`, DB 영수증 저장, 최초 감지 시각 유지 | 끝 1, 커밋 1, 미처리 0건 | 1회 / 1건 |

등록 전후에 같은 Worker JVM이 살아 있었고 Kafka 그룹 멤버 ID도 일치했다. 강제 종료 때 남은 임시 파일은 그대로 있었고 최종 파일은 없었다. 추가 발송과 중복 수락은 각각 0건이었다. 위 테스트에서 등록 전 보류와 등록 후 자동 재개를 연속으로 재현할 수 있다. [실험 재현 명령](#fcm-정상-응답-후-영수증-파일-완성-전-worker-종료)

### FCM 수락 미확정 지표

`app.traffic.lane=CAMPAIGN`과 `app.campaign.prepared.enabled=true`를 설정한 프로세스에서 `/actuator/prometheus`로 지표를 확인할 수 있다. MySQL의 FCM 묶음 중 현재 `ACCEPTANCE_UNKNOWN`인 행을 조회하고, 조회 완료 후 5초 간격으로 두 값을 갱신한다. 두 지표는 현재 상태를 나타내는 게이지다. [Micrometer 1.15 게이지](https://docs.micrometer.io/micrometer/reference/1.15/concepts/gauges.html)

| 지표 | 값 |
| --- | --- |
| `notification_prepared_fcm_acceptance_unknown` | 현재 수락 미확정 알림 건수 |
| `notification_prepared_fcm_acceptance_unknown_oldest_wait_seconds` | 가장 오래 미확정인 알림의 최초 감지 시각부터 경과한 초 |

미확정 행이 없으면 두 값은 `0`이다. 첫 조회 전과 DB 조회 실패 시 두 값은 `NaN`이다. 캠페인 앱이 로컬 8082 포트에서 실행 중이면 아래 명령으로 확인한다.

```bash
curl -fsS http://127.0.0.1:8082/actuator/prometheus | rg '^notification_prepared_fcm_acceptance_unknown(_oldest_wait_seconds)? '
```

같은 MySQL을 조회하는 캠페인 프로세스가 여러 개면 Prometheus에서 `max(notification_prepared_fcm_acceptance_unknown{job="notification-lab",lane="CAMPAIGN"})`으로 관측할 수 있다. 최장 대기 시간에도 같은 집계를 사용한다.

#### 영수증 등록 전후 관측

2026-12-12 로컬 Java 21·MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11에서 합성 알림 한 건으로 같은 장애를 재현했다. 모의 FCM의 정상 수락 응답 이후 임시 영수증을 최종 파일로 옮기기 전에 Worker를 강제 종료했다. 테스트에서 캠페인 API의 Prometheus 응답을 직접 읽었다.

| 시점 | 미확정 건수 | 최장 대기 시간 |
| --- | ---: | ---: |
| 장애 재현 전 | 0 | 0초 |
| Worker 첫 재시작 후 관측 | 1 | 2.348233초 |
| 수락 기록 등록 직전 | 1 | 7.352734초 |
| 수락 기록 등록 후 갱신 | 0 | 0초 |

등록 전에는 MySQL에 `ACCEPTANCE_UNKNOWN`이 남았고 Kafka는 끝 오프셋 1, 미커밋이었다. 등록 뒤 최초 미확정 감지 시각을 보존하면서 `ACCEPTED`로 전환됐다. 같은 Worker JVM과 그룹 멤버에서 Kafka 끝·커밋 오프셋이 각각 1이었고 미처리는 0건이었다. 모의 FCM은 총 호출 1회·고유 수락 1건이었으며 재발송과 중복 수락은 각각 0건이었다.

```bash
./gradlew --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.acceptedFcmResponseRemainsUnknownWhenWorkerDiesBeforeReceiptRename'
```

### FCM 수락 미확정 60초 경보

캠페인 앱에서 준비형 발송을 활성화하고 [로컬 모니터링](S8_MONITORING.md#로컬-실행)을 실행한다.
Grafana의 **파이프라인 관찰**에서 역할을 `CAMPAIGN` 또는 전체로 선택하면 표본 경과 아래에 **FCM 수락 미확정 건수**, **FCM 최장 대기 시간**, **FCM 수락 미확정 경보**가 표시된다.
Prometheus의 경보 이름은 `NotificationFcmAcceptanceUnknown`이다. [경보 규칙](../monitoring/prometheus/rules.yml) · [대시보드](../monitoring/grafana/dashboards/notification-lab.json)

MySQL의 최초 미확정 감지 시각부터 계산한 최장 대기가 **60초 이상**이고 미확정 건수가 양수인 첫 평가에서 경보가 발생한다.
같은 앱에서 수집한 두 지표를 먼저 대조한 뒤 같은 DB를 보는 앱들을 역할별 최대값으로 묶어 한 번만 경보를 낸다.
앱 갱신·Prometheus 수집·규칙 평가는 각각 약 5초 간격이므로 실제 관측 시각에는 차이가 있다.
영수증을 등록해 60초 이상 된 건이 모두 해소되면 다음 유효 표본을 평가할 때 경보가 해제된다.
조회 오류로 두 값이 `NaN`이면 Grafana는 데이터 없음으로 표시하고, 조회 불가 상태가 30초간 지속되면 별도 경보 `NotificationFcmAcceptanceSampleUnavailable`이 발생한다. 2026-12-14부터 이 경보는 [격리 지표](#모의-fcm-격리-지표와-경보)도 함께 확인한다.
[Prometheus 경보 평가](https://prometheus.io/docs/prometheus/3.13/configuration/alerting_rules/)

#### 2026-12-12 로컬 장애 재현

Java 21과 Testcontainers의 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11·Prometheus 3.13.5·Grafana 13.3.0을 사용했다.
합성 알림 한 건을 모의 FCM이 정상 수락하고 Worker가 임시 영수증을 기록한 뒤, 최종 파일로 옮기기 직전에 Worker JVM을 강제 종료했다.
첫 재시작에서 `ACCEPTANCE_UNKNOWN`을 기록하고 한 번 더 재시작해 미확정 상태가 유지되는지 확인했다.
실제로 60초가 경과할 때까지 기다렸다. Prometheus 규칙 API와 Grafana에 등록된 세 패널의 쿼리를 Grafana 데이터 소스 프록시로 대조했다.

| 관측 시각(UTC) | 단계 | Grafana 건수 / 최장 대기 | Prometheus / Grafana 경보 | Kafka 파티션 0 |
| --- | --- | --- | --- | --- |
| 13:44:18.780 | 캠페인 시작 전 | 0건 / 0초 | inactive / 비활성 | 발행 전 |
| 13:45:13.988 | 첫 재시작 후 | 1건 / 3.737180초 | inactive / 비활성 | 끝 1, 커밋 없음 |
| 13:46:17.032 | 영수증 등록 전 | 1건 / 63.804578초 | firing / 발생 중 | 끝 1, 커밋 없음 |
| 13:46:26.153 | 등록 후 | 0건 / 0초 | inactive / 비활성 | 끝 1, 커밋 1 |

등록 직전 앱에서 직접 읽은 대기는 68.809253초였다. Grafana는 직전에 수집한 63.804578초 표본을 표시했다.
모의 FCM의 수락 기록과 대조해 [영수증 등록 명령](#확인한-fcm-영수증으로-처리-재개)을 실행했다.
명령 성공 확인 후 약 8.49초에 두 시스템의 경보 해제를 관측했다. 같은 Worker JVM과 Kafka 그룹 멤버가 처리를 재개했다.
MySQL은 최초 미확정 시각을 유지하며 `ACCEPTED`로 바뀌었고 영수증의 알림 ID와 공급자 메시지 이름이 일치했다.
모의 FCM 호출은 총 1회, 고유 수락 1건, 재발송·중복 수락·Kafka 미처리 모두 0건이었다.

전체 빌드에서 같은 장애를 한 번 더 재현했다. Grafana의 최장 대기가 0.021491초일 때는 비활성이었고 60.084508초일 때 경보가 발생했다.
영수증 등록 명령 성공 확인 후 약 8.90초에 0건·0초로 돌아오며 해제됐다. 두 번째 실험에서도 모의 FCM 호출과 고유 수락은 각각 1회였고, Kafka 끝 오프셋은 1로 유지되며 커밋은 없음에서 1로 바뀌었다.

```bash
./gradlew --offline --no-daemon --console=plain test \
  --tests '*PreparedFcmCampaignIntegrationTest.acceptedFcmResponseRemainsUnknownWhenWorkerDiesBeforeReceiptRename' --rerun
```

테스트 결과 XML의 `FCM_ALERT`는 경보와 Grafana 표본, `FCM_RECOVERY`는 등록 명령 성공 확인 시각과 호출·오프셋을 남긴다.
60초 경계값과 같은 DB를 조회하는 여러 인스턴스의 동작은 [promtool 규칙 테스트](../monitoring/prometheus/rules-test.yml)에서도 확인한다.

## 독립 HTTP v1 발송 도구

`FCM_PROJECT_ID`에는 등록 토큰과 같은 프로젝트의 ID를 사용한다. 먼저 `validate_only` 요청을 실행한다.

```sh
FCM_SMOKE_ID=$(python3 -c 'from uuid import uuid4; print(uuid4())')
build/fcm-smoke-private/venv/bin/python tools/fcm-smoke/send_smoke.py \
  --project "$FCM_PROJECT_ID" --token-file build/fcm-smoke-private/device-token \
  --smoke-id "$FCM_SMOKE_ID" > build/reports/fcm-smoke/validation.json
```

결과가 `validated`이고 앱에 동일 ID의 수신 기록이 생기지 않았다면 한 건을 발송한다.

```sh
build/fcm-smoke-private/venv/bin/python tools/fcm-smoke/send_smoke.py \
  --project "$FCM_PROJECT_ID" --token-file build/fcm-smoke-private/device-token \
  --smoke-id "$FCM_SMOKE_ID" --send > build/reports/fcm-smoke/send.json
```

- FCM 수락은 `send.json`의 `accepted`, HTTP 200, 공급자 메시지 이름으로 확인한다. 네트워크 또는 응답 결과가 `unknown`이면 먼저 같은 ID가 단말에 도착했는지 확인한다. 발송 도구는 한 번만 요청한다.
- 앱 화면에서 `수신 ID`가 `FCM_SMOKE_ID`와 같은지, UTC 수신 시각과 해당 ID의 `수신 횟수`가 1인지 확인한다. 필요하면 아래 명령으로 앱 콜백의 증거를 보관한다. 실물 기기인지 에뮬레이터인지도 결과에 기록한다.

```sh
adb -s "$FCM_ANDROID_SERIAL" exec-out run-as dev.jinhyeon.notificationlab.fcmsmoke \
  cat shared_prefs/fcm_smoke_receipt.xml > build/reports/fcm-smoke/receipt.xml
```

## 로컬에서 먼저 검증할 수 있는 항목

프로젝트 연결 파일 없이도 디버그 APK와 lint 결과를 만들 수 있다. 이 경우 앱은 Firebase 프로젝트 연결이 필요하다는 상태를 표시한다. 발송 도구의 모의 테스트는 등록 토큰 읽기, 기본 검증 모드, 명시적 단건 발송, 실패 응답의 비밀정보 제외와 결과 불명 시 재요청 여부를 확인한다.

```sh
./gradlew --no-daemon --console=plain -p tools/fcm-smoke/android :assembleDebug :lintDebug
python3 -m unittest discover -s tools/fcm-smoke -v
```
