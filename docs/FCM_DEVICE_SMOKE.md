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
