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

앞 절의 비공개 토큰 파일과 새 발송 마커 경로를 사용한다. 시험 전용 MySQL·Kafka·Redis를 기동한다. 루프백 앱을 `app.provider.mode=FCM` 및 `app.delivery.max-attempts=1`로 실행할 때 다음 캠페인 설정을 추가한다.

```text
--app.traffic.lane=CAMPAIGN
--app.traffic.split-enabled=true
--app.rate-limit.client-enabled=true
--app.campaign.prepared.enabled=true
```

1. 전용 에뮬레이터에서 앱을 열고 등록을 확인한다. FCM의 `validate_only`로 토큰과 발송 권한을 점검한다. [FCM 전송 API](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages/send)
2. `POST /campaigns`에 `deliveryMode: "PREPARED"`와 `targetCount: 1`을 지정하고 멱등 키를 설정한다. 생성 응답의 캠페인 ID로 `POST /campaigns/{id}/start`를 한 번 호출한다. 준비 묶음의 공급자는 생성 시 DB에 고정되고, 릴레이가 FCM 전용 Kafka 토픽에 발행한다.
3. 캠페인의 FCM 묶음에서 `accepted_at`과 `receipt`의 `notificationId`, `providerMessageId`를 확인한다. 앱의 `smokeId`가 DB의 `notificationId`와 일치하고, 수신 횟수가 한 번인지 확인한다. 시작 요청, FCM 수락, 앱 수신 시각과 Kafka 끝·커밋 오프셋을 함께 기록한다.

워커는 기존 단건 발송 마커를 사용한다. 수락된 영수증을 DB에 커밋한 뒤 Kafka 오프셋을 확정한다. 호출 결과를 확인할 수 없으면 `ACCEPTANCE_UNKNOWN`을 DB에 남기고 해당 오프셋을 미커밋으로 둔다.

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

### FCM 수락 미확정 상태와 Worker 재시작

`V15`는 `prepared_campaign_batch.fcm_acceptance_unknown_at`에 미확정 상태를 처음 저장한 시각을 남긴다. MySQL이 이 시각과 `accepted_at`을 바탕으로 `delivery_status`를 계산한다. 수락 영수증이 저장된 행은 `ACCEPTED`, 미확정 시각만 있는 행은 `ACCEPTANCE_UNKNOWN`, 두 시각이 비어 있는 행은 `PENDING`으로 조회된다. [MySQL 8.4 생성 열](https://dev.mysql.com/doc/refman/8.4/en/create-table-generated-columns.html)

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
