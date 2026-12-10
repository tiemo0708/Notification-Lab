# S9 후속: 별도 머신과 AWS 실험 준비

서울 리전에서 **Mac → SSH 터널 → EC2 한 대**로 가상 알림 20건과 100건의 정상 경로를 확인했고,
후속 10건으로 SSH 터널 단절과 재연결을 검증했다. 앱 JVM 강제 종료와 EC2 인스턴스 중지·시작은 각각 가상 알림 8건으로 검증했다.
이후 서울 EC2 두 대에서 앱 전용 호스트 중지 후 미처리 6건의 인계와 신규 3건의 처리를 확인했다.
같은 두 호스트에서 공유 MySQL과 Kafka를 각각 중단해 복구 경로의 차이도 확인했다.
배포 대상 SHA는 `03f88cc`이며 [원격 CI](https://github.com/tiemo0708/Notification-Lab/actions/runs/42173414421)의
회귀 398개는 앞선 `b8f5043`에서 실행한 결과다.

## 첫 20건 검증

2026-11-17 13:53 KST에 Ubuntu 24.04.5 LTS(x86_64), `m7i-flex.large`, gp3 20GiB에서
Java 21.0.13.0.3, Docker 29.10.0, Compose v5.7.1로 실행했다. DB와 Kafka 오프셋은 모두 0에서 시작했다.
Mac 검증 도구의 전체 소요 시간은 6.491초다.

| 항목 | 확인 결과 |
| --- | --- |
| HTTP | 202 접수 20건. 같은 키·같은 본문은 동일 ID로 200, 같은 키·다른 본문은 409 |
| MySQL | 알림 완료 20건, 서로 다른 공급자 ID 20개, 알림당 시도 1회, 발행 완료 Outbox 20건 |
| HTTP Mock | 요청 20건, 수락 20건, 오류 0건 |
| Kafka | 요청 파티션의 끝 오프셋은 3·10·7. 커밋값 일치, 미처리 0건, Retry/DLQ 끝 오프셋 0 |

결과와 로그는 로컬 `build/reports/remote-smoke/aws-20-xk7FUi`에 보존했다.
EC2는 다음 실험을 위해 실행 상태로 뒀고, 앱·Mock과 전용 Compose 서비스는 종료했다.
MySQL·Kafka 데이터 볼륨은 보존했다.

## 후속 100건 검증

2026-11-17 15:14:38 KST에 같은 EC2와 배포 SHA에서 `python3 scripts/remote_smoke.py --count 100`을 실행했다.
같은 MySQL·Kafka 볼륨을 다시 연결해 기존 DB 알림 20건과 요청 파티션 끝 오프셋 3·10·7을 확인했다.
앱과 Mock은 새 프로세스로 시작했고 신규 요청은 Mac에서 SSH 터널을 거쳐 순차 접수했다.
Mock 집계는 0에서 시작했다. 검증 도구 전체 소요 시간은 31.373초다.

| 항목 | 후속 실행에서 관측한 변화 |
| --- | --- |
| HTTP | 신규 202 접수 100건. 같은 키·같은 본문 재요청은 동일 ID로 200, 다른 본문은 409 |
| MySQL | 알림·완료·고유 공급자 ID·발송 작업·시도 이력·발행 완료 Outbox 각각 20 → 120. 신규 알림별 성공 시도 1회 |
| HTTP Mock | 요청과 수락 각각 100건. 중복 수락, 제한, 서버 오류, 영구 실패, busy 응답 0건 |
| Kafka | 요청 파티션 끝 오프셋 3·10·7 → 34·48·38. 증가량 31·38·31, 합계 100. 세 파티션 모두 커밋값이 끝에 도달했고 미처리는 0건. Retry/DLQ 끝 오프셋은 모두 0 유지 |

기존 systemd 서비스가 종료 뒤에도 같은 이름으로 남아 있어 이번 앱과 Mock에는 새 이름을 사용했다.
검증 이후 이번 서비스와 Compose 컨테이너, SSH 터널을 종료했다. EC2는 실행 상태이고 MySQL·Kafka 볼륨은 보존했다.
전후 스냅샷, 원본 보고서와 대조 결과는 로컬 `build/reports/remote-smoke/aws-100-JZL9zf`에 보관했다.
Gradle 기본 테스트 명령은 3초에 성공했고 `UP-TO-DATE`로 새 JUnit 실행은 0개였다.
이 실행은 정상 경로 1회의 결과다.

## SSH 터널 단절과 재연결 검증

2026-11-17 15:23:49 KST에 같은 EC2·배포 SHA `03f88cc`·MySQL/Kafka 볼륨으로 실행했다.
직전 정상 실행까지의 DB 120건과 Kafka 요청 오프셋 34·48·38을 기준선으로 대조했다.
Mac의 검증 스크립트가 10개의 서로 다른 합성 요청 키를 사용했다. 앱·MySQL·Kafka·HTTP Mock은 EC2에서 계속 실행했다.

| 조건 | 재연결 후 결과 |
| --- | --- |
| 단절 전 클라이언트가 HTTP 202를 받은 3건 | 같은 키와 본문으로 다시 보내 HTTP 200과 처음 받은 알림 ID를 확인 |
| 서버가 HTTP 202를 반환했으나 클라이언트가 응답을 받지 못한 4건 | Mac의 시험용 중계기가 서버 응답을 보류한 상태에서 실제 SSH 터널과 클라이언트 연결을 닫았다. 다시 연결해 같은 키와 본문으로 보내자 모두 HTTP 200을 반환했고, 중계기가 보관한 원래 알림 ID와 일치 |
| 단절 중 연결이 거절된 3건 | 같은 키와 본문으로 보내 HTTP 202와 각 요청의 새 알림 ID를 확인 |
| 응답을 잃은 요청 중 1건의 본문을 바꿔 재요청 | HTTP 409를 반환 |

터널이 끊긴 동안 별도의 SSH 관리 세션에서 DB와 Kafka를 조회했다. 단절 전에 서버가 수락한 7건은 이미 DB에 완료 상태로 저장돼 있었고, 단절 중 연결이 거절된 3건은 아직 DB 건수에 포함되지 않았다.
API·Mock의 터널 접속이 다시 정상임을 확인하기까지 5.534초, 기준선 조회부터 최종 대조까지 23.280초가 걸렸다.

- MySQL의 알림, 공급자 수락 완료, 발송 작업, 단일 성공 시도, 고유 공급자 ID와 발행 완료 Outbox가 각각 120건에서 130건으로 늘었다. 신규 알림의 유실은 관측되지 않았다.
- Mock 요청과 수락은 각각 10건이었다. 중복 수락과 Mock 오류는 0건이었다. 동일 키의 API 재전송 7건은 추가 발송으로 이어지지 않았다.
- Kafka 요청 파티션 끝 오프셋은 단절 전 34·48·38, 단절 중 36·51·40, 최종 36·53·41이었다. 최종 증가량 합은 10건이고 세 파티션의 커밋값과 끝 오프셋이 일치했다. 미처리, Retry와 DLQ는 0건이었다.

이 실험의 장애 범위는 Mac의 SSH 포워딩을 경유하는 API 접근과 클라이언트의 응답 미수신이다. EC2 호스트 중단과 내부 MySQL·Kafka 또는 외부 공급자 연결 장애는 각각 다른 실험이다.
스크립트, 전후·단절 중 스냅샷, 보고서와 서비스 로그를 로컬 `build/reports/remote-smoke/aws-network-iWwdx1`에 보관했다.
테스트 서비스와 터널은 종료했고 EC2와 MySQL·Kafka 볼륨은 보존했다.
Gradle 기본 테스트 명령은 3초에 성공했고 `UP-TO-DATE`로 새 JUnit 실행은 0개였다.

## 앱 프로세스 강제 종료와 재시작 검증

2026-11-17 15:33:19 KST에 동일한 서울 EC2, 배포 SHA `03f88cc`, MySQL·Kafka 볼륨으로 실험했다.
기준선은 완료 알림 130건과 Kafka 요청 파티션의 커밋·끝 오프셋 36·53·41이었다.
합성 알림을 EC2의 앱에 접수하고 두 번 모두 대상 앱 JVM에 `SIGKILL`을 보냈다.
systemd에서 종료 신호 9와 PID 소멸을 확인했고, 새 PID에서 같은 DB와 Kafka 소비 그룹을 사용했다.
각 강제 종료 시 MySQL과 Kafka, 해당 실험의 HTTP Mock은 계속 실행했다.

| 종료 지점 | 종료 전 확인 | 재시작 결과 |
| --- | --- | --- |
| Outbox 발행 전 | Relay와 Worker를 꺼서 HTTP 202를 받은 5건을 DB의 `QUEUED`와 Outbox `PENDING`에 남겼다. Kafka 오프셋과 Mock 호출은 증가하지 않았다. | Relay와 Worker를 켠 새 JVM에서 5건 모두 DB 완료. 성공 시도 각 1회, Mock 수락 5건, 유실·중복 수락 0건. |
| Kafka 발행 후, 공급자 수락 결과를 DB에 저장하기 전 | Outbox 3건은 모두 `PUBLISHED`. Mock 응답을 4초 지연시켜 1건은 Mock이 수락했지만 DB에는 `PROCESSING`과 `STARTED`만 남겼다. 나머지 2건은 `QUEUED`로 시도 0회였다. 강제 종료 후에도 새 3건의 Kafka 오프셋은 미커밋 상태였다. | DB의 30초 작업 소유권이 자연 만료된 것을 확인하고 새 JVM을 시작했다. 3건 모두 DB 완료. 시도하지 않은 2건은 각각 한 번 수락됐고, 결과가 미확정이던 1건은 Mock이 한 번 더 수락했다. 그 알림의 DB 시도 이력은 `UNKNOWN → PROVIDER_ACCEPTED`였다. |

두 실험에서 기존 멱등 키와 본문을 다시 보내 8건 모두 동일한 알림 ID와 HTTP 200을 확인했다.
최종 DB 완료 알림은 138건이고, 발송 시도 이력은 성공 138건과 `UNKNOWN` 1건을 합쳐 139건이다.
신규 알림 8건에서 유실은 0건, Mock 수락은 총 9건으로 중복 수락은 1건이다.
두 번째 실험의 추가 호출은 미커밋 요청 레코드를 재소비하면서 발생했다. Retry 토픽에 새 레코드를 넣는 방식과 구분된다.
최종 Kafka 커밋과 끝 오프셋은 모두 37·55·46으로 일치했고 미처리·Retry·DLQ는 0건이었다.
이번 프로세스 복구 실험의 공급자 관측 지표는 HTTP Mock 수락이다.

첫 실행은 검증 스크립트에서 HTTP 모듈 이름이 함수 이름과 겹쳐 접수 전에 중단됐다.
이름을 수정한 후 기준선 130건을 다시 확인하고 두 실험을 진행했다.
스크립트, 종료·복구 이벤트, 최종 DB·Kafka 조회와 서비스 로그를 로컬 `build/reports/remote-smoke/aws-app-crash-DgeIRD`에 보관했다.
실험 서비스를 종료했고 EC2와 MySQL·Kafka 볼륨을 보존했다.
Gradle 기본 테스트 명령은 3초에 성공했다. `UP-TO-DATE`로 새 JUnit 실행은 0개였다.

## EC2 인스턴스 중지와 시작 검증

2026-11-17 서울 리전의 동일 EC2 한 대에서 배포 SHA `03f88cc`로 이전 완료 알림 138건을 기준선으로 삼았다.
합성 알림 8건을 HTTP 202로 접수했다. 처음 4건은 Relay만 켜 Kafka에 발행했고, 다음 4건은 Relay와 Worker를 꺼서 미발행 Outbox에 남겼다.
중지 직전에 8건 모두 DB `QUEUED`, 발송 시도 0회, Mock 수락 0건임을 확인했다.

EC2 콘솔에서 기본 중지를 요청하고 KST 15:46:15에 `중지됨`을 확인했다.
같은 인스턴스를 시작해 15:47:23에 `실행 중`을 확인했다. 루트 EBS 볼륨과 파일시스템 UUID는 같았고 Linux 부팅 ID와 공인 IPv4는 바뀌었다.
새 주소에 기존 SSH 호스트 키로 접속했다. 기본 중지는 OS의 정상 종료를 시도한다. [AWS 중지·시작 동작](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/Stop_Start.html)

| 중지 전 상태 | EC2 시작 후 앱 기동 전 | 정상 설정으로 앱 기동 후 |
| --- | --- | --- |
| DB에만 저장된 Outbox `PENDING` 4건 | 기존 알림 ID로 `QUEUED`, Outbox `PENDING`, 발송 시도 0회를 대조 | 4건 신규 발행 및 DB 완료. 각각 성공 시도 1회 |
| Outbox `PUBLISHED`, Kafka 미커밋 4건 | 기존 알림 ID로 `QUEUED`, Outbox `PUBLISHED`, 발송 시도 0회를 대조. 요청 오프셋과 커밋 상태가 중지 전과 일치 | 새 Kafka 레코드 없이 기존 4건을 처리. 각각 성공 시도 1회 |

신규 알림 8건의 DB 완료와 Mock 요청·수락이 각각 8건으로 일치했다. 관측한 유실과 중복 수락은 0건이었다.
같은 키와 본문으로 다시 요청했을 때 HTTP 200을 받았고, 8건 모두 최초 알림 ID가 유지됐다.
Kafka의 중지 전 끝 오프셋은 40·56·46, 커밋은 37·55·46이었다. 앱 기동 후 끝과 커밋은 40·58·48로 일치했고 미처리·Retry·DLQ는 0건이었다.
이번 실험은 공급자 호출을 시작하기 전 남아 있던 작업을 대상으로 했다. 공급자가 수락했으나 DB에 결과가 남지 않은 경우의 별도 관측은 위 JVM 실험에 기록했다.

콘솔 상태 캡처, 단계별 DB·Kafka 관측, 스크립트와 검증 결과를 로컬 `build/reports/remote-smoke/aws-host-stop-mBD3r7`에 보관했다.
실험 서비스는 종료했고 EC2는 실행 상태로 뒀다. EBS와 MySQL·Kafka 볼륨은 보존했다.

## 두 EC2 앱 호스트의 처리 인계 검증

2026-11-17 서울 리전의 두 EC2(Ubuntu 24.04, Java 21)에 체크섬을 검증한 배포 SHA `03f88cc`의 같은 앱을 띄웠다.
A(`m7i-flex.large`)에는 API·Outbox Relay·Worker 및 공유 MySQL·Kafka·HTTP Mock을 뒀다. B(`t3.small`)에는 Relay를 끈 앱의 API·Worker를 띄웠다.
B가 Mac의 SSH 포워딩을 거쳐 A의 공유 테스트 백엔드에 접속하도록 구성했다. 앱·DB·Kafka·Mock에 인바운드 규칙을 추가하지 않았다.
두 호스트의 부팅 ID가 달랐고 Worker는 각각 한 컨슈머로 같은 `notification-worker-v1` 그룹에 참여했다. 요청 파티션은 A가 2번, B가 0·1번을 맡았다.

| 확인 구간 | MySQL·HTTP Mock | Kafka 요청 파티션 0·1·2 |
| --- | --- | --- |
| 장애 전 대조군 10건 | A 3건과 B 7건 처리 확인. DB 완료·Mock 요청·수락 각각 10건 | 끝·커밋 `42·63·51`, 미처리 0건 |
| B 중지 직전, 실험 요청 12건 | A 몫 6건 완료. B 몫 6건은 모두 `QUEUED`, Outbox `PUBLISHED`, 발송 시도 0회 | 끝 `43·68·57`, 커밋 `42·63·57`, 미처리 `1·5·0` |
| B 중지 후, 같은 12건 대조 | A가 남은 6건을 인계. 12건 모두 ID별 성공 시도 1회. 같은 키를 재요청한 12건은 기존 ID 반환, 추가 Mock 호출 없음 | A가 세 파티션을 모두 소유. 끝·커밋 `43·68·57`, 미처리 0건 |
| B가 중지된 상태에서 신규 3건 | A가 3건을 추가 처리. 이번 실험의 25건 전부 DB 완료, Mock 요청·수락 각각 25건 | 끝·커밋 `44·68·59`, 미처리·Retry·DLQ 0건 |

발송 전 미처리 상태를 확실히 만들기 위해 대조군 완료 뒤 B의 JVM을 잠시 `SIGSTOP`으로 멈췄다.
B가 여전히 그룹 내 파티션을 소유하고 미처리 6건이 확인된 뒤 16:04:47 KST에 EC2 콘솔에서 B의 기본 중지를 요청했다.
B의 SSH 연결이 끊긴 직후에도 미처리 6건이 그대로였고, 콘솔은 16:05:21에 `중지됨`을 표시했다.
16:06:27에 Kafka가 heartbeat 만료로 B를 제외했고, 16:06:30에 같은 A 소비자가 파티션 0·1을 추가로 받았다.
중지 요청부터 재할당 확인까지 약 103초였다. 미처리 상태를 준비할 시간을 확보하려고 Kafka `session.timeout.ms`를 120초로 설정한 실험값이다. 운영 복구 시간으로 일반화할 수 없다.
첫 검증은 결과를 기다리는 85초 제한에 먼저 도달했다. 서비스를 재시작하거나 실험 요청을 다시 접수하지 않고 후속 검증으로 같은 12건의 DB·Mock·Kafka 기록을 대조했다.

관측한 유실과 HTTP Mock 중복 수락은 각각 0건이다. A의 JVM·MySQL·Kafka·Mock 재시작은 없었고, 기존 실험의 `UNKNOWN` 1건도 증가하지 않았다.
공급자 호출 전에 밀린 작업의 인계를 검증했다. 공급자가 수락한 직후 DB 기록 전에 죽는 경우에는 앞선 JVM 강제 종료 실험에서 중복 수락이 1건 관측됐다.
공유 인프라가 있는 A 자체의 장애나 DB·Kafka 장애, VPC 직결 경로, 실제 FCM/단말 도착은 이 실험 범위 밖이다.

로컬 근거는 `build/reports/remote-smoke/aws-two-host-20261117/`의 `reconciliation.jsonl`, `post-stop-reconciliation.jsonl`, `broker-rebalance.txt`, `survivor-rebalance.txt`, `console-stopped.json`이다.
실험 후 A의 앱·Mock·Compose 서비스와 SSH 터널을 종료했다. A EC2는 이전과 같이 실행 상태이고 B는 중지 상태다. 두 호스트의 EBS와 기존 MySQL·Kafka 볼륨은 보존했다.
`./gradlew --no-daemon --console=plain test`는 성공했고 `UP-TO-DATE`로 새 JUnit 실행은 0개였다.
Gradle 기본 테스트는 3초에 성공했다. `UP-TO-DATE`로 새 JUnit 실행은 0개였다.

## 공유 MySQL과 Kafka 중단 및 복구 검증

2026-11-17 서울 EC2 두 대에서 같은 배포 SHA `03f88cc`와 `notification-worker-v1` 그룹을 사용했다. A에 앱·Outbox Relay·HTTP Mock·MySQL 8.4.8·Kafka 4.0.2를 두고 B에 앱과 Worker를 두었다. B는 기존 SSH 포워딩으로 A의 인프라에 접속했다. MySQL과 Kafka를 한 번에 하나씩 `docker compose stop -t 10`으로 중단하고 `docker compose start --wait`로 원래 컨테이너와 볼륨을 복구했다. 각각 다른 의존 서비스의 컨테이너 시작 시각이 유지됐음을 확인했다. [Compose 중지](https://docs.docker.com/reference/cli/docker/compose/stop/) · [Compose 시작](https://docs.docker.com/reference/cli/docker/compose/start/)

### MySQL 중단

기존 완료 알림 171건과 Kafka 요청 파티션의 커밋·끝 오프셋 `44·68·59`에서 시작했다. B의 JVM을 잠시 멈춰 합성 요청 10건 중 7건을 B 소유 파티션에 `QUEUED`, Outbox `PUBLISHED`, 발송 시도 0회로 남겼다. A는 나머지 3건을 이미 완료했다. 16:14:43 KST에 MySQL 컨테이너를 중지한 뒤 B의 JVM을 재개했다.

| 구간 | 앱과 Worker | Kafka와 Mock |
| --- | --- | --- |
| MySQL 중단 중 | 두 JVM은 살아 있었고 헬스 체크는 각각 HTTP 503. 두 Worker는 해당 메시지의 DB 처리 오류로 소비를 중지했다. | 커밋 `44·68·62`, 끝 `47·72·62`, 미처리 `3·4·0`. Mock 수락은 장애 전 3건에서 그대로였다. |
| MySQL만 복구 | 두 헬스 체크가 HTTP 200으로 돌아온 뒤 12초를 더 관찰했다. Worker 실행 지표는 두 호스트 모두 0이었다. | 같은 ID 7건이 `QUEUED`, 발송 시도 0회로 남았다. 커밋과 Mock 건수도 그대로였다. |
| 앱 JVM 두 개를 재시작 | 동일한 7건을 복구했다. 이번 요청 10건 각각에 성공 시도 1회가 있었다. 같은 키를 다시 보내면 원래 ID를 반환했다. | 커밋과 끝 `47·72·62`, Mock 요청·수락 각각 10건. 관측한 유실·중복 수락·미처리 각 0건. |

DB 처리 실패가 발생하면 `NotificationWorker`가 해당 오프셋을 커밋하지 않고 예외를 내보낸다. `WorkerPauseErrorHandler`는 DB 예외를 일시 중지 후 재개 대상에 포함하지 않아 Kafka 리스너를 중지한다. 이번 복구에서는 두 앱을 재시작한 뒤 처리가 재개됐다. HTTP 헬스 체크와 Worker 실행 지표를 각각 확인해야 하는 이유가 이 실험에서 드러났다.

### Kafka 중단

두 JVM이 같은 소비 그룹에 참여한 뒤 Kafka만 중단했다. 첫 실행의 검증 스크립트는 Outbox가 발행을 시도 중일 때 사용하는 `PROCESSING` 상태를 잘못 판정했다. `finally`에서 Kafka가 시작된 후 같은 8건이 각각 한 번 완료되고 Mock도 8건을 추가 수락한 것을 대조했다. 상태 판정을 수정해 새 요청 8건으로 중단과 복구를 다시 실행했다.

| 구간 | MySQL·HTTP Mock | 확인 결과 |
| --- | --- | --- |
| Kafka 중단 중 | A·B API 각각 4건에 HTTP 202. MySQL에 알림·Outbox 8건을 저장했다. | 알림 8건 모두 `QUEUED`, 공급자 발송 시도 0회, 신규 Mock 수락 0건. 표본 시점의 Outbox는 `PENDING` 7건(발행 시도 0회 6건, 1회 1건)과 `PROCESSING` 1건(발행 시도 1회)이었다. |
| Kafka 복구 후 | 같은 8건 각각에 DB 성공 시도 1회. Mock 요청·수락 8건씩 증가했다. 같은 키를 다시 보내면 원래 ID를 반환했다. | 두 앱 JVM의 PID가 같았고 두 Worker가 동작했다. 요청 끝·커밋은 `51·74·64`에서 `55·76·66`으로 증가했고 미처리·Retry·DLQ는 0건이었다. |

MySQL 실험과 Kafka 두 실행의 합성 요청은 총 26건이었다. DB 완료와 Mock 요청·수락이 각각 26건씩 증가했고 기존 `UNKNOWN` 1건은 그대로였다. 확인한 경계는 공급자 호출 전에 Kafka나 Outbox에 남은 작업이다. 공급자 수락 직후 DB에 결과를 쓰는 도중의 장애, 데이터 볼륨 손실과 실제 단말 도착은 별도 검증이다.

근거는 `build/reports/remote-smoke/aws-shared-dependency-shCoTW/`의 `reconciliation.jsonl`, `mysql-worker-stop-evidence.txt`, `kafka-checkpoint.jsonl`, `kafka-recheck.jsonl`이다. `./gradlew --no-daemon --console=plain test`는 성공했고 `UP-TO-DATE`로 새 JUnit 실행은 0개였다.
실험 후 양쪽 앱·Mock·Compose 서비스와 SSH 터널을 종료했다. A EC2는 실행 상태로 뒀고 B는 중지했다. MySQL과 Kafka의 데이터 볼륨은 보존했다.

## MySQL 복구 후 Worker 자동 재개

2026-11-18에 발송 선점 트랜잭션을 시작하거나 실행하는 중 확인된 JDBC 연결 오류(SQLState `08` 계열)를 자동 복구 대상으로 분류했다. 리스너는 같은 Kafka 그룹에 남아 poll을 이어가며, 실패한 레코드의 오프셋을 커밋하지 않는다. 대기 중에는 리스너 컨테이너마다 하나의 작업이 2초 간격으로 `SELECT 1`을 확인한다. 쿼리가 성공하면 리스너가 같은 레코드를 다시 처리한다. 대기와 재개는 `notification_worker_database_pauses_pending`, `notification_worker_database_resumes_total`로 관찰한다. 검증 범위는 발송 선점 단계다. 선점 커밋 결과가 불명확하거나 공급자 호출 이후 DB 결과를 저장하다 오류가 난 경우에는 기존 중지 경로로 처리한다. [MySQL Connector/J 연결 오류](https://dev.mysql.com/doc/connector-j/en/connector-j-usagenotes-troubleshooting.html) · [Spring Kafka 오류 처리](https://docs.spring.io/spring-kafka/reference/3.3/kafka/annotation-error-handling.html)

로컬에서 앱 JVM 두 개와 MySQL 8.4.8·Kafka 4.0.2·HTTP Mock을 실행했다. 이전 서울 EC2 실험처럼 Kafka는 계속 켜 둔 채 `docker compose stop -t 10 mysql`로 MySQL만 멈춘 뒤, `docker compose start --wait mysql`로 같은 컨테이너와 볼륨을 시작했다. 정상 요청 15건을 기준선으로 확보한 뒤 합성 요청 10건을 추가했다.

| 구간 | 관측 결과 |
| --- | --- |
| 중단 직전 | 10건 중 3건 완료. B가 맡은 7건은 `QUEUED`, Outbox `PUBLISHED`, 발송 시도 0회. 파티션 0·1·2의 커밋 `2·4·12`, 끝 `7·6·12` |
| MySQL 중단 중 | 두 JVM의 PID와 Kafka 소비자 ID가 유지됐다. B의 DB 대기 지표는 1이었고 미커밋 7건과 Mock 수락 건수는 그대로였다. |
| MySQL만 재시작 | 같은 두 JVM과 소비자에서 B가 한 번 자동 재개했다. 7건을 모두 복구해 이번 10건 각각에 성공 시도 1회를 확인했다. 같은 요청 키 10개가 기존 알림 ID를 반환했다. 끝·커밋 `7·6·12`, 유실·Mock 중복 수락·Kafka 미처리·Retry·DLQ 각각 0건. |

첫 로컬 실험은 EC2용 `sudo`가 포함된 Docker 상태 조회에서 중단됐다. 로컬 실행 경로에서 `sudo`를 제거해 격리된 데이터로 다시 실행했다. 별도 Testcontainers 통합 테스트에서는 MySQL 중단 상태가 Kafka의 5초 `max.poll.interval.ms`를 넘는 동안 그룹과 미커밋 오프셋을 유지하고 공급자 호출 0회를 확인했다. MySQL을 재개하자 같은 그룹 멤버가 알림을 처리했고, HTTP Mock 요청·수락과 DB 성공 시도는 각 1회였다.

`HttpWorkerTest`, `WorkerPauseErrorHandlerTest`, `WorkerRebalanceTest`, `WorkerQuotaIntegrationTest`, `WorkerCircuitBreakerIntegrationTest`의 43개 Gradle 테스트가 통과했다. 로컬 중단·재시작 검증의 원시 대조 로그는 `build/reports/remote-smoke/aws-mysql-auto-recovery-20261118/local-exact-rerun.jsonl`에 있다.

### 서울 EC2 재검증

2026-11-18 서울 EC2 두 대에 로컬에서 검증한 것과 같은 JAR를 배포하고 양쪽에서 SHA-256 `7db738e4babcf7edb02d5bf7d7f3f1e7f2194367b7d423572cf4d3c8dbfd576b`를 검증했다. A는 API·Outbox Relay·Worker와 공유 MySQL 8.4.8·Kafka 4.0.2·HTTP Mock을, B는 별도 JVM의 API와 Worker를 실행했다. 두 Worker는 같은 `notification-worker-v1` 그룹에 참여했다. 이전 실험의 정상 완료 수 197건과 Kafka 요청 파티션 끝·커밋 `55·76·66`을 기준선으로 사용했다.

| 구간 | 관측 결과 |
| --- | --- |
| MySQL 중단 직전 | 합성 요청 10건 중 A가 5건을 완료했다. B가 맡은 5건은 `QUEUED`, Outbox `PUBLISHED`, 발송 시도 0회였다. 파티션 0·1·2의 커밋 `55·76·71`, 끝 `58·78·71`, 미커밋 `3·2·0`이었다. |
| MySQL 중단 중 | A와 B에서 기존 JVM PID와 Kafka 그룹 멤버 ID를 유지했다. B의 DB 대기 지표는 1, 재개 횟수는 0이었다. 미커밋 5건과 Mock 수락 5건이 그대로였다. |
| MySQL만 복구 | 원래 컨테이너와 볼륨으로 MySQL을 시작했다. Kafka는 같은 프로세스로 유지됐다. B의 재개 횟수가 1이 됐고 기존 JVM과 그룹 멤버가 5건을 모두 처리했다. 요청 끝·커밋은 `58·78·71`로 일치했다. |

이번 합성 요청 10건 모두 기존 ID로 완료됐다. DB에서는 알림별 성공 시도가 1회였고, HTTP Mock 요청과 수락은 각각 총 10건이었다. 같은 요청 키 10개로 다시 요청했을 때 기존 ID를 받았으며 Mock 호출은 늘지 않았다. 관측한 유실·중복 수락·Kafka 미처리·Retry·DLQ는 각각 0건이었다. 이전 실험의 `UNKNOWN` 1건은 그대로였다. 이번 원격 실험의 검증 범위는 공급자 호출 전에 미커밋된 작업이다.

첫 기동은 이전 실험의 systemd 유닛 이름이 남아 중단됐다. 새 유닛 이름으로 같은 JAR를 기동한 뒤 검증을 시작했다. 실험 중에는 보안 그룹의 유일한 TCP 22 소스를 현재 핫스팟 `/32`로 잠시 교체했다. 실험 앱·Mock·Compose 서비스와 SSH 터널을 종료한 뒤 원래 `/32`로 되돌리고 임시 주소가 빠졌음을 콘솔에서 확인했다. A EC2는 실행 상태로 뒀고 B EC2는 다시 중지했다. 기존 MySQL·Kafka 데이터 볼륨은 보존했다.

원격 실행 근거는 `build/reports/remote-smoke/aws-mysql-auto-recovery-20261118/`의 `remote-reconciliation.jsonl`, `deploy-remote.txt`, `remote-services.txt`, `cleanup-remote.txt`, `ssh-rule-restored.json`에 있다.

## HTTP Mock 수락 후 MySQL 장애

2026-11-18에 보완 버전의 앱과 MySQL 8.4.8·Kafka 4.0.2·HTTP Mock으로 이 장애 시점을 로컬에서 재현했다. Mock 설정은 성공 응답을 3.5초 지연했다. 합성 요청 3건 중 1건의 Mock 수락을 확인했을 때 DB 상태는 `PROCESSING`과 시도 이력 `STARTED`였고 나머지 2건은 `QUEUED`였다. 그 상태에서 Docker `pause`로 MySQL이 응답하지 않게 한 뒤, Worker가 완료 저장을 시도하고 정지할 때까지 기다렸다. Kafka는 계속 실행했다. [Docker 컨테이너 일시 중지](https://docs.docker.com/reference/cli/docker/container/pause/)

| 구간 | 로컬 관측 결과 |
| --- | --- |
| MySQL 응답 중단 | 기존 앱 PID에서 DB 완료 처리 타이머 1회와 Worker 정지를 확인했다. Kafka 끝은 `9·11·13`이었고 커밋은 기존 `8·10·12`에 남았다. Mock 수락은 1회였다. |
| MySQL 복구만 적용 | 같은 MySQL 컨테이너가 응답하고 HTTP 헬스 체크가 복구됐다. Worker는 여전히 정지 상태였고, 첫 알림의 DB 결과는 `STARTED`로 남았다. |
| 선점 기한 만료 뒤 앱 재시작 | 3건 모두 완료됐다. 먼저 수락된 알림의 DB 시도 순서는 `UNKNOWN → PROVIDER_ACCEPTED`였고 다른 2건은 1회 시도로 완료됐다. Mock 요청·수락 각각 4건, 중복 수락 1건, 유실·Kafka 미처리·Retry·DLQ 0건이었다. |

DB에 수락 여부가 남지 않은 작업은 선점 기한 만료 뒤 동일 Kafka 레코드에서 다시 처리된다. 이번에는 Mock이 첫 요청을 이미 수락해 중복 수락이 생겼다. 로컬 원시 대조 로그는 `build/reports/remote-smoke/aws-mysql-after-accept-20261118/local-boundary.jsonl`에 있다.

### 서울 EC2의 수락 후 MySQL 장애

2026-11-18 서울 EC2 A에서 같은 자동 재개 JAR의 SHA-256을 검증하고, 기존 MySQL 8.4.8·Kafka 4.0.2 볼륨과 HTTP Mock을 사용했다. 정상 완료 207건과 Kafka 요청 파티션 끝·커밋 `58·78·71`을 기준선으로 삼았다. Mock은 성공 응답을 3.5초 지연했고, Worker HTTP 응답 제한은 5초로 설정했다. Kafka는 실험 구간 내내 같은 컨테이너에서 동작했다.

| 구간 | 서울 EC2 관측 결과 |
| --- | --- |
| Mock 수락 직후 | 합성 요청 3건이 Kafka에 발행됐다. Mock이 1건을 수락했고 해당 DB 이력에는 `PROCESSING`과 `STARTED`가 남아 있었다. 나머지 2건의 발송 시도는 0회였다. 이 시점 포착 후 53ms에 MySQL을 `pause`했다. Mock은 아직 첫 요청의 응답을 지연 중이었다. |
| MySQL 응답 중단 | DB 완료 처리 타이머에 시도 1회가 기록됐고 Worker는 정지했다. 앱 JVM PID는 유지됐다. Kafka 요청 끝은 `59·79·72`, 커밋은 `58·78·71`이었다. Mock 수락 건수는 1회였다. |
| MySQL 복구만 적용 | 같은 MySQL 컨테이너를 `unpause`했고 앱 헬스 체크가 복구됐다. Worker는 계속 정지 상태였고 첫 알림의 이력은 `STARTED`로 남았다. |
| 선점 기한 만료 뒤 앱 재시작 | 기존 알림 3건 모두 완료됐다. 먼저 수락된 알림의 DB 이력은 `UNKNOWN → PROVIDER_ACCEPTED`였고 나머지 2건은 각각 한 번에 성공했다. Mock 요청과 수락은 각각 총 4회로 중복 수락 1회를 관측했다. Kafka 끝과 커밋은 `59·79·72`로 일치했고 유실·미처리·Retry·DLQ는 0건이었다. |

같은 요청 키 3개로 재요청했을 때 모두 기존 알림 ID를 반환했고, Mock 호출은 늘지 않았다. 공급자 수락 여부가 DB에 남지 않아 Worker가 같은 Kafka 레코드를 다시 처리하면서 중복 수락이 발생했다. 여기서 수락은 HTTP Mock의 관측값이다.

실험 후 앱·Mock·Compose 서비스를 종료하고 MySQL·Kafka 데이터 볼륨을 보존했다. SSH 규칙은 기존 단일 `/32` 주소로 원복했고 임시 핫스팟 주소가 빠진 것을 콘솔에서 확인했다. 원시 로그와 복원 기록은 `build/reports/remote-smoke/aws-mysql-after-accept-20261118/remote-boundary.log`, `ssh-rule-restored.json`에 있다.

### HTTP Mock 멱등성 적용 후 서울 EC2 재검증

2026-11-18에 HTTP 공급자 어댑터가 발송과 재처리에서 알림 UUID를 동일한 `Idempotency-Key`로 보내도록 변경했다. HTTP Mock은 최초 수락과 키 등록을 한 임계 구역에서 처리하고, 같은 키와 본문으로 다시 요청하면 처음 생성한 공급자 ID를 즉시 반환한다. 키는 Mock 프로세스의 메모리에 최대 1,100,000개 보관한다. 용량이 차면 기존 키를 보존하며 새 키에 HTTP 503을 반환한다. [HTTP Mock 계약과 설정](S6_HTTP_MOCK.md)

서울 EC2 A에 새 앱과 Mock JAR를 배포하고 두 파일의 SHA-256을 확인했다. 기준선은 DB 정상 완료 210건과 Kafka 요청 파티션 끝·커밋 `59·79·72`였다. 합성 요청 3건 중 1건을 Mock이 수락하고 DB에 `STARTED`로 남은 시점을 포착했다. 첫 응답이 지연 중일 때 MySQL을 일시 중지했다. 이전 실험과 같이 완료 저장 단계에서 Worker가 멈췄고, MySQL만 복구한 직후에는 기존 JVM이 살아 있었지만 Worker는 정지 상태였다. 당시 Kafka 요청 끝은 `60·81·72`, 커밋은 `59·79·72`였다.

선점 기한이 지난 뒤 앱만 재시작했다. 앞서 수락한 알림의 Kafka 레코드가 다시 처리됐고, 같은 Mock 프로세스가 최초 수락 결과를 반환했다. 그 알림의 DB 시도 이력은 `UNKNOWN → PROVIDER_ACCEPTED`였다.

| 지표 | 멱등성 적용 전 | 멱등성 적용 후 |
| --- | ---: | ---: |
| 합성 알림의 DB 완료 | 3 | 3 |
| HTTP Mock 요청 | 4 | 4 |
| HTTP Mock 수락 | 4 | 3 |
| 기존 수락 결과 재응답 | 0 | 1 |
| 관측한 중복 수락 | 1 | 0 |
| 관측한 유실 | 0 | 0 |

최종 Kafka 끝과 커밋은 `60·81·72`로 일치했고 미처리·Retry·DLQ는 0건이었다. 같은 접수 키 3개를 다시 보내도 기존 알림 ID를 받았고 공급자 호출은 늘지 않았다. 이번 검증은 Mock 프로세스가 살아 있는 동안의 중복 수락을 다룬다. Mock을 재시작하면 메모리에 보관한 키가 사라진다.

Gradle에서 Mock 서버, HTTP 공급자, Worker, Worker 동시성 관련 테스트 54개가 새로 실행돼 모두 통과했다. 로컬 테스트는 첫 응답 지연 중 동일 키 재요청, 본문 충돌, 저장소가 찬 상태에서의 기존 결과 반환도 포함했다. 첫 JAR 전송 중 핫스팟 IP가 바뀌어 끊겼다. 현재 IP 하나로 임시 규칙을 갱신하고 이전 JAR를 기준으로 변경분을 전송한 뒤 두 파일의 체크섬을 확인했다.

실험 앱·Mock과 Compose 서비스를 종료했고 MySQL·Kafka 데이터 볼륨을 보존했다. SSH는 기존 단일 `/32` 주소로 복원했고 임시 주소가 빠진 것을 확인했다. 실행 결과와 체크섬은 `build/reports/remote-smoke/aws-mock-idempotency-20261118/remote-idempotency-rerun.log`, `verified-jars.sha256`, `ssh-rule-restored.json`에 있다.

### HTTP Mock 재시작 후 멱등성 기록 복구

2026-11-18에 HTTP Mock 전용 H2 파일 저장소를 도입했다. Mock은 알림 UUID 기본 키, 본문 SHA-256과 최초 공급자 ID를 저장하고 `CHECKPOINT SYNC`를 마친 뒤 요청을 수락한다. 같은 파일을 열면 이전 실행에서 저장한 키와 결과를 다시 사용할 수 있다. [Mock 실행 설정](S6_HTTP_MOCK.md) · [H2 동기화 명령](https://h2database.com/html/commands.html#checkpoint)

로컬에서 합성 요청 3건 중 1건이 Mock에서 수락되고 MySQL에 `STARTED`만 남았을 때 MySQL을 일시 중지했다. Worker가 완료 저장에 실패해 정지한 뒤, MySQL이 계속 응답하지 않는 동안 Mock을 `SIGKILL`로 종료하고 같은 파일을 사용해 재시작했다. 새 Mock 프로세스의 수락 카운터는 0이었고 `storedAcceptances`는 1이었다.

MySQL을 복구하고 선점 기한이 지난 뒤 앱을 재시작했다. HTTP 요청 4회에서 최초 수락 3회와 기존 수락 결과 재응답 1회를 확인했다. DB 완료 3건, 유실·중복 수락·Kafka 미처리·Retry·DLQ는 각각 0건이었다. 서버 재시작 뒤 동일한 공급자 ID를 반환하고 저장 용량을 복구하는 테스트를 포함해 관련 Gradle 테스트 56개를 통과했다. 원시 로그는 `build/reports/remote-smoke/aws-mock-persistent-20261118/local-persistent.log`에 있다.

#### 서울 EC2에서 Mock 재시작 검증

2026-11-18 서울 EC2 A에서 앱과 파일 저장소를 적용한 Mock JAR의 SHA-256을 확인했다. 기존 DB 완료 213건과 Kafka 요청 끝·커밋 `60·81·72`를 기준선으로 삼았다. Mock 성공 응답은 3.5초 지연했고, 합성 요청 3건 중 1건이 수락됐지만 DB에는 `STARTED`만 남은 순간을 포착했다.

| 구간 | 서울 EC2 관측 결과 |
| --- | --- |
| MySQL 응답 중단 | Mock 수락 1회가 기록된 상태에서 MySQL을 `pause`했다. 완료 저장 시도가 실패해 Worker가 멈췄다. Kafka 요청의 끝은 `60·83·73`, 커밋은 `60·81·72`였다. |
| MySQL 중단 중 Mock 재시작 | 기존 Mock을 `SIGKILL`로 종료했다. 새 PID에서 같은 로컬 H2 파일을 사용했다. 프로세스의 수락 카운터는 0이었고, 이전에 저장된 수락 1건을 다시 읽었다. MySQL은 이 시점에도 응답 중단 상태였다. |
| MySQL 복구와 선점 기한 만료 후 앱 재시작 | 알림 3건 모두 완료됐다. 새 Mock은 요청 3회에 최초 수락 2회와 기존 결과 재응답 1회를 기록했다. 이전 Mock까지 합친 총 요청은 4회, 최초 수락은 3회, 중복 수락은 0회였다. |

첫 알림의 DB 시도 이력은 `UNKNOWN → PROVIDER_ACCEPTED`였다. Kafka 끝과 커밋은 `60·83·73`으로 일치했고 유실·미처리·Retry·DLQ는 각각 0건이었다. 같은 접수 키 3개는 기존 ID 3개를 반환했고 Mock 호출은 늘지 않았다. 이 검증은 같은 H2 파일을 유지한 상태의 Mock 프로세스 재시작을 다룬다.

실험 앱·Mock·Compose 서비스를 종료하고 MySQL·Kafka 볼륨과 실험용 H2 파일을 보존했다. SSH 규칙을 원래의 단일 `/32`로 복원한 뒤 임시 핫스팟 주소가 빠졌는지 확인했다. 실행 증거는 `build/reports/remote-smoke/aws-mock-persistent-20261118/remote-persistent.log`, `verified-jars.sha256`, `ssh-rule-restored.json`에 있다.

#### EC2 중지·시작 후 EBS 수락 기록 검증

2026-11-19 서울 EC2 A에서 직전 Mock 재시작 실험과 같은 앱·Mock JAR의 SHA-256을 검증했다. 기존 DB 완료 216건과 Kafka 요청의 파티션 끝·커밋 `60·83·73`을 기준선으로 삼았다. Mock 성공 응답은 3.5초 지연했고, Worker HTTP 응답 제한은 5초였다.

| 구간 | 서울 EC2 관측 결과 |
| --- | --- |
| Mock 첫 수락 직후 MySQL 장애 | 합성 알림 3건 중 첫 알림이 Mock에 수락됐고 HTTP 응답은 진행 중이었다. MySQL에는 첫 알림이 `PROCESSING/STARTED`, 나머지 2건이 `QUEUED`로 남았다. 관측 시점에서 57ms 뒤 MySQL 컨테이너가 일시 중지된 상태를 확인했다. 완료 저장 시도 뒤 Worker가 정지했고, Kafka 끝은 `63·83·73`, 커밋은 `60·83·73`이었다. |
| EC2 중지·시작 | MySQL이 일시 중지됐고 Mock JVM은 살아 있는 상태에서 EC2 기본 중지를 요청했다. 콘솔에서 09:15:47 `중지됨`, 09:16:20 `실행 중`을 확인했다. 시각은 KST 기준이다. |
| 앱 기동 전 기록 대조 | Linux 부팅 ID가 바뀌었고, 수락 파일이 있는 루트 EBS 볼륨 ID와 파일시스템 UUID는 그대로였다. 기존 H2 파일을 읽기 전용으로 열어 첫 알림의 최초 수락 ID를 읽었다. MySQL의 `STARTED`·`QUEUED` 상태와 Kafka 끝·커밋은 중지 전과 같았다. 같은 파일로 시작한 Mock은 신규 수락 0회, 기존 저장 수락 1건을 보고했다. |
| Worker 재시작과 최종 대조 | 선점 기한 만료 후 Worker를 시작했다. 새 Mock은 HTTP 요청 3회에서 신규 수락 2회와 기존 수락 결과 재응답 1회를 기록했다. 첫 알림의 시도 이력은 `UNKNOWN → PROVIDER_ACCEPTED`였고, MySQL에 기록된 공급자 ID가 기존 EBS에서 읽은 최초 수락 ID와 일치했다. |

합성 알림 3건이 모두 완료됐다. 중지 전후를 합산한 HTTP 요청은 4회, 최초 수락은 3회, 기존 결과 재응답은 1회였다. 유실·중복 수락·Kafka 미처리·Retry·DLQ는 각각 0건이었고 최종 Kafka 끝·커밋은 `63·83·73`으로 일치했다. 같은 API 접수 키 3개도 기존 알림 ID를 반환했고 Mock 호출은 증가하지 않았다. 이 결과의 검증 범위는 동일 EBS를 유지한 EC2 기본 중지·시작이다. [EC2 중지·시작](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/Stop_Start.html) · [NVMe 장치의 EBS 볼륨 식별](https://docs.aws.amazon.com/ebs/latest/userguide/identify-nvme-ebs-device.html)

실험에 사용한 앱·Mock·Compose 서비스를 종료했고 MySQL·Kafka 볼륨과 H2 파일을 보존했다. EC2는 실행 중인 상태로 복구했다. SSH 인바운드는 원래의 단일 `/32`로 복원했고 임시 핫스팟 주소가 빠졌음을 콘솔에서 확인했다. 증거는 `build/reports/remote-smoke/aws-mock-ebs-20261119/`의 `before.log`, `after.log`, `ec2-stopped.json`, `ec2-started.json`, `ssh-rule-restored.json`에 있다.

### 캠페인 묶음 균등 배정 구현과 서울 10만 건 검증

2026-12-01 실제 캠페인 Relay에 `app.async.relay.campaign-chunk-round-robin=true`를 추가했다. 캠페인 묶음의 저장된 순번과 Kafka 요청 토픽의 현재 파티션 수를 사용한다. 사전 구성한 4파티션과 함께 실행할 수 있도록 Worker 설정의 소비자 상한은 4로 뒀다. [옵션 사용법과 전환 조건](S7_CAMPAIGN_BATCH.md#캠페인-요청-묶음을-kafka-파티션에-균등-배정하기)

Outbox·배치·설정·Worker 허가 관련 Gradle 테스트 103개가 모두 통과했다. 같은 구현을 묶어 Kafka·MySQL·Redis·HTTP Mock을 쓰는 1,000건 예약 캠페인 테스트를 로컬에서 한 번 더 통과했다. 파티션별 Mock 고유 수락은 300·300·200·200건으로 100명 단위 10개 묶음의 배정과 일치했다. 캠페인 1,000건과 실시간 82건의 DB 완료·고유 Mock 수락 및 Kafka 최종 위치가 일치했다. 중복 수락·대상 매핑 오류·재시도·DLQ는 0건이었다.

서울 본실험은 기존 `m7i-flex.large` 한 대에서 공유 MySQL, 캠페인 요청 4파티션·4워커, 실시간 워커 3개, `campaign-flexible`, 최대 5건 결과 커밋, Redis 캠페인 초당 200건과 HTTP Mock을 사용했다. 실제 애플리케이션 옵션을 켠 빌드에서 한 회차를 실행했다. 09:37:40 KST 예약 전에 대상 10만 건을 저장했고, Batch 준비에는 195.589초가 걸렸다. [검증 JSON과 런타임 SHA-256](experiments/s9-seoul-campaign-round-robin-100k-2026-12-01.json)

| 지표 | 서울 10만 건 결과 |
| --- | ---: |
| 평균 Mock 고유 수락 | **133.14건/초** |
| 예약부터 첫 수락 | 3.112초 |
| 예약부터 95% 수락 | 716.419초 |
| 예약부터 마지막 수락 | 751.098초 |
| 발송 중 실시간 API p95 | **34.52ms** |
| 파티션별 Mock 고유 수락 | 25,000 / 25,000 / 25,000 / 25,000건 |
| 마지막 파티션만 남은 시간 | 0.528초 |
| 실제 결과 커밋 | 22,484회 |

평균은 10만 건을 예약 시각부터 마지막 고유 HTTP 202까지 걸린 초로 나눴다. 실시간 API p95에는 혼합 발송 구간 요청 3,234건을 사용했다. 초당 100건과 실시간 p95 50ms 기준을 모두 충족했다. 새 원격 JUnit 1개가 통과했다. 캠페인 Mock 고유 수락·DB 완료·대상별 매핑 각 100,000건과 워밍업을 포함한 실시간 3,284건을 대조했다. 총 Mock 호출 103,284건에서 재응답과 중복 수락은 0건이었다. Kafka 캠페인 요청은 250개 묶음씩 네 파티션에 들어갔고 모든 요청의 끝과 최종 커밋 오프셋이 일치했다. 관측한 유실·대상 매핑 오류·재시도·DLQ는 각각 0건이었다.

임시 2222번으로 실행 결과를 회수하고 EC2의 시험 디렉터리를 삭제했다. 컨테이너 목록이 최초와 같은 상태를 확인했다. 정리 검증용 Instance Connect 연결은 첫 요청에서 실패해 한 번 재시도했고, 기존 22번 수신과 임시 2222번의 종료를 확인했다. 두 임시 보안 규칙을 제거해 최초 인바운드 두 규칙을 복구했고 EC2 두 대의 중지를 확인했다.

### 서울 EC2 같은 10만 건에서 기본 배정과 균등 배정 대조

2026-12-01 균등 배정 회차에 이어 같은 `m7i-flex.large`에서 기본 해시 배정을 한 회차 실행했다. 두 회차의 빌드 SHA-256·합성 캠페인 키, 공유 MySQL, 4파티션·4워커, `campaign-flexible`, 최대 5건 결과 커밋, Redis quota를 대조했다. 기본 배정은 10:29:47 KST 예약 전에 10만 건을 준비했다. 사전 로컬 1,000건에서도 기본 해시를 적용해 Mock 수락·DB 완료·Kafka 최종 위치 일치와 중복 수락 0건을 확인했다. [기본 회차 검증 JSON](experiments/s9-seoul-campaign-default-routing-100k-2026-12-01.json) · [균등 회차 검증 JSON](experiments/s9-seoul-campaign-round-robin-100k-2026-12-01.json)

| 지표 | 기본 해시 | 균등 |
| --- | ---: | ---: |
| 평균 Mock 고유 수락 | 133.46건/초 | 133.14건/초 |
| 예약부터 첫 수락 | 0.507초 | 3.112초 |
| 예약부터 95% 수락 | 704.747초 | 716.419초 |
| 예약부터 마지막 수락 | 749.273초 | 751.098초 |
| 발송 중 실시간 API p95 | 31.42ms | 34.52ms |
| 파티션별 고유 수락 | 24,700 / 24,200 / 25,700 / 25,400건 | 25,000 / 25,000 / 25,000 / 25,000건 |
| 마지막 파티션만 남은 시간 | 5.635초 | 0.528초 |
| 실제 결과 커밋 | 22,241회 | 22,484회 |

기본 해시의 실제 배정은 Kafka 클라이언트로 사전 계산한 값과 일치했다. 균등 배정은 마지막 파티션만 남은 구간을 약 5.107초 줄였다. 마지막 고유 수락은 기본 해시 회차에서 1.825초 빨랐다. 두 방식 모두 100건/초와 실시간 API p95 50ms 기준을 충족했다. 같은 합성 키에서 조건당 한 번씩 순차 실행한 결과다. 이번 분포처럼 기본 해시에서도 편중이 작을 때는 기본값을 사용하고, 균등 배정은 편중이 큰 캠페인에서 선택할 수 있게 둔다.

두 서울 회차의 같은 실험 빌드에는 별도로 작업 중인 Worker 선점 SQL 변경도 포함돼 있었다. 그 변경은 트래픽 역할과 알림 행을 두 번 읽던 경로를 한 번의 잠금 조회로 합친다. 따라서 표의 차이는 해당 빌드 안에서 배정 옵션을 비교한 값이다. 균등 배정 변경만 분리한 커밋의 처리량은 별도 원격 측정이 필요하다.

기본 해시 원격 JUnit 1개가 새로 통과했다. 캠페인 100,000건과 실시간 3,292건의 고유 Mock 수락·DB 완료·Kafka 최종 오프셋을 대조했다. Mock 호출 103,292건에서 중복 수락과 멱등성 재응답은 0건이었다. 관측한 유실·대상 매핑 오류·재시도·DLQ도 각각 0건이었다. 원격 시험 디렉터리와 임시 SSH 서비스·규칙을 제거했고 컨테이너 목록과 포트 22 수신, 원래 보안 규칙 두 개, EC2 두 대의 중지를 확인했다.

#### 로컬 4 vCPU에서 캠페인 허가 한도 400건과 1000건 비교

2026-12-03 로컬 Docker Desktop의 ARM64 Linux VM에서 캠페인 허가 한도만 400→1,000→1,000→400건/초로 바꿔 비교했다. 앱·HTTP Mock·MySQL·Kafka·Redis의 CPU 배정 범위는 같은 0–3이었다. 매회 새 DB와 빈 Mock 저장소에 동일한 합성 대상 10,000건을 예약 전에 준비했다. 캠페인 4파티션·워커 4개, 실시간 워커 3개, MySQL 2코어·메모리 2GiB, 캠페인·실시간 버스트 20·80, HTTP Mock 응답 지연 1ms, 선점·성공 커밋 최대 5건을 고정했다. 실시간 전용 예산은 800건/초이므로 Redis에서 읽은 총 한도는 각각 1,200건/초와 1,800건/초였다. [실행기](../scripts/run_shared_cpu_comparison.py)

| 회차 · 캠페인 한도/초 | 첫 수락 | 95% 수락 | 마지막 수락 | 평균 수락/초 | 발송 중 실시간 API p95 (요청 수) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 · 400 | 0.164초 | 27.913초 | 29.759초 | 336.04 | 14.17ms (144건) |
| 2 · 1,000 | 0.181초 | 15.237초 | 17.074초 | 585.69 | 14.86ms (82건) |
| 3 · 1,000 | 0.154초 | 16.406초 | 18.296초 | 546.56 | 23.52ms (87건) |
| 4 · 400 | 0.254초 | 30.531초 | 32.608초 | 306.67 | 25.21ms (151건) |

표의 첫 수락, 95% 수락, 마지막 수락은 예약 시각부터 각각 첫 번째, 9,500번째, 10,000번째 고유 HTTP 202 응답 완료까지의 시간이다. 조건별 두 회차의 합산 처리량은 320.68→565.45건/초(+76.33%), 실시간 API p95는 20.40→18.58ms였다. 처리량의 분모는 예약 시각부터 10,000번째 고유 HTTP Mock 수락까지 걸린 두 회차의 시간 합이다. 실시간 p95는 응답 후 200ms 간격으로 제출한 발송 중 개별 요청 295건과 169건에서 각각 계산했다. 회차마다 발송 전 요청 50건을 제외했다. 네 회차 중 4회에서 100건/초 초과와 실시간 p95 50ms 이하를 함께 충족했다.

| 회차 · 한도/초 | 캠페인 허가 | 한도 거절 | 한도 일시정지 / 재개 | 대상 1만 건을 초과한 최초 DB 확인 | 실시간 한도 거절 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 · 400 | 10,000 | 505 | 174 / 174 | 505 | 0 |
| 2 · 1,000 | 10,000 | 0 | 0 / 0 | 0 | 0 |
| 3 · 1,000 | 10,000 | 0 | 0 / 0 | 0 | 0 |
| 4 · 400 | 10,000 | 415 | 145 / 145 | 415 | 0 |

허가 거절은 토큰을 얻지 못한 시도 횟수다. 같은 워커가 이미 일시정지 중이면 여러 거절이 한 번의 재개를 기다린다. 카운터는 예약 직전과 두 역할의 마지막 오프셋 커밋 후에 읽었다. 조건별 2만 건에서 캠페인 거절은 920→0회, 한도 일시정지는 319→0회였다. 네 회차 발송 중 실시간 한도 거절은 0회, 두 역할의 Redis 이용 불가 응답은 0회였다. [허가 후 워커 처리](../src/main/java/dev/jinhyeon/notificationlab/worker/NotificationWorker.java) · [일시정지와 재개](../src/main/java/dev/jinhyeon/notificationlab/worker/WorkerPauseErrorHandler.java)

1,000건/초 조건의 두 회차에서 캠페인 한도 거절은 합계 0회였다. 두 회차를 합쳐 대상 하나당 워커의 공급자 호출 계측은 3.50ms, 최초 DB 확인은 0.50ms, 허가 후 선점은 0.98ms, 결과 저장은 0.91ms였다. 네 워커가 동시에 작업하므로 각 단계의 누적 시간을 예약부터 마지막 수락까지의 시간에 그대로 더할 수 없다. 두 회차 모두 대상 3,100건을 맡은 파티션 3이 가장 늦게 끝났고, 다른 세 파티션의 마지막 수락 이후 2.65~2.69초가 더 걸렸다.

발송 중 처음과 마지막 CPU 샘플을 비교하면, 공유한 4개 CPU의 합산 사용률은 한도별 45.0%와 61.0%였다. MySQL이 CPU 할당량을 소진해 실행이 제한된 주기는 400건/초에서 0/625회, 1,000건/초에서 0/355회였다.

100만 건을 20분 안에 수락하려면 평균 833.34건/초(소수 둘째 자리 올림)가 필요하다. 이번 1,000건/초 조건에서 관측한 평균은 그 속도의 67.9%였다. 이 속도를 끝까지 유지한다고 가정하면 100만 건에 약 29.5분이 걸린다. 이번 실측은 회차당 1만 건까지다. 후속 실험에서 두 워커 프로세스의 실제 파티션 배정과 처리량을 측정했다. [비교 결과](#로컬-6파티션에서-두-워커-프로세스의-컨슈머-4개와-6개-비교) 현재 캠페인 워커는 프로세스당 최대 4개 컨슈머를 허용한다. 두 조건 모두 같은 Kafka 그룹에 워커 프로세스 2개를 두고, 프로세스당 HTTP 연결 상한 4개, 공유 MySQL, 합성 키를 같게 맞추면 컨슈머 수의 효과를 비교할 수 있다. [워커 설정 범위](../src/main/java/dev/jinhyeon/notificationlab/config/WorkerProperties.java)

캠페인 40,000건 및 실시간 664건(회차별 기준 요청 50건 포함)의 고유 Mock 수락과 DB 성공이 일치했다. 대상 매핑 누락, 중복 수락, 멱등 재응답, 재시도·DLQ 레코드는 0건이었고 매회 Kafka 19개 파티션의 끝·커밋 오프셋이 일치했다. 새로 실행한 부하 JUnit은 4회 통과, 0회 실패, 스킵 0회였다. 기본 Gradle 회귀 테스트도 새로 실행해 461개가 통과했고 실패·오류 0개, 스킵 0개였다. 로컬 Docker에 남은 실험 컨테이너·전용 네트워크는 0개였다. AWS와 실제 단말은 이번 실험 범위 밖이다. [검증 JSON과 원본 SHA-256](experiments/s9-local-four-cpu-campaign-quota-400-1000-10k-2026-12-03.json)

아래 명령은 이전 로컬 시험에서 빌드한 예약 캠페인 JUnit의 `classes/`·`lib/` 디렉터리와 같은 파티션 키를 재현할 합성 캠페인 ID 파일을 입력받는다. 이 런타임에는 실험 당시 작업 트리의 워커와 순서대로 적용한 [공유 CPU 계측 패치](experiments/s9-scheduled-campaign-shared-cpuset.patch), [Redis 예산 계측 패치](experiments/s9-scheduled-campaign-four-cpu-quota.patch)가 포함됐다. 이번 네 회차에는 동일한 워커·계측 클래스와 컨테이너 이미지를 사용했다. Java 런타임은 Eclipse Adoptium 21.0.13.1이며 이미지·클래스의 해시는 검증 JSON에 보존했다.

```sh
python3 scripts/run_shared_cpu_comparison.py --compare campaign-rate --campaign-rates 400 1000 RUNTIME_DIR NEW_REPORT_DIR SYNTHETIC_CAMPAIGN_ID_FILE
```

#### 로컬 6파티션에서 두 워커 프로세스의 컨슈머 4개와 6개 비교

2026-12-03 로컬 ARM64 Docker Linux에서 워커 전용 JVM 두 개를 같은 캠페인 Kafka 그룹에 연결했다. 두 조건 모두 요청 파티션 6개, 실시간 컨슈머 3개, 캠페인 Redis 예산 1,000건/초·버스트 20, 실시간 예산 800건/초·버스트 80이었다. 매회 같은 합성 키로 대상 10,000건을 빈 DB에 미리 준비했다. 컨슈머 총수만 4→6→6→4개로 바꿨다.

| 컨슈머 · 회차 | 첫 수락 | 95% 수락 | 마지막 수락 | 수락 건/초 | 발송 중 실시간 API p95 (요청 수) | 발송 전 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4개 · 1 | 0.799초 | 40.163초 | 43.029초 | 232.40 | 49.21ms (179건) | 55.97ms |
| 6개 · 2 | 0.785초 | 40.904초 | 43.798초 | 228.32 | 100.92ms (170건) | 220.13ms |
| 6개 · 3 | 0.595초 | 34.217초 | 36.439초 | 274.43 | 58.72ms (154건) | 124.03ms |
| 4개 · 4 | 1.395초 | 39.816초 | 42.350초 | 236.13 | 63.45ms (182건) | 72.60ms |

예약 시각부터 첫 번째, 9,500번째, 10,000번째 고유 HTTP Mock 202 응답 완료까지 측정했다. 조건별 수락 속도는 20,000건을 두 회차의 마지막 수락 시간 합으로 나눴다. 실시간 API에는 직전 응답 후 200ms를 기다리고 다음 요청을 보냈다. 발송 전 50개 요청은 회차마다 새 캠페인 워커 JVM을 시작하기 전에 수집했다.

| 컨슈머 | 합산 수락 건/초 | 발송 중 API p95 | 발송 전 API p95 | 100건/초와 API 50ms 동시 충족 | 1만 건 12초 이내 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4개 | 234.25 | 56.59ms (361건) | 55.97ms (100건) | 1/2회 | 0/2회 |
| 6개 | 249.26 | 75.88ms (324건) | 143.92ms (100건) | 0/2회 | 0/2회 |

두 프로세스의 실제 완료 건수는 컨슈머 4개에서 7,400건/2,600건, 6개에서 5,300건/4,700건이었다. 요청 파티션 0번부터 5번까지의 대상 수는 1,500 / 1,900 / 1,900 / 2,100 / 1,200 / 1,400건이었다. Kafka 클라이언트 3.9.2의 Admin API에서 그룹이 안정 상태인지 확인하고 각 멤버의 실제 요청·재시도 파티션을 예약 전과 최종 커밋 후에 읽었다. 각 JVM에서 얻은 완료·공급자 호출·허가 건수를 그 JVM에 배정된 파티션의 대상 수와 대조했다. [Kafka 멤버 배정 API](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/admin/MemberDescription.html)

| 컨슈머 | 공유 4 vCPU 사용률 | 앱 cgroup CPU 대기 비율 | MySQL CPU 제한 주기 | 워커 공급자 호출/대상 | 캠페인 Redis 거절 / 일시정지 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4개 | 68.8% | 27.9% | 0/850 | 6.74ms | 0/0회 |
| 6개 | 82.8% | 42.7% | 0/802 | 13.28ms | 0/0회 |

CPU 사용률은 첫·마지막 자원 샘플 사이에 Linux CPU 0–3이 바빴던 비율이다. 앱 cgroup CPU 대기는 같은 구간에 그 그룹 안의 실행 가능한 태스크 중 하나 이상이 CPU를 기다린 시간 비율이다. 이 그룹에는 실시간 앱·HTTP Mock·단일 캠페인 Relay를 실행하는 조정 JVM과 두 캠페인 워커 JVM이 들어 있다. MySQL은 2코어·2GiB, Kafka는 1코어·1GiB로 제한했다. 워커별 HTTP 연결·Redis 연결·DB 풀 상한은 각각 4개, 큐 용량은 0, JVM 최대 힙은 320MiB였다. Mock 응답 지연은 1ms, 커밋은 선점·결과 모두 최대 5건이었다. 공급자 호출 시간에는 HTTP 왕복과 워커가 호출 도중 CPU를 기다린 시간도 들어간다.

6개에서 파티션 배정은 고르게 바뀌었고 실측 합산 처리량은 6.41% 높았다. 정순 비교에서는 232.40→228.32건/초, 역순으로 실행한 회차에서는 6개가 274.43건/초, 4개가 236.13건/초였다. 두 6개 회차 모두 실시간 API p95가 50ms를 넘었다. 공유 CPU 사용률과 워커의 공급자 호출 시간이 함께 늘었지만, 캠페인 워커가 뜨기 전에 잰 실시간 API p95도 조건별로 55.97ms와 143.92ms로 달랐다. 컨슈머 수가 실시간 지연에 미친 영향을 분리하려면 예열을 끝낸 같은 시점의 기준선이 필요하다. 직전 565.45건/초 실험에서는 실시간·캠페인·Mock이 한 JVM을 공유했고 요청 파티션도 4개여서 이번 두 조건의 기준값과 직접 비교하기 어렵다. 후속 실험에서 두 워커를 예열하고 HTTP 연결 풀과 Mock의 수락 구간을 실측했다. [진단 결과](#예열한-두-워커에서-http-연결과-mock-수락-시간)

네 회차 합계 캠페인 40,000건 및 실시간 885건의 DB 성공과 고유 Mock 수락이 일치했다. 대상 매핑 누락·중복 수락·멱등 재응답·재시도 및 DLQ 레코드는 모두 0건이었다. 회차마다 두 JVM의 PID가 서로 다르고 조정 JVM과도 다른지 확인했고, Kafka 21개 파티션의 끝·커밋 오프셋이 일치했다. 100만 건을 20분 안에 수락할 때 필요한 속도는 833.34건/초다. 이번 측정 규모는 회차당 1만 건이며 실제 기기 수신은 측정 범위 밖이다.

실험 후 두 워커가 정상 종료했고 실험용 Docker 컨테이너·네트워크가 0개였다. 별도 부하 JUnit 네 회차 모두 성공, 실패·스킵 0회였다. 기본 `./gradlew --offline --console=plain test`는 `UP-TO-DATE`로 직전 회귀 461개 통과 결과를 재사용했다. [검증 JSON](experiments/s9-local-six-partition-two-worker-processes-10k-2026-12-03.json)

재현에는 직전 4 vCPU 캠페인 한도 실험의 테스트 소스와 `classes/`·`lib/` 런타임 사본이 필요하다. 그 소스 사본에 [두 프로세스용 패치](experiments/s9-scheduled-campaign-two-processes.patch)를 적용하고, 변경된 `CampaignDeliveryPilotTest.java`와 [워커 JVM 실행기](../scripts/experiments/CampaignWorkerProcesses.java)를 JDK 21로 함께 컴파일한다. 네 회차에는 같은 121개 의존 JAR 및 같은 앱·계측 클래스를 사용했다. 검증 JSON에 클래스·JAR 묶음의 SHA-256과 회차별 원본 보고서의 SHA-256을 담았다. [Docker 비교 실행기](../scripts/run_shared_cpu_comparison.py) · [DB·Mock·Kafka 결과 대조](../scripts/experiments/summarize_campaign_processes.py)

```sh
javac --release 21 -proc:none -cp "$RUNTIME/classes:$RUNTIME/lib/*" -d "$RUNTIME/classes" \
  "$PILOT_SOURCE" scripts/experiments/CampaignWorkerProcesses.java
python3 scripts/run_shared_cpu_comparison.py --compare campaign-processes "$RUNTIME" "$REPORT_DIR" "$SYNTHETIC_ID_FILE"
python3 scripts/experiments/summarize_campaign_processes.py "$REPORT_DIR" "$SUMMARY_JSON" --runtime "$RUNTIME"
```

## 예열한 두 워커에서 HTTP 연결과 Mock 수락 시간

2026-12-03 로컬 Linux의 동일한 4 vCPU를 앱·MySQL·Kafka·Redis가 공유했다. 캠페인 워커는 별도 JVM 두 개에 컨슈머를 2개씩 배치했다. 요청 파티션 6개, 기본 키 해시, 캠페인 허가 1,000건/초, 워커 JVM당 HTTP 연결 상한 4개, MySQL 상한 2 vCPU를 고정했다. 실시간 API, 실시간 워커, 캠페인 Relay와 HTTP Mock은 조정용 JVM 하나에서 실행했다. 회차마다 새 컨테이너·DB·Kafka 토픽·Mock 파일을 만들었다.

1. 본 실험 1만 건을 예약하고 네 컨슈머의 파티션 배정이 안정된 뒤, 다른 캠페인 ID로 2,400건을 발송했다. DB의 대상·작업·첫 시도, 고유 Mock 수락, 요청 레코드 24개의 오프셋을 대조했다. Kafka에서 읽은 대상과 파티션 배정을 대조한 컨슈머별 예열 건수는 1·2회 각각 1,000, 900, 100, 400건 / 1,000, 900, 100, 400건이었다. 각 JVM의 실제 완료 건수와도 일치했다.
2. 예열 완료 뒤 실시간 API 기준 요청을 50건씩 보냈다. 기준 측정 완료에서 본 캠페인 예약 시각까지는 100.0초 / 98.4초였다. 워커 프로세스와 그룹 배정은 본 캠페인 종료까지 유지됐다. 예약 시각에 풀의 기존 TCP 연결이 모두 살아 있었는지는 계측하지 않았다.
3. 예약 시각부터 Mock에서 고유 202 응답을 처리한 시각까지 재고, 발송 중에는 실시간 알림 접수 API를 약 200ms 간격으로 호출했다. 처리량은 본 실험 건수 ÷ 마지막 수락까지 걸린 시간이다. 실시간 API 지연은 클라이언트가 접수 응답을 받는 데 걸린 시간이다.

| 회차 | 첫 수락 | 95% 수락 | 마지막 수락 | 건/초 | 기준 API p95 | 발송 중 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.182초 | 19.595초 | 21.551초 | 464.01 | 28.16ms | 20.25ms (103건) |
| 2 | 0.198초 | 18.985초 | 20.870초 | 479.15 | 18.25ms | 19.16ms (100건) |

두 회차를 합치면 471.46건/초였다. 실시간 API는 기준 100건의 p95가 25.79ms, 발송 중 203건의 p95가 19.77ms였다. 100건/초 초과와 발송 중 API p95 50ms 이하를 함께 충족한 회차는 2/2회였다. 100만 건을 20분 안에 수락하려면 평균 833.33건/초 이상이 필요하다. 1만 건이 이에 해당하는 12초 안에 끝난 회차는 0/2회였다.

### 캠페인 한 건의 HTTP 경로

모든 구간에 본 실험 건당 하나씩, 회차별 10,000개 표본이 있다. 평균은 20,000개 표본을 합산했고, p95는 각 회차 안에서 두 워커의 원 표본을 모아 계산했다. 클라이언트와 서버는 각자의 단조 시계로 측정했다. 아래 전체 시간과 내부 구간은 서로 겹친다.

| 구간 | 합산 평균(ms) | 1회 p95(ms) | 2회 p95(ms) |
| --- | ---: | ---: | ---: |
| 워커 HTTP 호출 전체 | 3.260 | 7.267 | 7.088 |
| 연결 풀 획득 | 0.016 | 0.041 | 0.041 |
| HTTP 실행 시작부터 응답 헤더까지 | 3.142 | 6.945 | 6.773 |
| 헤더 이후 응답 본문 처리·연결 반환 | 0.085 | 0.253 | 0.235 |
| Mock 서블릿 처리 전체 | 2.773 | 5.803 | 5.721 |
| Mock 수락 잠금 진입 대기 | 0.416 | 1.970 | 2.023 |
| Mock 수락 잠금 보유 | 1.010 | 2.505 | 2.385 |
| 기존 멱등 키 조회 | 0.029 | 0.076 | 0.076 |
| 멱등 기록 INSERT·자동 커밋 | 0.214 | 0.446 | 0.442 |
| 파일 CHECKPOINT SYNC | 0.761 | 1.901 | 1.807 |
| 설정 1ms 응답 지연의 실측 | 1.154 | 1.393 | 1.281 |

Apache HttpClient 5.5.2에서 `lease()`를 호출해 `LeaseRequest.get()`이 엔드포인트를 반환할 때까지를 풀 획득으로 측정했다. TCP 연결과 요청·응답 처리는 이후에 진행될 수 있다. 서버에서는 `MockPushEndpoint.begin`의 모니터 진입 대기와 보유 시간을 나누고, 보유 중 수행하는 기존 키 조회·INSERT·`CHECKPOINT SYNC`를 따로 쟀다. 파일 H2 2.3.232의 `WRITE_DELAY=0`과 건별 동기화를 유지했다. 설정된 1ms 응답 지연은 잠금 해제 후 적용된다. [Apache HttpClient 5.5.2의 연결 관리자](https://hc.apache.org/components/httpcomponents-client-5.5.x/5.5.2/httpclient5/apidocs/org/apache/hc/client5/http/io/HttpClientConnectionManager.html) · [H2의 CHECKPOINT SYNC](https://h2database.com/html/commands.html#checkpoint_sync)

풀 획득은 HTTP 호출 전체 평균의 0.48%였다. Mock 잠금을 보유한 평균 1.010ms 중 파일 동기화가 0.761ms였고, 잠금 밖의 응답 지연은 평균 1.154ms였다. 두 회차 모두 워커 A가 7,400건, B가 2,600건을 처리했다. B의 마지막 수락 이후 A에서만 수락이 이어진 시간은 11.17초와 10.79초였다. 6개 요청 파티션을 네 컨슈머가 각각 2·2·1·1개씩 맡은 결과와 일치한다. 균등 옵션은 묶음을 파티션 사이에 분산하므로 컨슈머별 작업량과 마지막 수락 시각을 함께 확인해야 한다. 발송 표본 구간의 공유 4 vCPU 사용률은 54.2% / 54.5%였다. 계측을 끈 대조군과 동시 비교하지 않아 계측 오버헤드나 예열 자체의 속도 개선 폭은 추정하지 않았다. 후속 실험에서 같은 예열 조건으로 두 배정 방식의 워커별 마지막 수락과 실시간 API를 비교했다. [실험 결과](#예열-후-6개-파티션에서-캠페인-묶음-배정-비교)

### 정합성과 재현

본 실험 20,000건, 예열 4,800건, 실시간 303건의 DB 성공·고유 HTTP 수락·저장된 멱등 기록 수를 대조했다. 예상 대상 누락, 중복 수락, 멱등 재응답은 각각 0건이었다. 전체 시도 행 수와 첫 시도 성공을 검증했다. 회차마다 캠페인·실시간 21개 파티션의 최종 lag는 0이고 retry·DLQ 레코드도 0개였다. 사용한 공급자는 로컬 HTTP Mock이다.

첫 예비 실행은 발송 후 검증기에서 실패했다. 본 캠페인 파티션을 검증할 때 토픽 처음부터 읽은 예열 레코드에 본 캠페인의 ID를 기대한 것이 원인이었다. 예열 ID와 본 캠페인 ID를 구분하고 파티션 오프셋 연속성은 두 집단에 걸쳐 검사하도록 고쳤다. 실패한 실행의 수치는 합산에서 제외했다. 수정 후 별도 JUnit 파일럿이 두 회차에서 각각 1개 통과했고 실패·건너뜀은 0개였다. 기본 `./gradlew --offline --console=plain test`는 `UP-TO-DATE`였고 기존 XML에는 461개 통과, 실패·오류·건너뜀 0개가 기록돼 있다.

직전 [두 워커 프로세스 실험](#로컬-6파티션에서-두-워커-프로세스의-컨슈머-4개와-6개-비교)의 실험 소스·런타임 사본에 [HTTP 계측 패치](experiments/s9-scheduled-campaign-warm-http.patch)를 적용한다. 수정한 파일 4개와 계측 클래스 두 개를 같은 Java 21 클래스 경로로 컴파일한다. 두 워커에서 보내는 원 표본은 로컬 제어 소켓으로만 합산했다. 공유용 JSON에는 구간별 통계, 실험 설정과 원 보고서 체크섬을 남겼다. [수치와 검증 결과](experiments/s9-local-warm-worker-http-timing-10k-2026-12-03.json)

```sh
javac --release 21 -proc:none -cp "$RUNTIME/classes:$RUNTIME/lib/*" -d "$RUNTIME/classes" \
  "$PILOT_SOURCE" "$HTTP_PROVIDER_SOURCE" "$MOCK_ENDPOINT_SOURCE" "$MOCK_STORE_SOURCE" \
  scripts/experiments/WarmHttpTimings.java scripts/experiments/TimedLeaseManager.java
python3 scripts/run_shared_cpu_comparison.py "$RUNTIME" "$REPORT_DIR" "$SYNTHETIC_ID_FILE" --compare warm-http
python3 scripts/experiments/summarize_warm_http.py "$REPORT_DIR" "$RUNTIME" "$SUMMARY_JSON"
```

## 예열 후 6개 파티션에서 캠페인 묶음 배정 비교

2026-12-03 로컬 Linux에서 기본 키 해시와 기존 `app.async.relay.campaign-chunk-round-robin` 옵션을 기본 → 균등 → 균등 → 기본 순서로 비교했다. 회차당 미리 준비한 합성 알림 10,000건을 100건씩 묶어 발행했다. 앱·MySQL·Kafka·Redis가 CPU 0–3을 공유했고 MySQL 상한은 2 vCPU였다. 캠페인 요청 파티션 6개, 워커 JVM 2개, JVM당 컨슈머 2개, 캠페인 허가 1,000건/초, `campaign-flexible`, 선점·성공 결과 커밋 최대 5건을 고정했다. 실시간 API·실시간 워커·캠페인 Relay·HTTP Mock은 같은 조정 JVM에서 실행했다.

각 회차는 비어 있는 DB·토픽·Mock 파일로 시작했다. 두 배정 방식에서 예열용 묶음이 파티션마다 정확히 4개씩 들어가는 합성 캠페인을 미리 골랐다. 본 실험은 직전 실험과 같은 별도 캠페인 키를 썼다. 워커가 예열 2,400건 처리를 완료한 뒤 실시간 API 기준 요청 50건을 보냈다. 실제 Kafka 레코드를 읽어 네 컨슈머의 예열 건수가 매회 800·800·400·400건인지 대조했다. 본 실험 도중에는 약 200ms 간격으로 실시간 API를 호출했다.

| 회차 | 배정 | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 건/초 | 두 워커의 마지막 수락 차이(초) | 기준 API p95(ms) | 발송 중 API p95(ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 기본 키 해시 | 0.250 | 22.154 | 24.463 | 408.79 | 13.924 | 28.39 | 25.27 (114건) |
| 2 | 균등 배정 | 0.222 | 20.062 | 21.270 | 470.14 | 9.401 | 34.60 | 20.07 (100건) |
| 3 | 균등 배정 | 0.217 | 18.960 | 20.116 | 497.11 | 8.532 | 41.97 | 27.90 (95건) |
| 4 | 기본 키 해시 | 0.174 | 20.891 | 23.080 | 433.28 | 12.357 | 22.65 | 18.01 (110건) |

수락 시간은 예약 시각부터 고유 HTTP Mock 202 응답 처리까지다. 워커 간 차이는 각 JVM이 맡은 파티션에서 관측한 마지막 수락 시각의 차이다. 처리량은 조건별 20,000건을 두 회차의 마지막 수락 시간 합으로 나눴고, 실시간 API p95는 조건별 개별 요청을 모아 계산했다.

| 배정 | 대상 수, 파티션 0–5 | 대상 수, 컨슈머 A0·A1·B0·B1 | 대상 수, 워커 A·B |
| --- | --- | --- | --- |
| 기본 키 해시 | 1,500 / 1,900 / 1,900 / 2,100 / 1,200 / 1,400 | 3,400 / 4,000 / 1,200 / 1,400 | 7,400 / 2,600 |
| 균등 배정 | 1,700 / 1,700 / 1,700 / 1,700 / 1,600 / 1,600 | 3,400 / 3,400 / 1,600 / 1,600 | 6,800 / 3,200 |

배정은 네 회차 모두 A0가 파티션 0·1, A1이 2·3, B0가 4, B1이 5를 맡았다. 기본 모드는 이벤트 키 해시로 파티션을 고른다. 균등 옵션에서는 Relay가 0부터 센 묶음 순번을 요청 파티션 수로 나눈 나머지를 명시한다. 두 방식 모두 이벤트 키를 유지한다. 실제 Relay의 설정값을 확인하고 Kafka에 저장된 본 실험 묶음 100개와 예열 묶음 24개의 키·파티션을 회차마다 검증했다. [OutboxRelay](../src/main/java/dev/jinhyeon/notificationlab/outbox/OutboxRelay.java) · [Apache Kafka 3.9 프로듀서의 키 기반 파티션 선택](https://kafka.apache.org/39/configuration/producer-configs/#producerconfigs_partitioner.class)

균등 배정에서 합산 처리량은 420.68→483.25건/초(+14.87%), 마지막 수락까지 걸린 평균 시간은 23.771→20.693초, 워커 간 시간 차이는 13.140→8.967초였다. 실시간 API p95는 발송 중 22.42ms(224건)와 25.82ms(195건), 기준 구간은 24.90ms와 34.60ms였다. 초당 100건 초과와 발송 중 API p95 50ms 이하를 함께 충족한 회차는 기본 2/2회, 균등 2/2회였다.

균등 배정의 처리량 증가는 앞의 두 회차(1→2)에서 +15.01%, 뒤의 두 회차(4와 3을 비교)에서 +14.73%였다. 요청 컨슈머 네 개가 파티션을 2·2·1·1개씩 맡으므로 파티션별 묶음 수를 맞춘 뒤에도 두 워커의 처리 건수는 6,800건과 3,200건으로 갈렸다. 두 실행 순서에서 마지막 수락이 모두 빨라졌다. 발송 중 API p95의 균등−기본 차이는 앞 비교에서 −5.20ms, 뒤 비교에서 +9.89ms였다. 조건당 두 회차의 자료로는 실시간 지연 변화의 방향을 확정하기 어렵다. 평균 833.33건/초가 필요한 100만 건·20분의 속도에 해당하는 1만 건·12초를 충족한 회차는 0/4회였다. 후속 실험에서 컨슈머별 예열을 맞추고 요청 파티션 6개와 4개를 비교했다. [실험 결과](#균등-배정에서-요청-파티션-6개와-4개-비교)

본 캠페인 40,000건·예열 9,600건·실시간 619건의 대상 또는 요청 ID를 DB 성공·첫 시도·고유 Mock 수락과 대조했다. 누락, 중복 수락, 멱등 재응답, 재시도·DLQ 레코드는 각각 0건이었다. 매회 21개 파티션의 최종 lag가 0이었고 전체 시도 행 수가 기대 건수와 일치했다. 새 부하 파일럿 4회 모두 통과했고 실패·건너뜀은 0회였다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML 기준 461개 통과, 실패·오류·건너뜀 0개였다.

[이전 예열 실험](#예열한-두-워커에서-http-연결과-mock-수락-시간)의 소스·런타임 사본에 [배정 검증 패치](experiments/s9-scheduled-campaign-warm-routing.patch)를 적용해 파일럿만 컴파일했다. 두 조건의 앱·의존성·계측 바이너리가 같다. [배정별 수치와 런타임·원 보고서 체크섬](experiments/s9-local-warm-campaign-routing-10k-2026-12-03.json)

```sh
javac --release 21 -proc:none -cp "$RUNTIME/classes:$RUNTIME/lib/*" -d "$RUNTIME/classes" "$PILOT_SOURCE"
python3 scripts/run_shared_cpu_comparison.py "$RUNTIME" "$REPORT_DIR" "$SYNTHETIC_ID_FILE" --compare warm-routing
python3 scripts/experiments/summarize_warm_routing.py "$REPORT_DIR" "$RUNTIME" "$SUMMARY_JSON"
```

## 균등 배정에서 요청 파티션 6개와 4개 비교

2026-12-03 로컬 Docker Linux에서 워커 JVM 두 개와 컨슈머 네 개를 고정하고 캠페인 요청 토픽을 회차마다 6·4·4·6개 파티션으로 새로 만들었다. 같은 합성 캠페인 10,000건을 미리 준비했고, 예약 시각부터 HTTP Mock이 고유 알림을 수락하기까지 측정했다. 앱·MySQL·Kafka·Redis는 CPU 0–3을 공유했고 MySQL 상한은 2 vCPU였다. `campaign-flexible`, 캠페인 허가 1,000건/초, 100건 묶음, 묶음 순번 기반 균등 배정, 선점·성공 결과 커밋 최대 5건을 고정했다.

예열 때는 실제 Kafka 파티션 소유권을 확인하고 네 컨슈머가 각각 같은 순번의 600건을 받도록 합성 키 24개만 지정한 파티션으로 보냈다. DB 완료·고유 HTTP 수락·오프셋을 확인한 뒤 이 매핑을 해제하고 실시간 기준 요청 50건을 보냈다. 본 캠페인의 묶음 배정은 서비스 Relay가 수행했다. 통과 회차에서는 묶음 100개의 키·순번·실제 파티션, 대상별 첫 시도, 워커별 완료 카운터를 대조했다. [예열용 인터셉터](../scripts/experiments/CampaignWarmupPartitions.java) · [Kafka 3.9.2 ProducerInterceptor](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/producer/ProducerInterceptor.html)

| 회차 | 요청 파티션 | 정합성 검증 | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 건/초 | 워커별 마지막 수락 차이(초) | 발송 중 실시간 API p95(ms) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 6 | 실패 | — | — | — | — | — | 90.17 (225건) |
| 2 | 4 | 통과 | 0.240 | 16.098 | 16.793 | 595.50 | 0.113 | 17.69 (79건) |
| 3 | 4 | 통과 | 0.202 | 16.016 | 16.665 | 600.04 | 0.008 | 26.03 (78건) |
| 4 | 6 | 통과 | 0.212 | 20.910 | 21.902 | 456.59 | 7.723 | 25.76 (102건) |

처리량은 10,000건을 마지막 고유 수락까지 걸린 시간으로 나눈 값이다. 실시간 API는 직전 응답 후 약 200ms 간격으로 호출했다. 실패 회차에서 고유 수락 시각 대조를 마치기 전에 검증이 멈춘 항목은 빈칸으로 표시했다. 그 회차도 발송 중 실시간 요청 구간이 끝났다면 클라이언트의 개별 응답 시간에서 p95를 복원했다.

4파티션 두 회차의 합산 처리량은 597.76건/초, 발송 중 실시간 API p95는 20.83ms였다. 6파티션은 한 회차가 Kafka 레코드 수 검증에서 멈춰 두 회차의 합산 처리량을 확정할 수 없었다. 6파티션 첫 회차는 워커 성공 카운터가 10,000건에 도달했고 실시간 요청 225건의 p95는 90.17ms였다. 캠페인 요청·재시도·DLQ의 최종 레코드 수 합계는 예상 124개(예열 24묶음과 본 캠페인 100묶음)에 비해 127개였다. 추가 레코드 3개가 어느 토픽에 기록됐는지, 해당 알림이 고유하게 수락됐는지는 이 회차의 보고서에서 확인할 수 없다. 6파티션에서 끝까지 대조한 회차는 456.59건/초였다. 통과한 역순 한 쌍에서 4파티션은 31.42% 빨랐고 두 워커의 마지막 수락 차이는 7.723초에서 0.008초로 줄었다. 네 회차의 발송 중 API 요청을 조건별로 합치면 6파티션 p95는 77.85ms(327건), 4파티션은 20.83ms(157건)였다. 4파티션은 두 회차 모두 100건/초와 실시간 API p95 50ms 기준을 충족했다. 100만 건을 20분 안에 수락하는 데 필요한 평균 833.33건/초에는 미치지 못했다.

| 통과 회차 | 파티션 | 워커 A / B 대상 수 | 공유 4 CPU 사용률 | 워커 처리 평균(ms/건) | 그중 공급자 호출 평균(ms/건) | 발송 중 실시간 API JDBC 커밋 p95(ms) |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| 2 | 4 | 5,000 / 5,000 | 69.2% | 6.53 | 3.69 | 6.49 |
| 3 | 4 | 5,000 / 5,000 | 67.7% | 6.52 | 3.70 | 5.98 |
| 4 | 6 | 6,800 / 3,200 | 62.4% | 7.09 | 3.88 | 7.09 |

통과한 3회에서는 본 캠페인 30,000건·예열 7,200건·실시간 409건의 DB 결과와 고유 Mock 수락이 일치했다. 이 회차들의 누락·중복 수락·멱등 재응답·재시도·DLQ는 0건이고 최종 Kafka lag도 0이었다. 기본 Gradle 검증과 별도로 새로 실행한 네 부하 파일럿은 3회 통과, 1회 실패였다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML에서 461개 통과, 실패·오류·건너뜀 0개를 확인했다. 후속 실험에서 수락 후 응답이 지연된 한 건의 재처리를 대조했다. [실험 결과](#6파티션에서-수락-후-응답-지연-한-건의-재시도-대조)

### 첫 시도의 내부 실패 두 건

계측을 보완하기 전 첫 두 회차의 처리량은 6·4파티션에서 각각 373.46·294.70건/초였다. 세 번째 4파티션 회차에서 DB 성공 카운터가 9,998건에서 멈췄다. 나머지 두 합성 ID 모두 MySQL 시도 이력에 `INTERNAL_PROVIDER_ERROR`가 있었고, Mock H2 파일 사본에는 해당 ID의 수락 기록이 있었다. JUnit 10분 제한에 도달해 이 시도의 네 번째 회차는 시작하지 않았다. 위 표에는 계측 보완 후 처음부터 실행한 네 회차를 모두 포함했다. [초기 회차별 기록과 원 보고서 체크섬](experiments/s9-local-warm-partitions-early-stop-2026-12-03.json)

응답 헤더가 오지 않는 루프백 요청을 만들자 기존 실험 계측의 `finally`에서 `Invalid sample for CLIENT_TO_HEADERS` 예외가 발생했다. 당시 두 요청의 상세 예외 위치는 로그에 남지 않았다. 계측기를 보완해 누락 지점의 카운터를 올리고 불완전한 시간 표본을 통째로 제외했다. 같은 지연에서 계측을 켠 호출과 끈 호출 모두 공급자의 `RETRYABLE_FAILURE / HTTP_UNKNOWN_TIMEOUT` 결과를 보존했다. 성능 검증은 누락 표본이 하나라도 있으면 실패한다. [계측 코드](../scripts/experiments/WarmHttpTimings.java) · [지연 회귀 검사](../scripts/experiments/WarmHttpTimeoutCheck.java)

[직전 묶음 배정 실험](#예열-후-6개-파티션에서-캠페인-묶음-배정-비교)의 테스트 소스·런타임 사본에 [파티션 비교용 패치](experiments/s9-scheduled-campaign-warm-partitions.patch)를 적용하고 아래 파일을 컴파일한다. 네 회차의 앱·Mock·의존성 바이너리는 같았다. 실행기는 각 JUnit 실패를 기록하고 나머지 독립 회차를 수행한 뒤 실패 종료한다. 아래 집계기는 실패 회차를 포함한 보고서를 만든다. [검증 수치와 원 보고서 체크섬](experiments/s9-local-warm-campaign-partitions-10k-2026-12-03.json)

```sh
javac --release 21 -proc:none -cp "$RUNTIME/classes:$RUNTIME/lib/*" -d "$RUNTIME/classes" \
  "$PILOT_SOURCE" scripts/experiments/CampaignWorkerProcesses.java scripts/experiments/CampaignWarmupPartitions.java \
  scripts/experiments/WarmHttpTimings.java scripts/experiments/WarmHttpTimeoutCheck.java
java -cp "$RUNTIME/classes:$RUNTIME/lib/*" dev.jinhyeon.notificationlab.experiments.WarmHttpTimeoutCheck
python3 scripts/run_shared_cpu_comparison.py "$RUNTIME" "$REPORT_DIR" "$SYNTHETIC_ID_FILE" --compare warm-partitions
python3 scripts/experiments/summarize_warm_routing.py "$REPORT_DIR" "$RUNTIME" "$SUMMARY_JSON" --compare-partitions
```

## 6파티션에서 수락 후 응답 지연 한 건의 재시도 대조

2026-12-03 로컬 Docker Linux에서 직전 6파티션 실험의 앱·Mock·의존성을 사용했다. 앱, MySQL, Kafka, Redis가 4 vCPU를 공유했고 MySQL 상한은 2 vCPU였다. 워커 JVM 2개와 JVM당 컨슈머 2개, 요청 파티션 6개, 순번 기반 균등 배정, 캠페인 분리 한도 1,000건/초와 `campaign-flexible`을 유지했다. 각 컨슈머가 600건씩 예열한 뒤 합성 캠페인 10,000건을 발송했다.

Mock이 캠페인 대상 순번 1의 멱등 기록을 저장하고 첫 202 응답에 수락 ID를 넣은 시점에 응답 쓰기를 2,000ms 지연했다. 두 번째 응답은 즉시 반환할 수 있게 했다. 실제 두 워커의 HTTP 응답 대기는 1,000ms, 전체 호출 제한은 3,000ms였다. 이 지연은 실험용 Spring MVC `ResponseBodyAdvice`에서 첫 응답 한 건에만 적용했다. [실험 코드](../scripts/experiments/DelayedCampaignResponse.java) · [Spring Framework 6.2.19 응답 처리 시점](https://docs.spring.io/spring-framework/docs/6.2.19/javadoc-api/org/springframework/web/servlet/mvc/method/annotation/ResponseBodyAdvice.html)

| 관측 위치 | 실제 결과 |
| --- | --- |
| MySQL 시도 이력 | 대상 1은 첫 시도 `RETRYABLE_FAILURE / HTTP_UNKNOWN_TIMEOUT`, 두 번째 시도 `PROVIDER_ACCEPTED`. 나머지 9,999건은 모두 첫 시도 성공 |
| Outbox와 Kafka | 재시도 세대 1의 최초 예정 시각을 `PENDING`에서 관측했다. 이 시각을 기준으로 Outbox 발행 완료는 +80.55ms, 두 번째 시도 시작은 +9878.44ms였다. Kafka 재시도 토픽 파티션 1, 오프셋 0의 키·알림·작업·이벤트 ID가 MySQL 기록과 일치했다. |
| HTTP Mock·H2 | 대상 알림에 발행한 응답은 2개, H2의 고유 수락 행은 1개였다. 첫 응답·멱등 재응답·H2 행·최종 MySQL의 공급자 수락 ID가 일치했다. |
| 전체 대조 | 캠페인 10,000건·예열 2,400건·실시간 129건이 모두 DB 성공이었다. HTTP 호출 12,530회, 고유 수락 12,529건, 멱등 재응답 1회, DB 시도 12,530회였다. |

| 토픽 | 예열 후 끝 오프셋 합 | 최종 끝 오프셋 합 | 최종 소비 지연 |
| --- | ---: | ---: | ---: |
| 캠페인 요청 (6파티션) | 24 | 124 | 0 |
| 캠페인 재시도 (3파티션) | 0 | 1 | 0 |
| 캠페인 DLQ (3파티션) | 0 | 0 | 0 |

실시간 요청 토픽에는 129개, 실시간 재시도·DLQ에는 0개가 기록됐다. 두 소비자 그룹에서 총 21개 파티션의 끝 오프셋과 커밋 오프셋을 대조했다. 캠페인 세 토픽의 합 125개 중 124개는 알림 100건씩 묶은 예열·본 요청이고, 추가 1개가 재시도였다. [앞선 회차](#균등-배정에서-요청-파티션-6개와-4개-비교)의 127개는 토픽별 원본이 남지 않아 초과분 3개의 원인을 소급 확정할 수 없다. 응답 지연을 주입하지 않은 후속 회차를 완료했다. [대조 결과](#지연-주입-없이-6파티션의-캠페인-레코드-대조)

최종 정합성 검증 전에 토픽별 오프셋, 재시도 레코드와 Outbox의 대조, MySQL 시도 이력, Mock 카운터와 H2 행 조회를 `retry-evidence.json`에 원자적으로 저장했다. 각 관측 소스의 오류도 기록한다. 검증용 사본에서 수락 행 수, 재응답, 시도 결과, 오프셋 등 10가지를 하나씩 바꿨을 때 검증기가 10회 모두 거부했다. 새 부하 파일럿 1회 통과, 실패·건너뜀 0회. 기본 Gradle 테스트는 UP-TO-DATE였고 기존 XML 461건은 실패·건너뜀 0건이었다. [검증 결과와 원 보고서 체크섬](experiments/s9-local-campaign-single-response-retry-2026-12-03.json)

첫 실행도 대상의 DB 시도 2회, Kafka 재시도 1개, 고유 Mock 수락 1건과 재응답 1회를 기록했다. JUnit은 통과했지만 후처리에서 발행 후의 `outbox_event.available_at`을 최초 예정 시각과 동일하게 취급한 검사가 실패했다. Relay가 선점 시 이 열을 30초 뒤 임대 만료 시각으로 갱신하는 것을 확인했다. 위 표의 재실행에서는 이벤트가 `PENDING`일 때 `delivery_task.next_attempt_at`과 같은 최초 시각을 읽고 발행·재시도 시각과 대조했다. 첫 실행의 독립 증거 파일 SHA-256은 `7fc789da1b7c6191de06387fb8ce78bdccdb29bc1e3a562c99c0258cb16b2ba0`이다.

직전 실험용 테스트 소스와 런타임 사본에 [응답 지연 진단 패치](experiments/s9-scheduled-campaign-single-response-retry.patch)를 적용하고 아래 명령으로 실행한다. 포트를 공개하지 않는 로컬 컨테이너에서 합성 데이터만 사용한다. [증거 수집](../scripts/experiments/CampaignRetryEvidence.java) · [대조 코드](../scripts/experiments/verify_campaign_response_retry.py)

```sh
javac --release 21 -proc:none -cp "$RUNTIME/classes:$RUNTIME/lib/*" -d "$RUNTIME/classes" \
  "$PILOT_SOURCE" scripts/experiments/CampaignRetryEvidence.java scripts/experiments/DelayedCampaignResponse.java
python3 -B scripts/run_shared_cpu_comparison.py "$RUNTIME" "$REPORT_DIR" "$SYNTHETIC_ID_FILE" --compare response-retry
```

## 지연 주입 없이 6파티션의 캠페인 레코드 대조

2026-12-03 로컬 Docker Linux에서 합성 캠페인 10,000건을 예약 시각 전 준비했다. 직전 응답 지연 실험과 같은 앱·Mock·의존 JAR, 공유 4 vCPU(0–3), MySQL 2 vCPU 상한, 캠페인 요청 6파티션, 워커 JVM 2개와 JVM당 컨슈머 2개를 사용했다. 캠페인 프로필은 `campaign-flexible`, 한도는 1,000건/초, 요청 묶음은 100건, 묶음 배정은 순번 기반 균등 배정이었다. 예열은 컨슈머당 600건이었다. Mock의 성공 모드와 기본 처리 지연 1ms를 유지했고, 실제 등록된 응답 지연 실험용 컴포넌트는 0개였다.

| 본 캠페인 1만 건 | 실측 |
| --- | ---: |
| 예약 시각 → 첫 고유 HTTP Mock 수락 | 0.176초 |
| 예약 시각 → 9,500번째 수락 | 17.529초 |
| 예약 시각 → 마지막 수락 | 18.425초 |
| 평균 수락 속도 | 542.74건/초 |
| 발송 중 실시간 API p95 | 19.13ms (88건) |

수락 시각은 Mock의 HTTP 202 처리가 끝난 시점에 합성 알림 순번별로 처음 관측한 값이다. 처리량은 10,000건을 마지막 수락까지 걸린 시간으로 나눴다. 실시간 요청은 기준 구간 50건과 발송 중 88건이었다. p95는 발송 중 요청의 클라이언트 시간을 정렬한 뒤 95% 위치에서 구했다.

| 대조 항목 | 결과 |
| --- | --- |
| 캠페인 Kafka 요청 | 124개. 예열 24묶음, 본 발송 100묶음 |
| 실시간 Kafka 요청 | 138개 |
| 캠페인·실시간 재시도 및 DLQ | 네 토픽 모두 0개 |
| Kafka ↔ Outbox | 262개 전체의 키·이벤트 ID·내용·대상 토픽이 발행된 Outbox와 일치. 동일 이벤트 ID의 재발행 0개. 총 21개 파티션의 끝·커밋 오프셋 일치 |
| MySQL ↔ HTTP Mock | 캠페인 10,000건·예열 2,400건·실시간 138건에서 알림 ID별로 최종 공급자 수락 ID가 H2 기록과 일치. DB 시도 12,538회, Mock 호출 12,538회, 고유 수락 12,538건, 멱등 재응답 0회 |
| 캠페인 워커별 본 발송 완료 | JVM A는 요청 파티션 0–3에서 6,800건, JVM B는 4–5에서 3,200건. 예열 완료는 각각 1,200건 |

[앞선 6파티션 실패 회차](#균등-배정에서-요청-파티션-6개와-4개-비교)의 초과 레코드 3개는 이번 1회에서 재현되지 않았다. 당시의 토픽별 원본이 없어 원인은 미확정이다. 이번 속도는 100건/초를 넘었고 실시간 p95는 50ms 이하였다. 100만 건을 20분 안에 수락하는 데 필요한 평균 833.34건/초에는 미달했다. 같은 조건의 4파티션 회차에서 워커별 완료량과 지연을 비교했다. [비교 결과](#요청-4파티션과-6파티션의-워커별-완료량과-수락-시간)

### 검증 및 재실행

관측기는 워커의 처리가 끝난 뒤 `KafkaConsumer.assign`으로 여섯 토픽을 직접 읽었다. 두 워커 그룹의 오프셋은 별도로 조회했다. 재시도 이벤트가 있으면 합성 대상 순번과 세대를 기준으로 시도 이력·H2 수락 ID를 대조하고, 같은 Outbox 이벤트가 여러 오프셋에 있으면 별도로 집계한다. 대조 전용 JSON은 최종 검증 전에 저장한다. [Kafka 3.9.2 클라이언트 문서](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) · [관측 코드](../scripts/experiments/UnforcedCampaignEvidence.java) · [대조 코드](../scripts/experiments/verify_unforced_campaign.py)

[직전 지연 진단](#6파티션에서-수락-후-응답-지연-한-건의-재시도-대조)의 실험용 소스·런타임 사본에 [이번 패치](experiments/s9-scheduled-campaign-unforced-retry.patch)를 적용한 뒤 실행한다. 새 로컬 Docker 파일럿은 JUnit 1개 통과, 실패·건너뜀 0개였다. Python 회귀 테스트 3개에서 요청 재발행과 알림 재시도를 구별하고, 잘못 연결된 대상·수락·오프셋을 검출했다. 기본 Gradle 테스트는 UP-TO-DATE였고 기존 XML 461건은 실패·오류·건너뜀 0건이었다. 실험 전용 컨테이너와 네트워크는 종료 후 0개였다. [측정 결과와 원본 체크섬](experiments/s9-local-unforced-campaign-retry-10k-2026-12-03.json)

```sh
javac --release 21 -proc:none -cp "$RUNTIME/classes:$RUNTIME/lib/*" -d "$RUNTIME/classes" \
  "$PILOT_SOURCE" scripts/experiments/UnforcedCampaignEvidence.java
python3 -B scripts/run_shared_cpu_comparison.py "$RUNTIME" "$REPORT_DIR" "$SYNTHETIC_ID_FILE" --compare unforced-retry
python3 -B -m unittest scripts.experiments.test_verify_unforced_campaign
```

## 요청 4파티션과 6파티션의 워커별 완료량과 수락 시간

2026-12-03 로컬 Docker Linux에서 직전 6파티션 실험의 원본을 재검증하고, 같은 런타임으로 4파티션 회차를 한 번 실행했다. 앱·Mock·시험 클래스 362개 및 의존 JAR 121개의 체크섬, Docker 이미지 ID, CPU·메모리 설정이 일치했다. 두 실행의 JVM 인수에서 바뀐 값은 캠페인 요청 파티션 수 하나였다. [직전 6파티션 실험](#지연-주입-없이-6파티션의-캠페인-레코드-대조)

공유 4 vCPU(0–3), MySQL 2 vCPU 상한, 캠페인 워커 JVM 2개와 JVM당 컨슈머 2개, `campaign-flexible`, 캠페인 한도 1,000건/초를 유지했다. 같은 합성 대상 10,000건을 예약 전에 준비해 100건씩 순환 배정했다. 두 회차 모두 별도 대상 2,400건으로 컨슈머당 600건을 예열했고, 지연 주입 없이 HTTP Mock 성공 모드의 기본 지연 1ms를 사용했다.

| 본 캠페인 지표 | 6파티션 (직전 회차) | 4파티션 (이번 회차) |
| --- | ---: | ---: |
| 워커 JVM A 완료 | 6,800건 (파티션 0–3) | 5,000건 (파티션 0–1) |
| 워커 JVM B 완료 | 3,200건 (파티션 4–5) | 5,000건 (파티션 2–3) |
| 예약 → 첫 고유 Mock 수락 | 0.176초 | 0.159초 |
| 예약 → 95% 수락 | 17.529초 | 16.747초 |
| 예약 → 마지막 수락 | 18.425초 | 17.379초 |
| 평균 수락 속도 | 542.74건/초 | 575.40건/초 |
| 발송 중 실시간 API p95 | 19.13ms (88건) | 25.11ms (80건) |

워커별 완료량은 발송 종료 시점의 성공 카운터에서 예열 직후 값을 뺀 값이다. 4파티션에서는 각 컨슈머가 파티션 하나를 소유해 25묶음씩 맡았다. 6파티션에서는 JVM A에 속한 네 파티션이 각각 17묶음, JVM B에 속한 두 파티션이 각각 16묶음을 맡았다. 두 회차 모두 실제 Kafka 묶음 배정과 두 워커의 본 발송 완료량·공급자 호출 수가 일치했다.

마지막 수락은 1.046초(5.68%) 단축됐고 평균 수락 속도는 32.66건/초(6.02%) 증가했다. 발송 중 실시간 API p95는 5.98ms 상승했고 두 회차 모두 50ms 이하였다. 실시간 API는 직전 응답 약 200ms 뒤에 다음 요청을 보내기 때문에 발송 구간의 표본 수가 달랐다. 기준 구간 50건을 제외한 클라이언트 응답 시간을 정렬해 회차별 p95를 다시 계산했다. 처리량은 예약 시각부터 측정한 마지막 고유 HTTP Mock 수락 시간으로 10,000건을 나눈 값이다. 이어 4→6 역순 두 회차를 완료했다. [역순 결과](#지연-주입-없이-요청-파티션-수를-역순으로-비교)

| 정합성 대조 | 6파티션 | 4파티션 |
| --- | ---: | ---: |
| 고유 수락 ID가 일치한 알림 (MySQL ↔ Mock H2) | 12,538건 | 12,530건 |
| 본 캠페인 / 예열 / 실시간 | 10,000 / 2,400 / 138건 | 10,000 / 2,400 / 130건 |
| Kafka ↔ 발행 Outbox (캠페인 요청 124개 포함) | 262개 | 254개 |
| 재시도 / DLQ / 멱등 재응답 | 0 / 0 / 0건 | 0 / 0 / 0건 |
| 최종 소비 지연 (확인한 전체 파티션) | 0 (21개) | 0 (19개) |

새 4파티션 Docker 파일럿에서 JUnit 1개가 통과했다. Python 대조기 테스트 4개가 통과했고, 설정과 오프셋의 파티션 수가 다르면 검증이 실패함을 확인했다. 기본 Gradle 테스트는 UP-TO-DATE였고 기존 XML 461건은 실패·오류·건너뜀 0건이었다. 종료 후 실험 전용 컨테이너와 네트워크는 모두 정리됐다. [6파티션 결과·원본 체크섬](experiments/s9-local-unforced-campaign-retry-10k-2026-12-03.json) · [4파티션 결과·원본 체크섬](experiments/s9-local-unforced-campaign-four-partitions-10k-2026-12-03.json)

같은 무주입 실험용 런타임에서 아래 명령으로 4파티션을 선택한다. 옵션을 생략하면 직전 회차와 같은 6파티션으로 실행한다.

```sh
python3 -B scripts/run_shared_cpu_comparison.py "$RUNTIME" "$REPORT_DIR" "$SYNTHETIC_ID_FILE" \
  --compare unforced-retry --request-partitions 4
```

## 지연 주입 없이 요청 파티션 수를 역순으로 비교

앞선 6→4파티션 비교에 이어 4→6파티션 순서로 각각 10,000건을 새로 보냈다. 네 회차 모두 로컬 Linux에서 앱·MySQL·Kafka·Redis가 CPU 0–3을 공유했다. 캠페인 워커 JVM 두 개에 컨슈머를 두 개씩 배치했고, 같은 빌드·이미지·합성 캠페인과 `campaign-flexible` 설정을 사용했다. 회차마다 인프라를 새로 띄우고 각 컨슈머를 600건씩 예열했다. 캠페인 요청 파티션 수만 바꿨으며 Redis 캠페인 한도는 1,000건/초, Mock의 기본 응답 지연은 1ms였다. [실행기](../scripts/run_shared_cpu_comparison.py) · [건별 정합성 검증](../scripts/experiments/verify_unforced_campaign.py)

| 실행 순서 | 요청 파티션 | 워커 A / B 완료(건) | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 평균 수락(건/초) | 발송 중 실시간 API p95(ms, 표본 수) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 6 | 6,800 / 3,200 | 0.176 | 17.529 | 18.425 | 542.74 | 19.13 (88) |
| 정순 2 | 4 | 5,000 / 5,000 | 0.159 | 16.747 | 17.379 | 575.40 | 25.11 (80) |
| 역순 1 | 4 | 5,000 / 5,000 | 0.139 | 11.692 | 12.548 | 796.93 | 10.80 (61) |
| 역순 2 | 6 | 6,800 / 3,200 | 0.177 | 13.438 | 14.349 | 696.91 | 17.48 (69) |

수락 시간은 예약 시각부터 본 캠페인 대상에 대한 HTTP Mock 고유 202 응답까지 측정했다. 4파티션에서 마지막 수락은 정순 1.046초, 역순 1.801초 일렀다. 두 구성 모두 역순 회차에서 빨라져 회차 간 변동도 컸다. 100건짜리 100묶음을 순번대로 배정했을 때 4파티션은 각 컨슈머가 25묶음씩 처리했다. 6파티션에서는 워커 A가 네 파티션, B가 두 파티션을 맡았다.

| 요청 파티션 | 본 캠페인 합계 | 마지막 수락 시간 합(초) | 합산 수락(건/초) | 합산 실시간 API p95(ms) | 실시간 표본 수 | 1만 건 12초 이내 | 실시간 p95 50ms 이내 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 20,000 | 29.928 | 668.28 | 16.55 | 141 | 0/2회 | 2/2회 |
| 6 | 20,000 | 32.774 | 610.24 | 19.13 | 157 | 0/2회 | 2/2회 |

합산 처리량은 20,000건을 두 회차의 마지막 수락 시간 합으로 나눴다. 합산 API p95는 발송 중 클라이언트 응답 시간을 합쳐 정렬한 뒤 4파티션은 141개 중 134번째, 6파티션은 157개 중 150번째 값을 취했다. API p95는 정순에서 4파티션이 5.98ms 높았고 역순에서는 6.68ms 낮았다. 두 순서에서 완료량이 균등했고 마지막 수락이 빨랐던 **4파티션·4컨슈머를 다음 로컬 실험의 기준**으로 선택했다. 합산 처리량은 6파티션보다 9.51% 높았다.

네 회차의 본 캠페인 40,000건, 예열 9,600건, 실시간 498건에 대해 MySQL과 파일 H2 Mock의 수락 ID 50,098개가 일치했다. 누락·중복 수락·재시도·멱등 재응답·DLQ는 각각 0건이었다. 발행 Outbox 이벤트 994개를 Kafka 레코드 994개와 대조했다. 회차별 캠페인 요청은 예열 24묶음과 본 발송 100묶음이었고 전체 토픽 파티션(19개 또는 21개)의 끝·커밋 오프셋이 일치했다. 역순 두 회차에서 캠페인 Redis 허가 거절은 9회와 4회였고, 각 회차의 본 캠페인 10,000건은 대상마다 공급자 호출 1회와 고유 수락 1회를 확인했다.

### 20분 목표와 다음 실험

100만 건을 1,200초 안에 수락하려면 평균 833.34건/초(소수 둘째 자리 올림)가 필요하다. 4파티션의 합산 속도에서는 24.7%를 더 높여야 한다. 가장 빠른 회차도 1만 건에 해당하는 12초를 0.548초 넘겼다. 이번 측정 규모는 회차당 1만 건이다.

4파티션 두 회차의 본 캠페인에서 대상당 워커 공급자 호출 시간은 각각 3.728ms와 2.654ms, 허가 후 DB 선점은 1.132ms와 0.789ms, 결과 저장은 1.169ms와 0.728ms였다. 두 JVM의 예열 이후 단계별 누적 시간 증가분을 대상 수로 나눈 값이다. 별도의 기존 4파티션 HTTP 상세 계측 두 회차에서는 연결 풀 획득 p95가 모두 0.038ms였고, Mock 수락 잠금 대기는 2.71~2.83ms, 파일 `CHECKPOINT SYNC`는 2.07~2.11ms였다. 구간마다 p95에 해당하는 요청이 다를 수 있고 일부 구간의 시간은 겹친다. 후속 실험에서 파일 저장형 Mock의 직접 수락 속도를 측정했다. [직접 호출 결과](#파일-저장형-http-mock-직접-호출-1만-건) [이전 HTTP 계측의 원본 체크섬](experiments/s9-local-warm-campaign-partitions-10k-2026-12-03.json) · [Mock 저장 코드](../src/mockServer/java/dev/jinhyeon/notificationmock/MockAcceptanceStore.java)

역순 Docker 부하 파일럿의 JUnit은 새로 실행한 2개 모두 통과했고 스킵은 0개였다. 정순 두 회차는 저장된 원본 보고서와 체크포인트에서 수치를 다시 계산했다. Python 정합성 대조기 테스트 4개가 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML에서 461개 통과, 실패·오류·스킵 0개를 확인했다. 실험 종료 후 전용 Docker 컨테이너와 네트워크는 0개였다. [네 회차의 결과와 체크섬](experiments/s9-local-unforced-campaign-partitions-reverse-10k-2026-12-03.json)

## 파일 저장형 HTTP Mock 직접 호출 1만 건

2026-12-04에 두 발송 JVM이 실제 `HttpPushProvider`로 각각 두 요청까지 동시에 보냈다. 앞선 4파티션 실험과 동일한 앱·계측 클래스 362개, 의존 JAR 121개, Java 21 Linux 이미지와 CPU 0–3을 사용했다. Mock은 같은 파일 H2 설정(`WRITE_DELAY=0`, 고유 수락마다 `CHECKPOINT SYNC`), 1ms 응답 지연, 최대 처리 8개, 초당 요청 한도 10,000건으로 실행했다. 한 JVM에서 Mock 서버를 띄우고 별도 JVM 두 개가 루프백 HTTP로 연결했다. 발송기 네 개가 각 600건을 예열한 뒤 시작 신호를 받아 각 2,500건을 보냈다. [직접 호출 실험 코드](../scripts/experiments/DirectMockAcceptance.java) · [Mock 파일 저장 코드](../src/mockServer/java/dev/jinhyeon/notificationmock/MockAcceptanceStore.java)

| 로컬 1만 건 회차 | 첫 고유 수락 | 95% 수락 | 마지막 수락 | 평균 수락 속도 | 발송 중 실시간 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mock 직접 호출 | 0.004초 | 5.739초 | **6.020초** | **1,661.08건/초** | 실시간 요청 없음 |
| 앞선 전체 경로 4파티션 첫 회차 | 0.159초 | 16.747초 | 17.379초 | 575.40건/초 | 25.11ms |
| 앞선 전체 경로 4파티션 둘째 회차 | 0.139초 | 11.692초 | 12.548초 | 796.93건/초 | 10.80ms |

두 실험은 같은 서버 측 관측기로 고유 HTTP 202 응답 처리가 끝난 시각을 쟀다. 직접 호출은 예열 후 발송 시작 신호를 낸 시점부터, 전체 경로는 예약 시각부터 측정했다. 전체 경로에는 MySQL·Redis·Kafka 및 동시 실시간 요청이 포함된다. 직접 호출 처리량은 앞선 전체 두 회차의 합산 668.28건/초보다 2.49배 높았다. 각 단계가 지연에 기여한 정도는 전체 경로에서 따로 계측해야 한다. [전체 경로 원본과 수치](experiments/s9-local-unforced-campaign-partitions-reverse-10k-2026-12-03.json)

| 요청 한 건의 처리 구간 | 직접 호출 평균 | 직접 호출 p95 | 앞선 전체 경로의 HTTP 상세 계측 p95 (4파티션 두 회차) |
| --- | ---: | ---: | ---: |
| HTTP 클라이언트 전체 | 2.396ms | 3.938ms | 7.788~7.904ms |
| HTTP 연결 풀 획득 | 0.0036ms | 0.010ms | 두 회차 모두 0.038ms |
| Mock 수락 잠금 대기 | 0.536ms | 1.521ms | 2.706~2.830ms |
| Mock 수락 잠금 보유 | 0.582ms | 0.838ms | 2.583~2.727ms |
| H2 파일 동기화 | 0.466ms | 0.707ms | 2.070~2.109ms |

직접 호출의 각 시간 분포는 예열을 제외한 10,000개 표본으로 계산했다. 서버가 같은 수락 잠금을 보유한 누적 시간은 발송 시작부터 마지막 수락까지의 96.66%였다. 잠금 보유 누적 시간 중 80.06%가 파일 동기화였다. 파일 동기화는 잠금 보유 구간에 포함되므로 두 시간을 더하면 중복된다. 앞선 HTTP 상세 계측은 12월 3일의 별도 두 회차이며, 표의 4파티션 전체 경로 처리량은 정순·역순 비교에서 가져왔다. [HTTP 계측 원본](experiments/s9-local-warm-campaign-partitions-10k-2026-12-03.json)

두 클라이언트가 본 발송을 각각 5,000건씩 끝냈고 Mock이 동시에 처리한 요청의 최댓값은 4개였다. 서버의 고유 202 응답은 본 발송 10,000건과 예열 2,400건이었다. Mock을 정상 종료한 뒤 같은 H2 파일을 읽기 전용으로 다시 열어, 모든 알림 ID와 응답의 수락 ID가 저장된 12,400개 행에 일대일로 대응함을 확인했다. 누락·중복 수락·멱등 재응답·HTTP 오류는 0건이었다. 직접 호출 클라이언트에는 자동 재시도가 꺼져 있다.

100만 건을 20분에 수락하는 데 필요한 평균은 833.34건/초다. 직접 호출은 1만 건에서 이 속도를 넘겼고, 전체 경로의 4파티션 합산 속도에서는 24.7%를 더 높여야 한다. 앞선 두 회차에서 워커의 공급자 호출 누적 시간을 예약부터 마지막 수락까지의 시간으로 나눈 값은 2.14와 2.12였다. 이 비율은 개별 호출이 겹친 시각을 알려주지 않는다. 후속 실험에서 전체 경로의 동시 HTTP 호출 수와 워커 DB 처리 시간을 함께 측정했다. [동시 호출 계측](#캠페인-http-동시-호출과-워커-db-트랜잭션)

직접 부하 실험 1회와 HTTP 회귀 테스트 29개(Mock 서버 13개, 공급자 어댑터 16개)를 새로 실행해 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML은 461개 통과, 실패·오류·스킵 0개였다. 종료 후 실험 전용 컨테이너는 0개였다. 확인한 범위는 로컬 Mock의 수락과 정상 종료 후 파일에 남은 기록이다. [회차별 검증 수치와 체크섬](experiments/s9-local-direct-mock-10k-2026-12-04.json)

재현하려면 지연 주입 없는 캠페인 실험의 `classes/`·`lib/` 런타임과 같은 합성 캠페인 UUID가 들어 있는 파일을 사용한다. 새 출력 디렉터리에는 개별 요청 내용이나 ID 없이 설정, 종료 상태, 검증 통계를 보관한다. [기준 런타임 구성](#지연-주입-없이-6파티션의-캠페인-레코드-대조) · [Docker 실행기](../scripts/run_direct_mock.py)

```sh
python3 -B scripts/run_direct_mock.py "$RUNTIME" "$NEW_REPORT_DIR" "$SYNTHETIC_ID_FILE"
```

## 캠페인 HTTP 동시 호출과 워커 DB 트랜잭션

2026-12-04 로컬 Docker Linux에서 준비된 캠페인 10,000건을 한 번 발송했다. 캠페인 요청 파티션은 4개, 두 워커 JVM에는 컨슈머를 각각 2개 배정했다. 앱·Mock·Kafka·Redis·MySQL은 CPU 0–3을 공유했고 MySQL의 CPU 상한은 2개였다. 기존 `campaign-flexible` 프로필, 순번 균등 배정, 캠페인 예산 초당 1,000건, 선점·성공 결과 커밋 각각 최대 5건을 사용했다. 파일 저장형 HTTP Mock의 기본 지연은 1ms였다. 본 캠페인에 추가 실패나 응답 지연을 주입한 횟수는 0회였다. [직전 전체 경로 조건](#지연-주입-없이-요청-파티션-수를-역순으로-비교) · [이번 측정값과 원본 체크섬](experiments/s9-local-campaign-http-concurrency-db-10k-2026-12-04.json)

예약 시각부터 서버가 본 캠페인의 마지막 고유 HTTP 202 응답을 처리한 시각까지는 **16.955초(589.81건/초)**였다. 첫 수락은 0.190초, 9,500번째 수락은 16.198초였다. 발송 중 실시간 API p95는 29.35ms(80건)였다. 이번 1만 건에서 실시간 API 기준 50ms를 충족했고, 100만 건을 20분에 수락하는 데 필요한 평균 833.34건/초에는 미달했다.

| 진행 중인 캠페인 HTTP 호출 | 해당 상태의 총 시간 | 전체 시간 비율 | 그중 워커 DB 트랜잭션과 겹친 시간 |
| ---: | ---: | ---: | ---: |
| 0개 | 1.875초 | 11.06% | 1.782초 |
| 1개 | 3.428초 | 20.22% | 3.404초 |
| 2개 | 4.466초 | 26.34% | 4.350초 |
| 3개 | 4.214초 | 24.86% | 3.803초 |
| 4개 | 2.971초 | 17.52% | 0.000초 |

동시 호출 수는 두 워커에서 본 캠페인 HTTP 클라이언트의 요청 시작부터 응답 처리·자원 반환까지 열린 구간을 합쳐 계산했다. 예열과 실시간 요청은 이 표의 호출 수에서 제외했다. 첫 캠페인 HTTP 호출 시작까지의 0.124초는 0개 구간에 포함된다. 호출당 평균은 3.689ms, p95는 7.778ms, 시간 가중 평균 동시 호출 수는 2.176개였다. HTTP 호출이 4개 미만이었던 13.984초 중 13.340초(95.40%)에 하나 이상의 워커 DB 트랜잭션이 진행됐다. 0개 구간만 보면 1.875초 중 1.782초(95.05%)였고, 그중 실제 SQL 실행 또는 JDBC 커밋이 진행된 시간은 1.758초였다. 벽시계에서 겹치는 구간은 한 번만 셌다.

| 워커 DB 단계 | 트랜잭션·실제 커밋 수 | 전체 평균 / p95 (ms/트랜잭션) | 전체 누적 | SQL 실행 수 / 누적 | JDBC 커밋 평균 / p95 | JDBC 커밋 누적 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Redis 허가 전 대상 상태 확인 | 10,000 | 0.607 / 1.575 | 6.065초 | 30,000 / 3.093초 | 0.057 / 0.156ms | 0.571초 |
| 허가 후 발송 대상 선점 | 2,000 | 5.394 / 11.158 | 10.789초 | 52,000 / 5.398초 | 2.049 / 4.239ms | 4.099초 |
| Mock 수락 후 성공 결과 저장 | 2,001 | 5.287 / 10.577 | 10.578초 | 40,000 / 4.841초 | 1.964 / 3.886ms | 3.931초 |

트랜잭션 전체에는 커넥션 획득, SQL 실행, 실제 `Connection.commit()`과 반환이 포함된다. 표의 누적값은 여러 워커의 경과 시간을 합한 값이다. 결과 저장은 5건 묶음 1,999회, 4건 묶음 1회, 1건 묶음 1회였고, 마지막 결과 트랜잭션은 마지막 서버 수락 2.800ms 뒤에 끝났다. 이 꼬리 구간도 DB 표에는 포함된다. 허가 후 선점은 2,000회 모두 5건 묶음이었다. 세 단계의 JDBC 실행은 총 122,000회·13.332초, 실제 커밋은 14,001회·8.600초, 커넥션 풀 획득은 누적 0.032초였다.

워커 코드에서는 허가 후 선점한 대상으로 HTTP를 호출하고 성공한 응답을 모아 결과를 커밋한다. 이번 실행에서 선점과 결과 저장 비용은 비슷했고, 두 단계 모두 SQL 실행 누적 시간이 커밋 누적 시간보다 길었다. HTTP 호출이 비는 동안에도 이 처리가 계속됐다. JDBC 호출 시간에는 MySQL 응답과 잠금 대기 등이 함께 들어간다. 개별 SQL이 어느 자원을 기다렸는지는 이번 계측으로 구분할 수 없다. 후속 실험에서 성공 결과의 네 SQL을 개별 측정했다. [SQL별 결과](#캠페인-성공-결과를-저장하는-네-sql) [워커 선점·발송 순서](../src/main/java/dev/jinhyeon/notificationlab/worker/NotificationWorker.java) · [결과 저장 SQL](../src/main/java/dev/jinhyeon/notificationlab/worker/WorkerStore.java)

**검산과 정합성.** 각 JVM의 단조 시계를 같은 Linux 시각에 맞춰 87,003개와 87,000개의 구간을 병합했다. 버려진 구간은 0개였고 동시 요청 수에 체류 시간을 곱한 합이 측정 창 안의 HTTP 누적 시간 36.887초와 일치했다. 예열 종료 후 대기까지 포함하면 시계 오프셋 범위는 최대 1.056ms, 발송 기록을 수집하는 동안에는 최대 0.232486ms였다. 기록 중 오프셋 중앙값으로 다시 계산했을 때 다섯 구간 중 시간 차의 최댓값은 0.212ms였다. 별도 계산으로 다섯 체류 시간과 DB 구간의 합집합에 겹친 시간을 나노초 단위까지 대조했다. [계측 코드](../scripts/experiments/WorkerWindowTrace.java) · [구간 집계기](../scripts/experiments/summarize_worker_window.py)

워커 A와 B는 캠페인을 각각 5,000건씩 완료했다. 본 캠페인 10,000건, 예열 2,400건, 실시간 130건(발송 전 50건·발송 중 80건)의 알림 및 수락 ID를 MySQL과 Mock H2에서 대조해 12,530건이 모두 일치했다. 중복 수락·멱등 재응답·추가 시도·DLQ는 0건이었다. Outbox와 Kafka 이벤트 254개가 일대일로 대응했고 19개 토픽 파티션 모두 최종 커밋 오프셋과 끝 오프셋이 같았다. 실험용 Docker 컨테이너와 네트워크는 종료 후 0개였다. [검증 JSON](experiments/s9-local-campaign-http-concurrency-db-10k-2026-12-04.json)

**재현.** 직전 지연 주입 없는 실험의 `classes/`·`lib/` 런타임과 해당 시험 소스 사본을 사용한다. 기준 런타임의 클래스 362개와 JAR 121개의 체크섬을 확인하고, 시험 소스 사본에 계측 패치를 적용한다. 기준 시험 소스의 `DeliveryTiming.java` SHA-256은 `6d87f8a176d5d8a92579d881bee20bd2ce7fd559da05734054103d4af369c8f6`이다. 패치가 바꾸는 네 Java 파일과 `WorkerWindowTrace.java`를 JDK 21로 함께 컴파일해 런타임 사본에 덮어쓴다. 이번 실행에서는 기준 네 파일에서 빌드한 20개 클래스의 명령어를 기존 런타임과 대조했다. 계측을 더한 런타임은 클래스 366개, JAR 121개였다. [기준 런타임 구성](#지연-주입-없이-6파티션의-캠페인-레코드-대조) · [실험용 패치](experiments/s9-scheduled-campaign-worker-window.patch) · [기준 체크섬](experiments/s9-local-unforced-campaign-partitions-reverse-10k-2026-12-03.json)

```sh
python3 -B scripts/run_shared_cpu_comparison.py "$WINDOW_RUNTIME" "$NEW_REPORT_DIR" "$SYNTHETIC_ID_FILE" \
  --compare unforced-retry --request-partitions 4
python3 -B -m scripts.experiments.summarize_worker_window \
  "$NEW_REPORT_DIR/01-4cpu-2x2-warm-http-ordinal-round-robin-4part-unforced-retry" \
  "$WINDOW_RUNTIME" "$NEW_REPORT_DIR/worker-window.json"
```

## 캠페인 성공 결과를 저장하는 네 SQL

2026-12-04 로컬 Docker에서 예약 캠페인 10,000건을 한 번 발송했다. 요청 4파티션, 워커 JVM 2개에 컨슈머 각 2개, 순번 균등 배정, 공유 CPU 0–3, MySQL CPU 상한 2개, `campaign-flexible`, 캠페인 예산 초당 1,000건, 선점·결과 커밋 최대 5건을 사용했다. 직전 실험과 이미지 ID·JVM 실행 인자·합성 캠페인은 같았다. 이번 회차에서는 계측기가 결과 저장 트랜잭션의 JDBC 실행 구간에 SQL 종류를 표시했다. [직전 실험](#캠페인-http-동시-호출과-워커-db-트랜잭션) · [이번 검증 JSON](experiments/s9-local-campaign-result-sql-10k-2026-12-04.json)

| 성공 결과 처리 순서 | 실행 횟수 | 평균 | p95 | p99 | 워커 누적 | 결과 저장 SQL 시간 비율 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 알림을 잠그고 워커 소유권 조회 | 10,000 | 0.067ms | 0.133ms | 0.331ms | 0.670초 | 21.66% |
| 발송 작업 잠금 조회 | 10,000 | 0.058ms | 0.104ms | 0.228ms | 0.583초 | 18.87% |
| 알림 상태·수락 ID 갱신 | 10,000 | 0.101ms | 0.177ms | 0.434ms | 1.007초 | 32.56% |
| 발송 시도 이력 갱신 | 10,000 | 0.083ms | 0.136ms | 0.346ms | 0.832초 | 26.91% |

JDBC `execute*` 호출이 반환될 때까지의 시간이다. 잠금 조회 시간에는 조회와 잠금 획득이 모두 포함된다. 네 SQL의 누적 합은 **3.091초**였고 분류 밖 SQL·실행 오류·버려진 구간은 0개였다. 두 JVM에서 각각 네 종류가 5,000회씩 실행됐다. 양쪽 모두 알림 상태 갱신이 가장 길었고 누적 시간은 각각 0.497초와 0.510초였다. 시도 이력 갱신까지 합한 두 쓰기가 결과 저장 SQL 시간의 59.47%를 차지했다.

성공 결과 트랜잭션은 2,008회였다. 전체 트랜잭션 누적 시간 7.231초 가운데 SQL 실행은 3.091초(42.75%), 실제 `Connection.commit()`은 3.032초(41.93%)였다. 커밋 한 번은 평균 1.510ms, p95는 3.057ms였다. 이 값들은 여러 워커의 경과 시간을 합한 값이다. 마지막 결과 트랜잭션은 마지막 Mock 수락 2.104ms 뒤에 끝났다. 표는 이 트랜잭션까지 포함한다.

**예약부터 수락까지.** 첫 고유 Mock 수락은 0.132초, 9,500번째는 11.744초, 마지막은 12.500초로 평균 800.03건/초였다. 발송 중 실시간 API p95는 12.19ms(61건)였다. 직전 계측 회차의 589.81건/초와 이번 값 사이에는 실행별 편차가 있다. 발송 코드는 두 회차에 동일했다. 이번 속도에서 100만 건을 20분 안에 수락하는 데 필요한 833.34건/초까지는 약 4.16%가 더 필요하다. 지속 처리량은 별도 규모 실험에서 확인해야 한다.

**줄일 수 있는 DB 왕복.** 현재 `WorkerStore.complete`는 알림 행을 잠가 토큰을 읽고, 뒤의 상태 갱신에서 다시 `PROCESSING` 상태와 워커 토큰을 조건으로 검사한다. 후속 실험에서 조건부 갱신의 소유권·롤백과 실제 처리량을 비교했다. [검증 결과](#캠페인-성공-결과의-조건부-갱신-비교) [현재 결과 저장·토큰 검사](../src/main/java/dev/jinhyeon/notificationlab/worker/WorkerStore.java) · [결과 묶음의 트랜잭션](../src/main/java/dev/jinhyeon/notificationlab/worker/CampaignCompletionBatches.java)

**정합성과 검산.** 캠페인 10,000건·예열 2,400건·실시간 111건(발송 전 50건, 발송 중 61건)의 MySQL 결과와 Mock H2 수락 ID 12,511쌍이 일대일로 일치했다. 추가 시도·중복 수락·멱등 재응답·재시도·DLQ는 0건이었다. Outbox와 Kafka 이벤트가 235개씩 대응했고 19개 토픽 파티션의 마지막 커밋 오프셋이 끝 오프셋과 일치했다. 원시 파일을 별도로 읽어 워커별·전체 SQL 횟수, 누적 시간, 평균과 p50/p95/p99를 대조했다. 이전 형식의 직전 원본을 다시 집계한 JSON도 기존 기록과 바이트 단위로 일치했다.

**재현.** 직전 동시 호출 실험의 런타임과 시험 소스 사본을 사용한다. 그 소스에서 `DeliveryTiming.java`와 `WorkerWindowTrace.java`에 결과 SQL 분류 패치를 적용하고 두 파일을 JDK 21로 다시 컴파일한다. 이번 실행 전에는 두 파일에서 빌드한 기준 클래스 16개가 직전 런타임과 일치함을 확인했다. 새 런타임은 클래스 367개, 기존과 동일한 의존 JAR 121개다. 같은 실행기에서 `--compare unforced-retry --request-partitions 4`로 실행한 뒤 구간 집계기의 `resultSql`을 확인한다. `NLW2`에는 쿼리 종류를 나타내는 정수만 추가했고, SQL 문장·바인딩 값은 기록하지 않는다. [계측 패치](experiments/s9-scheduled-campaign-result-sql.patch) · [실행 명령](#캠페인-http-동시-호출과-워커-db-트랜잭션) · [구간 집계기](../scripts/experiments/summarize_worker_window.py)

새 로컬 부하 JUnit 1개와 Python 테스트 10개를 통과했다. 실험 번들에 담긴 JDBC 회귀 테스트 10개와 현재 소스의 11개(기존 10개 포함)를 동일한 계측 바이너리에서 실행해 모두 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML 461개는 실패·오류·건너뜀 0개였다. 실험 전용 컨테이너와 네트워크는 종료 후 0개였다.

## 캠페인 성공 결과의 조건부 갱신 비교

2026-12-04 로컬 Docker에서 요청 4파티션, 워커 JVM 2개에 컨슈머 각 2개, 순번 균등 배정으로 같은 합성 예약 캠페인을 네 번 실행했다. 매회 새 컨테이너·DB·Kafka 토픽·Mock 원장을 사용했다. 공유 CPU 0–3, MySQL 상한 2 vCPU, `campaign-flexible`, 캠페인 예산 1,000건/초, 선점·결과 커밋 최대 5건과 파일 저장형 HTTP Mock 지연 1ms를 고정했다. 두 방식은 같은 바이너리에서 `app.worker.campaign-guarded-result-update-enabled`만 바꿨다. [1만 건 네 회차의 결과와 체크섬](experiments/s9-local-guarded-campaign-result-update-10k-2026-12-04.json)

| 실행 순서·방식 | 첫 Mock 수락 | 95% 수락 | 마지막 수락 | 평균 건/초 | 발송 중 실시간 API p95 | 결과 저장 SQL | 결과 커밋 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · 기존 | 0.211초 | 13.018초 | 13.612초 | 734.62 | 14.12ms (65건) | 40,000 | 2,003 |
| 2 · 조건부 갱신 | 0.125초 | 15.799초 | 16.534초 | 604.80 | 29.00ms (78건) | 30,000 | 2,008 |
| 3 · 조건부 갱신 | 0.162초 | 16.880초 | 17.536초 | 570.26 | 21.50ms (82건) | 30,000 | 2,000 |
| 4 · 기존 | 0.155초 | 18.418초 | 19.139초 | 522.50 | 24.56ms (88건) | 40,000 | 2,002 |

수락 시간은 예약 시각부터 HTTP Mock의 첫 번째·9,500번째·10,000번째 고유 수락까지다. 두 회차의 20,000건을 마지막 수락 시간의 합으로 나눈 처리량은 기존 **610.67건/초**, 조건부 갱신 **587.02건/초**였다. 전체 실시간 요청 표본을 방식별로 합친 p95는 24.45ms(153건), 22.20ms(160건)였다. 변경 방식은 정순에서 2.922초 늦었고 역순에서 1.603초 빨랐다.

| 워커 결과 저장 지표 | 기존 2회 | 조건부 갱신 2회 |
| --- | ---: | ---: |
| 결과 SQL 실행 | 80,000회 | 60,000회 |
| 대상당 결과 SQL 시간 | 0.485ms | 0.437ms |
| 대상당 JDBC 커밋 시간 | 0.371ms | 0.409ms |
| 대상당 결과 저장 트랜잭션 전체 시간 | 1.042ms | 1.037ms |

각 SQL 종류의 횟수는 모든 워커에서 예상과 일치했다. 조건부 갱신으로 대상당 SQL 누적 시간은 9.8% 줄었으나 결과 저장 트랜잭션 전체는 0.5% 줄었다. 이 값은 각 워커가 사용한 경과 시간을 대상 수로 나눈 값이다. 워커의 평균 HTTP 왕복은 회차 순서대로 3.00 → 3.44 → 3.79 → 4.09ms였고, 동일한 기존 방식에서도 마지막 수락이 13.612초와 19.139초로 갈렸다. 네 회차에서 처리량 향상이 재현되지 않아 기존 방식을 기본값으로 유지한다. 후속 실험에서 기존 방식의 Mock 내부 처리와 CPU 대기를 함께 측정했다. [계측 결과](#기존-발송-경로에서-mock-처리와-cpu-대기) 100만 건을 20분에 수락하는 데 필요한 평균은 833.34건/초이며, 이번 최대 실측 규모는 회차당 1만 건이다.

**토큰과 롤백.** 기존 경로는 알림을 잠그고 토큰을 읽는다. 옵션을 켠 캠페인 성공 경로는 알림 ID·`PROCESSING` 상태·토큰을 조건으로 먼저 한 행을 갱신한다. 두 방식 모두 갱신문의 입력 토큰에 같은 바이너리 비교를 적용해 대소문자와 끝 공백도 구분한다. 이어 같은 트랜잭션에서 작업 행을 잠그고 열린 시도 이력을 끝낸다. 타 워커가 만료된 작업을 인수한 뒤 예전 토큰으로 저장하면 같은 묶음의 앞선 갱신까지 롤백됐다. 이력 갱신에 오류를 주입하자 알림은 `PROCESSING`, 시도는 `STARTED`, Kafka 커밋 오프셋은 0에 머물렀다. 새 소유자가 같은 멱등성 키로 재호출하면 기존 수락 ID를 회수했다. [결과 저장 코드](../src/main/java/dev/jinhyeon/notificationlab/worker/WorkerStore.java) · [MySQL 8.4의 바이너리 비교](https://dev.mysql.com/doc/refman/8.4/en/cast-functions.html#operator_binary) · [실패 경계 테스트](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/CampaignBatchTest.java)

**정합성과 시계.** 회차마다 두 워커가 각각 5,000건을 완료했다. 캠페인 40,000건·예열 9,600건·실시간 513건의 MySQL 결과와 Mock 수락 ID 50,113쌍이 일치했다. 추가 시도·중복 수락·재시도·DLQ는 0건이었다. Outbox·Kafka 이벤트 1,009개가 대응했고 매회 19개 토픽 파티션의 최종 lag가 0이었다. 1·2회차에서 워커의 벽시계와 단조 시계 간 차이가 각각 1.185ms·1.924ms 변했다. 1회차의 기존 교차 JVM 겹침 분석은 1ms 검사를 통과하지 못했다. 네 회차 모두 JDBC·HTTP 개별 호출은 해당 JVM 단조 시계의 종료값에서 시작값을 뺐고, 수락 시각은 Mock, 실시간 지연은 API 클라이언트에서 읽었다. 워커 8개 원시 파일에서 기록 누락은 0개였고, 별도 디코더로 SQL 횟수·누적 시간·p95와 합산 지표를 검산했다.

**재현과 검증.** 직전 결과 SQL 계측용 시험 소스에 이번 패치를 적용하고 `WorkerStore.java`와 `DeliveryTiming.java`를 Java 21로 컴파일해 기존 런타임에 덮어쓴다. 변경 전 두 파일에서 생성된 클래스 21개의 명령을 기존 번들과 대조했고 동일한 의존 JAR 121개를 썼다. 아래 명령의 `runtime`은 이 시험 번들, `synthetic-id.txt`는 네 회차에 공통으로 쓰는 합성 캠페인 ID 파일이다. 작업 트리에서 기본 Gradle 테스트 465개를 24분 19초 동안 새로 실행해 모두 통과했다. 기존 미커밋 변경을 제외한 커밋 대상 소스에서도 MySQL·Kafka 실패 경계 8개가 통과했다. 두 실행 모두 실패·오류·건너뜀은 0개였다. 별도 부하 JUnit 4개와 Python 집계 테스트 11개도 통과했다. 직전 SQL 계측 원본을 재집계한 JSON은 기존 기록과 바이트 단위로 일치했다. 실험 전용 컨테이너·네트워크는 모두 정리했다. [시험 소스 패치](experiments/s9-scheduled-campaign-guarded-result-update.patch) · [기존 런타임 구성](#캠페인-성공-결과를-저장하는-네-sql) · [비교 집계기](../scripts/experiments/compare_guarded_campaign_results.py)

```sh
for trial in 01-existing 02-guarded 03-guarded 04-existing; do
  case "$trial" in *-guarded) flag=true ;; *) flag=false ;; esac
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$trial" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update "$flag" || exit 1
done
python3 -m scripts.experiments.compare_guarded_campaign_results runs runtime comparison.json
```

## 기존 발송 경로에서 Mock 처리와 CPU 대기

2026-12-04 로컬 Docker에서 준비된 합성 캠페인 1만 건을 동일한 기존 경로로 4회 연속 발송했다. 캠페인 요청 4파티션, 워커 JVM 2개에 컨슈머 각 2개, 순번 균등 배정, `campaign-flexible`, 캠페인 한도 1,000건/초, 선점·결과 커밋 최대 5건, `app.worker.campaign-guarded-result-update-enabled=false`를 고정했다. 앱·MySQL·Kafka·Redis가 CPU 0–3을 공유하고 MySQL 상한은 2 vCPU였다. 각 회차는 새 컨테이너·토픽·DB·파일 원장을 사용했다. Mock은 멱등성 기록을 파일에 동기화하고 설정상 1ms 뒤 응답한다. [네 회차의 수치 및 체크섬](experiments/s9-local-campaign-http-cpu-10k-2026-12-04.json)

| 회차 | 첫 Mock 수락 | 95% 수락 | 마지막 수락 | 평균 건/초 | 발송 중 실시간 API p95 | 멱등 재응답 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.203초 | 35.238초 | 35.956초 | 278.12 | 259.57ms (128건) | 2 |
| 2 | 0.194초 | 18.446초 | 19.162초 | 521.88 | 27.15ms (89건) | 0 |
| 3 | 0.213초 | 23.620초 | 24.252초 | 412.34 | 54.28ms (105건) | 0 |
| 4 | 0.097초 | 11.019초 | 11.766초 | 849.94 | 10.36ms (57건) | 0 |

예약 시각부터 마지막 고유 수락까지의 시간을 합산했을 때 40,000건의 처리량은 **438.91건/초**였다. 실시간 API p95는 발송 중 379개 원표본을 합쳐 61.64ms였고 회차별 50ms 기준을 2회 충족했다. 4회차는 마지막 수락까지 11.766초, 849.94건/초, 실시간 API p95 10.36ms였다. 1만 건을 12초 안에 수락하고 실시간 API p95를 50ms 이하로 유지한 회차는 1/4회였다. 100만 건 전체를 20분 안에 수락하는지는 별도 실측이 필요하다.

### 워커 HTTP 호출과 Mock 내부

단위는 호출당 평균 ms다. 전체 왕복은 각 워커 JVM에서 측정한 모든 40,002회다. 다음 열은 응답 헤더 등을 모두 기록한 호출만 포함한다. 서버는 각 요청을 처리한 Mock의 단조 시계로 측정했다. 잠금 보유 시간에는 원장 조회·삽입·파일 동기화가 포함되고, 설정된 응답 지연은 잠금을 해제한 후에 발생한다. 서로 포함되는 열은 합산할 수 없다.

| 회차 | 전체 왕복 | 세부 기록이 완전한 왕복 | Mock 서블릿 | 잠금 대기 | 잠금 보유 | 보유 중 파일 동기화 | 실제 응답 지연 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 7.175 | 6.893 | 5.644 | 1.277 | 2.372 | 1.580 | 1.206 |
| 2 | 4.140 | 4.140 | 3.449 | 0.755 | 1.285 | 0.961 | 1.145 |
| 3 | 4.934 | 4.934 | 4.028 | 0.892 | 1.611 | 1.188 | 1.168 |
| 4 | 2.441 | 2.441 | 2.209 | 0.293 | 0.732 | 0.573 | 1.099 |

HTTP가 가장 빨랐던 4회차와 가장 느렸던 1회차를 비교했다. 세부 기록이 있는 워커 왕복은 평균 4.451ms 늘었고, Mock 서블릿은 3.435ms 늘었다. 수락 잠금 대기와 보유 시간의 증가분은 합쳐 2.623ms였고, 보유 중 파일 동기화의 증가분은 1.006ms였다. 이 차이는 같은 캠페인 집단의 평균에서 계산했으며 워커와 Mock 표본을 개별 요청 ID로 짝짓지는 않았다. 워커 결과 저장 트랜잭션의 대상당 누적 시간도 0.667ms에서 3.456ms로 늘었다.

첫 회차에서는 별도 장애 주입 없이 HTTP 응답 대기 초과가 발생했다. 한 번 호출할 때마다 종료 시점까지 기록하는 워커 추적과 전체 세부 기록을 대조했다. 네 회차에서 클라이언트 세부 기록 2개와 Mock 세부 기록 2개가 누락 또는 상한으로 제외됐다. 클라이언트의 불완전한 호출도 전체 왕복에는 포함했다. 워커별 제외 사유, 전체·부분 표본의 최댓값과 p95, 서버 7개·클라이언트 4개 구간의 분포는 JSON에 담았다.

### 같은 발송 구간의 CPU 대기

CPU 대기 비율은 해당 cgroup에 CPU를 기다리는 실행 가능 작업이 하나 이상 있었던 시간의 비율이다. 예약 시점과 마지막 고유 Mock 수락 시점에 읽은 `cpu.pressure`의 `some total` 차이를 두 측정의 단조 시계 중간점 간격으로 나눴다. CPU 사용량은 `cpu.stat`의 `usage_usec`로 계산한 평균 사용 코어 수다. 앱 cgroup에는 캠페인 워커·Mock·실시간 API·Relay가 함께 들어 있다. [Linux PSI 정의](https://docs.kernel.org/accounting/psi.html) · [cgroup v2 CPU 카운터](https://docs.kernel.org/admin-guide/cgroup-v2.html#cpu-interface-files)

| 회차 | 앱 CPU 대기 | MySQL CPU 대기 | 평균 사용 코어 앱 / MySQL | MySQL 제한 주기 / 전체 주기 | I/O 대기 앱 / MySQL |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 40.11% | 18.47% | 2.13 / 0.79 | 0 / 360 | 1.66% / 7.41% |
| 2 | 21.91% | 9.31% | 1.95 / 0.71 | 0 / 191 | 1.82% / 5.58% |
| 3 | 28.16% | 11.25% | 2.06 / 0.73 | 0 / 242 | 1.99% / 6.21% |
| 4 | 13.11% | 5.79% | 1.61 / 0.60 | 0 / 118 | 2.03% / 4.24% |

네 회차에서 MySQL 자체 CPU 할당량 소진은 0회였다. 시작 카운터는 예약 시각 후 4.46, 3.09, 6.48, 0.92ms에 읽기 시작했고, 종료 카운터는 마지막 수락 후 0.12, 0.07, 0.03, 0.03ms에 읽기 시작했다. 모든 회차에서 시작 읽기는 첫 수락보다 앞섰다. CPU 대기는 파일 동기화나 잠금 대기와 시간상 겹칠 수 있다.

직전 기존→변경→변경→기존 비교 원본에서도 HTTP 왕복이 평균 3.00 → 3.44 → 3.79 → 4.09ms로 늘 때 앱 CPU 대기 비율은 16.42 → 18.99 → 20.85 → 23.62%, MySQL은 7.11 → 8.87 → 8.98 → 9.67%였다. 해당 원본은 첫 주기 표본부터 최종 DB 완료를 관측한 표본까지를 사용했으므로 이번 수락 경계와 범위가 조금 다르다. 직전 원본에는 Mock 내부 세부 시간이 보관되지 않았다. [직전 비교](#캠페인-성공-결과의-조건부-갱신-비교)

관측값은 Mock 수락 잠금·파일 동기화와 공유 CPU 경합을 후속 검증 대상으로 가리킨다. 앱 cgroup 전체의 대기 비율만으로는 Mock과 워커 각각에 지연을 배분할 수 없다. 후속 실험에서 Mock과 워커 각각의 CPU 대기를 측정했다. [역할별 결과](#mock과-캠페인-워커의-cpu-대기-분리-계측)

**정합성과 재현.** 캠페인 40,000건·예열 9,600건·실시간 579건의 MySQL 결과와 파일 원장의 수락 ID 50,179쌍이 일치했다. 전체 HTTP Mock 요청은 50,181회, DB 시도는 50,181건, 멱등 재응답은 2회였다. 유실·중복 수락·DLQ는 0건이었다. Outbox·Kafka 이벤트 1,077개가 대응했고 매회 19개 토픽 파티션의 최종 lag는 0이었다. 원시 파일에서 HTTP 표본·카운터 차이·수락 ID 집계·마지막 오프셋을 별도로 검산했다. 새 JUnit 부하 실험 4회와 Python 검증 테스트 15개가 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML에 기록된 465개는 실패·오류·건너뜀 0개였다. 실험 컨테이너와 네트워크를 정리했다.

직전 조건부 갱신 실험 번들의 시험 소스에 아래 계측 패치를 적용하고 `CampaignDeliveryPilotTest.java`와 `CampaignCpuWindow.java`를 Java 21로 컴파일해 시험 런타임에 추가한다. 기존 시험 클래스 5개의 바이트코드 명령을 대조했고, 워커·공급자·Mock·HTTP 계측기 클래스 90개와 의존 JAR 121개는 직전 번들과 바이트 단위로 일치했다. 같은 합성 ID 파일을 사용해 다음 명령으로 실행한다. [계측 패치](experiments/s9-scheduled-campaign-http-cpu-window.patch) · [카운터 수집](../scripts/experiments/CampaignCpuWindow.java) · [결과 검증](../scripts/experiments/summarize_campaign_http_cpu.py)

```sh
for run in 01 02 03 04; do
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window || exit 1
done
python3 -m scripts.experiments.summarize_campaign_http_cpu runs runtime comparison.json
```

직전 회차의 주기 표본도 검산하려면 집계 명령 뒤에 `--previous 이전실행폴더 이전검증JSON`을 추가한다. 매회 보고서 해시를 이전 검증 JSON과 대조한다.

## Mock과 캠페인 워커의 CPU 대기 분리 계측

2026-12-04 로컬 Docker에서 같은 합성 캠페인 1만 건씩을 발송했다. 첫 네 회차는 기존→분리→분리→기존 순서였다. 워커 JVM 두 개에 컨슈머 각 두 개, Kafka 요청 4파티션 순번 균등 배정, 캠페인 허용량 1,000건/초, 선점·성공 결과 커밋 최대 5건과 기존 결과 SQL을 고정했다. 매회 새 DB·토픽·H2 파일 원장을 만들고 컨슈머당 600건을 예열했다. Mock은 기존 파일 저장 및 `CHECKPOINT SYNC`를 마치고 설정상 1ms 뒤 응답했다. [검증 JSON](experiments/s9-local-isolated-role-cpu-10k-2026-12-04.json)

실행 환경은 Docker Desktop의 Linux 7.0.14-linuxkit aarch64, Eclipse Adoptium 21.0.13.1, MySQL 8.4.8, Kafka 4.0.2, Redis 7.4.11이었다. 모든 역할이 같은 CPU 0–3을 사용했고 MySQL 상한은 2 vCPU였다. 기존에는 Mock·실시간 API·Relay·두 캠페인 워커가 2GiB cgroup 하나에 있었다. 분리 시 코디네이터 896MiB, Mock 256MiB, 워커당 448MiB로 나눴다. 같은 사설 네트워크 네임스페이스에서 기존 루프백 HTTP 연결을 유지했다. 커널의 cgroup inode와 실행 중인 JVM PID, cpuset, quota, weight를 확인했다. 별도 Mock JVM과 역할별 스케줄링 그룹이 생기므로 배치 간 속도 차이에는 두 효과가 함께 들어간다. [Docker 컨테이너 네트워크](https://docs.docker.com/engine/network/#container-networks)

### 수락 속도와 실시간 API

첫·95%·마지막 수락은 예약 시각부터 각각 첫 번째, 9,500번째, 10,000번째 고유 HTTP Mock 수락까지 걸린 초다. 건/초는 10,000을 마지막 수락까지의 시간으로 나눈 값이다. 괄호는 캠페인 발송 중 동시에 보낸 실시간 API 요청 수다.

| 회차 | 배치와 Mock 메모리 | 첫 수락(초) | 95% 수락(초) | 마지막(초) | 평균 건/초 | 실시간 API p95(ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 기존 | 0.109 | 11.425 | 12.023 | 831.72 | 11.86 (59건) |
| 2 | 분리 256MiB | 0.129 | 11.110 | 11.935 | 837.89 | 17.74 (57건) |
| 3 | 분리 256MiB | 0.126 | 11.323 | 11.909 | 839.73 | 13.44 (58건) |
| 4 | 기존 | 0.138 | 12.161 | 13.274 | 753.36 | 14.31 (64건) |

첫 분리 회차에서 Mock 메모리가 상한에 닿으려 한 이벤트가 1,153회 관측됐다. 네 회차를 마친 뒤 코디네이터에서 Mock으로 128MiB를 옮겨 768MiB와 384MiB로 배정하고 두 번 추가 실행했다. 워커당 448MiB, 앱 계열 전체 2GiB 및 JVM 힙 설정은 앞선 분리 조건과 같다.

| 추가 회차 | 배치와 Mock 메모리 | 첫 수락(초) | 95% 수락(초) | 마지막(초) | 평균 건/초 | 실시간 API p95(ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 5 | 분리 384MiB | 0.149 | 12.343 | 13.015 | 768.34 | 19.86 (62건) |
| 6 | 분리 384MiB | 0.114 | 11.430 | 12.008 | 832.77 | 15.29 (58건) |

1만 건 두 회씩 합산한 처리량은 기존 790.60건/초, 분리 256MiB 838.81건/초, 추가 분리 384MiB 799.26건/초였다. 같은 세 조건의 발송 중 실시간 API p95는 12.83ms, 15.26ms, 16.10ms였다. 처리량 합산에는 총 건수와 총 소요 시간을, 실시간 API 합산 p95에는 각 요청의 원표본을 사용했다. 1만 건 12초 및 실시간 API p95 50ms를 함께 달성한 것은 2·3회차였다. 이번 측정 범위는 준비된 1만 건의 Mock 수락이다. 100만 건 전체를 20분 안에 수락하는지는 별도 실측이 필요하다.

### 역할별 CPU·메모리와 HTTP

예약과 마지막 고유 수락 경계에서 동일 JVM의 단조 시계로 각 cgroup의 카운터를 읽었다. CPU 대기는 cgroup 안에서 CPU를 기다린 작업이 하나 이상 있었던 벽시계 시간의 비율이다. 서로 다른 그룹의 대기 시간은 겹칠 수 있다. `memory.events`의 `max`는 커널이 메모리 상한을 넘으려 한 횟수, `sock_throttled`는 해당 그룹 소켓이 제한된 횟수다. [Linux PSI](https://docs.kernel.org/accounting/psi.html) · [Linux cgroup v2 메모리 이벤트](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory-interface-files)

| 분리 회차 | Mock CPU 대기 | 워커 A | 워커 B | 실시간 API·Relay·시험 코디네이터 | MySQL | Mock 메모리 상한 / 소켓 제한 횟수 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 3.91% | 3.44% | 3.04% | 1.32% | 7.13% | 1,153 / 56 |
| 3 | 3.19% | 2.89% | 2.94% | 1.28% | 7.14% | 1,279 / 41 |
| 5 | 4.17% | 3.69% | 3.59% | 1.75% | 9.01% | 684 / 0 |
| 6 | 4.34% | 3.55% | 3.59% | 1.50% | 8.53% | 663 / 0 |

| 분리 회차 | 워커 A / B 완료(건) | A / B 평균 HTTP 왕복(ms) | Mock 내부 평균(ms) | 수락 잠금 대기 / 보유(ms) | 보유 중 파일 동기화(ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2 | 5,000 / 5,000 | 2.563 / 2.566 | 2.297 | 0.305 / 0.731 | 0.562 |
| 3 | 5,000 / 5,000 | 2.663 / 2.645 | 2.417 | 0.332 / 0.782 | 0.562 |
| 5 | 5,000 / 5,000 | 2.824 / 2.808 | 2.517 | 0.409 / 0.858 | 0.662 |
| 6 | 5,000 / 5,000 | 2.633 / 2.638 | 2.353 | 0.322 / 0.784 | 0.597 |

기존 배치에서는 앱 그룹 전체의 CPU 대기가 1·4회차에 13.74 / 16.37%였다. 분리 회차와 같은 단위여도 대상 프로세스 집합이 다르다. MySQL의 CPU 제한 주기는 여섯 회차 합계 0회였고 계측 그룹의 OOM 종료는 0회였다. 워커 HTTP 왕복은 타임아웃이 발생한 호출도 집계하고, Mock 내부 시간은 서버 쪽 세부 기록이 있는 호출에서 계산한다. 그룹별 평균 사용 코어·I/O 대기, CPU 시작·종료 경계 오차, HTTP 표본 누락 사유는 검증 JSON에 있다.

분리 네 회차에서 Mock CPU 대기는 3.19–4.34%, 두 워커는 2.89–3.69%였고, 워커는 매회 각각 5,000건을 완료했다. 같은 구간 MySQL의 CPU 대기는 7.13–9.01%였다. 256MiB 두 회차와 384MiB 두 회차를 합치면 Mock 메모리 상한 이벤트는 2,432회에서 1,347회로, 소켓 제한은 97회에서 0회로 줄었다. 384MiB 회차의 처리량은 768.34건/초와 832.77건/초였다. 메모리 상한 이벤트가 재현된 것은 확인했고, 회차별 변동과 순서 효과가 있는 이 비교만으로 메모리 배정이 속도 차이를 일으켰다고 단정하기는 어렵다. 후속 실험에서 같은 발송 구간의 Mock 메모리 구성과 직접 페이지 회수를 측정했다. [메모리 실측](#mock-메모리-상한과-직접-페이지-회수)

### 정합성 및 재현

측정 캠페인 60,000건, 예열 14,400건, 실시간 658건을 전수 대조했다. 예열·실시간을 포함해 MySQL과 Mock 파일 원장의 수락 ID 75,058쌍이 일치했다. 추가 발송 시도는 0건, 기존 수락 ID 재응답은 0회였고 유실·중복 수락·최종 Kafka lag는 0건이었다. Outbox와 Kafka의 이벤트 1,402개를 비교했고 매회 19개 토픽 파티션의 오프셋이 끝까지 커밋됐다. 여섯 회차 모두 DLQ 0건이었다. 새 부하 JUnit 6회와 Python 검증 19개가 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML 465개에서 실패·오류·건너뜀은 0개였다. 실험 전용 컨테이너·네트워크·볼륨을 제거했다.

직전 HTTP·CPU 계측 런타임의 시험 소스에 분리 패치를 적용한다. 패치 대상은 `CampaignDeliveryPilotTest`, `CampaignWorkerProcesses`, `WarmHttpTimings`다. 세 소스와 `IsolatedCampaignMock`, `CampaignCpuWindow`, `UnforcedCampaignEvidence`를 기존 `classes`와 `lib/*`를 클래스패스로 사용해 Java 21로 컴파일하고 복사한 런타임에 덮어쓴다. 직전 소스의 클래스 10개를 디스어셈블해 기존 런타임과 대조했다. Mock·공급자·워커 클래스 82개와 의존 JAR 121개가 바이트 단위로 동일했다. [계측 패치](experiments/s9-scheduled-campaign-isolated-roles.patch) · [분리 실행 도구](../scripts/run_shared_cpu_comparison.py) · [역할별 검증](../scripts/experiments/summarize_campaign_role_cpu.py)

```sh
for run in 01 02 03 04 05 06; do
  set --
  case "$run" in
    02|03) set -- --isolated-roles ;;
    05|06) set -- --isolated-roles --isolated-mock-memory-mib 384 ;;
  esac
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window "$@" || exit 1
done
python3 -m scripts.experiments.summarize_campaign_role_cpu runs runtime comparison.json --memory-rechecks
```

## Mock 메모리 상한과 직접 페이지 회수

2026-12-04 로컬 Linux Docker에서 합성 캠페인 1만 건을 미리 준비하고 Mock 메모리 한도를 256→384→384→256MiB로 바꿔 네 차례 보냈다. 같은 4 vCPU(0–3), Kafka 4파티션·4컨슈머, 워커 JVM 2개, `campaign-flexible`, 최대 5건 결과 커밋을 사용했다. 앱 계열 메모리는 총 2GiB로 고정했다. Mock에 128MiB를 더 주는 회차에는 코디네이터가 896MiB에서 768MiB가 되고 워커 두 개는 각각 448MiB를 유지한다. Mock은 매회 `-Xms64m -Xmx128m`, 정상 응답 지연 1ms와 파일 기반 H2 멱등성 원장의 `CHECKPOINT SYNC`를 사용했다. [직전 역할별 계측](#mock과-캠페인-워커의-cpu-대기-분리-계측)

| 회차 | Mock(MiB) | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 평균 건/초 | 실시간 API p95(ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 0.343 | 26.573 | 27.523 | 363.33 | 53.21 (120건) |
| 2 | 384 | 0.172 | 16.326 | 16.995 | 588.40 | 41.00 (79건) |
| 3 | 384 | 0.134 | 16.834 | 17.855 | 560.07 | 23.43 (83건) |
| 4 | 256 | 0.158 | 15.983 | 16.770 | 596.31 | 20.65 (79건) |

1만 건 두 회씩 합산한 수락 속도는 256MiB 451.54건/초, 384MiB 573.88건/초였다. 같은 조건에서 발송 중 실시간 API의 합산 p95는 각각 49.74ms와 25.91ms였다. 평균 처리량은 총 수락 건수를 예약 시각부터 마지막 고유 수락까지 걸린 시간의 합으로 나눴다. 실시간 API p95는 발송 중 요청의 원표본을 합쳐 계산했다. 100만 건·20분에 필요한 평균은 833.33건/초이며, 1만 건의 대응 기준은 마지막 수락 12초 이내와 실시간 API p95 50ms 이내다. 두 기준을 동시에 통과한 회차는 없었다.

### 상한에 도달했을 때의 메모리 구성

| 회차 | 전체 중앙값(MiB) | 익명 중앙값(MiB) | 파일 중앙값(MiB) | 소켓 중앙값 / 관측 최대(KiB) | 스왑 시작 → 종료(MiB) | 상한 / 소켓 제한(회) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 255.9 | 239.7 | 11.4 | 0 / 16 | 36.6 → 107.1 | 1,498 / 29 |
| 2 | 383.9 | 311.7 | 68.1 | 0 / 12 | 0.0 → 0.0 | 944 / 0 |
| 3 | 383.9 | 336.9 | 43.2 | 0 / 8 | 0.0 → 0.0 | 863 / 0 |
| 4 | 255.9 | 249.1 | 0.3 | 0 / 12 | 1.0 → 81.5 | 1,317 / 66 |

네 회차의 발송 구간 안에 들어온 주기 표본은 각각 264 / 166 / 174 / 164개였다. 두 판독의 처음부터 끝까지 500ms를 넘은 구간은 1개로 559.2ms였다. 상한 이벤트 4,622개 중 4,617개가 500ms 이내 구간에 들어왔다. 표의 익명 메모리·파일·소켓 중앙값은 그 안에서 상한 이벤트가 증가한 구간의 끝 표본으로 계산했다. 경계 누적 차에는 긴 구간의 이벤트도 포함된다. 경계 판독 자체는 최대 37.2ms 걸렸다. 커널이 메모리를 할당한 바로 그 순간의 값은 표본 사이에서 달라질 수 있다.

| 회차 | 프로세스 익명 RSS(MiB) | JVM 사용 힙(MiB) | JVM 커밋 힙(MiB) | JVM 사용 비힙(MiB) | H2 파일 길이(MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 227.6 → 240.3 | 46.3 → 45.6 | 61.9 → 81.8 | 83.9 → 80.4 | 43.8 → 210.9 |
| 2 | 247.6 → 316.0 | 45.4 → 48.8 | 61.9 → 81.4 | 83.1 → 80.1 | 43.4 → 215.2 |
| 3 | 252.2 → 320.6 | 46.7 → 56.7 | 61.9 → 80.9 | 83.8 → 80.6 | 43.3 → 215.5 |
| 4 | 245.7 → 249.9 | 45.7 → 47.2 | 61.9 → 81.0 | 82.4 → 79.3 | 43.3 → 215.0 |

프로세스·JVM 표에는 예약 직후 첫 수락 전과 마지막 고유 수락 직후에 Mock JVM이 직접 읽은 값을 적었다. 익명 RSS에는 JVM 힙 및 기타 익명 매핑이 포함돼 힙과 더하면 중복된다. cgroup의 파일 메모리는 그룹 전체 파일 캐시를 가리킨다. H2 파일 길이는 저장된 파일의 논리적 크기라서 H2에 속하는 상주 캐시량은 이 값만으로 식별할 수 없다. `memory.peak`는 예열을 포함한 컨테이너 수명 최대치라서 발송 중 관측 최댓값을 별도 계산했다. [Linux cgroup v2 메모리 통계](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory-interface-files) · [Java 21 MemoryMXBean](https://docs.oracle.com/en/java/javase/21/docs/api/java.management/java/lang/management/MemoryMXBean.html)

| 회차 | 직접 스캔 / 회수(페이지) | 직접 회수(MiB) | 파일 재참조(refault) | 주요 페이지 폴트 | 메모리 일부 대기(ms, 구간 %) | 전체 대기(ms, 구간 %) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 241,056 / 92,846 | 362.7 | 5,140 | 14,642 | 109.0 (0.40%) | 100.4 (0.36%) |
| 2 | 46,030 / 46,026 | 179.8 | 71 | 0 | 11.4 (0.07%) | 11.1 (0.07%) |
| 3 | 40,904 / 40,900 | 159.8 | 56 | 0 | 10.9 (0.06%) | 10.8 (0.06%) |
| 4 | 199,429 / 83,212 | 325.0 | 4,737 | 9,326 | 59.7 (0.36%) | 57.3 (0.34%) |

페이지 회수량은 경계의 `pgsteal_direct` 차이에 게스트 커널 페이지 크기 4,096바이트를 곱했다. 회수량은 같은 메모리가 여러 번 회수될 수 있는 누적값이다. PSI 일부 대기는 Mock 그룹의 한 작업 이상이, 전체 대기는 유휴 상태가 아닌 작업 모두가 동시에 메모리를 기다린 시간이다. 두 시간은 겹친다. [Linux PSI](https://docs.kernel.org/accounting/psi.html)

상한 이벤트가 난 짧은 구간의 익명 메모리 중앙값은 256MiB 두 회차에서 239.7·249.1MiB였다. 같은 구간의 파일 캐시 중앙값은 11.4·0.3MiB였고 발송 종료 시 스왑은 107.1·81.5MiB였다. 384MiB 두 회차에서는 스왑이 전 표본에서 0이었고 직접 회수량도 159.8–179.8MiB로 줄었다. 마지막 256MiB 회차가 네 회차 중 가장 빨라 발송 시간에는 메모리 여유 외의 요인도 살펴볼 필요가 있다. 후속 실험에서 384MiB로 고정해 메모리 계측을 켜고 끈 회차를 비교했다. [계측 비교 결과](#384mib-고정-mock-메모리-계측-비교)

### 수락 ID 검증과 재현

측정 캠페인 40,000건, 예열 9,600건, 실시간 561건을 합쳐 MySQL과 H2의 수락 ID 50,161쌍이 일치했다. 추가 시도 0건, 같은 수락 ID 재응답 0회였고 유실·중복 수락·DLQ·최종 Kafka lag는 모두 0건이었다. Outbox 이벤트 1,057개를 Kafka와 전수 대조했고 회차별 19개 파티션에서 커밋 오프셋이 끝까지 따라왔다. 워커는 매회 각각 5,000건을 완료했다. 새 부하 JUnit 4회와 Python 검증 24개를 실행했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML에 기록된 테스트 465건에서 실패·오류·건너뜀은 0건이었다. 실험 라벨의 컨테이너·네트워크·볼륨이 0개인 것도 확인했다.

이 계측은 `memory.peak`, 메모리 PSI와 `sock_throttled`를 제공하는 cgroup v2에서 실행했다. 직전 역할별 계측 소스에 아래 패치를 적용해 `CampaignDeliveryPilotTest`와 `CampaignCpuWindow`를 수정하고 `MockMemoryProfile.java`를 함께 Java 21로 컴파일한다. Mock·공급자·워커 클래스 82개와 의존 JAR 121개가 직전 실험과 바이트 단위로 동일한지 확인했다. 코디네이터는 읽기 전용 cgroup에서 고정 지연 100ms로 표본을 모아 발송이 끝난 뒤 파일에 저장한다. 원시 측정 파일과 워커 트레이스의 SHA-256은 검증 JSON에 있다. [계측 패치](experiments/s9-scheduled-campaign-mock-memory.patch) · [메모리 수집 코드](../scripts/experiments/MockMemoryProfile.java) · [결과 검증 코드](../scripts/experiments/summarize_mock_memory.py) · [실측 JSON](experiments/s9-local-mock-memory-10k-2026-12-04.json)

```sh
for run in 01 02 03 04; do
  case "$run" in
    01|04) memory=256 ;;
    02|03) memory=384 ;;
  esac
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib "$memory" --mock-memory-profile || exit 1
done
python3 -m scripts.experiments.summarize_mock_memory runs runtime mock-memory.json
```

## 384MiB 고정 Mock 메모리 계측 비교

2026-12-04 로컬 Linux Docker에서 준비된 합성 캠페인 1만 건을 회차마다 새로 보냈다. 네 회차 모두 CPU 0–3을 공유하고, 한 MySQL 인스턴스와 Kafka 4파티션·4컨슈머, `campaign-flexible`, 최대 5건 결과 커밋을 사용했다. 코디네이터 768MiB, Mock 384MiB, 워커 JVM 2개 각 448MiB로 앱 계열 총 2GiB를 고정했다. Mock의 JVM 힙 옵션은 `-Xms64m -Xmx128m`였고 수락 전 H2 파일 원장에 `CHECKPOINT SYNC`를 수행했다. 직전 실험과 같은 런타임(클래스 디렉터리 파일 376개·JAR 121개)을 사용했다. 네 회차에서 바꾼 실행 옵션은 `--mock-memory-profile` 하나였다. [직전 메모리 실험](#mock-메모리-상한과-직접-페이지-회수)

| 회차 | 메모리 계측 | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 평균 건/초 | 실시간 API p95(ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 끔 | 0.176 | 12.168 | 12.862 | 777.50 | 16.68 (62건) |
| 2 | 켬 | 0.203 | 13.944 | 14.678 | 681.31 | 38.68 (68건) |
| 3 | 켬 | 0.140 | 13.185 | 14.108 | 708.81 | 19.36 (67건) |
| 4 | 끔 | 0.184 | 11.571 | 12.214 | 818.75 | 12.56 (59건) |

각 조건 2회씩 합산하면 평균 수락 속도는 계측 끔 797.59건/초, 켬 694.78건/초였다. 발송 중 실시간 API의 합산 p95는 각각 15.63ms(121건)와 34.21ms(135건)였다. 처리량은 두 회차의 총 2만 건을 예약 시각부터 마지막 고유 수락까지 걸린 시간의 합으로 나눴다. 실시간 API p95는 두 회차의 혼합 부하 구간 요청 원표본을 모아 구했다. 1만 건 마지막 수락 12초 이내와 실시간 API p95 50ms 이내를 함께 충족한 횟수는 끔 0/2회, 켬 0/2회였다. 네 회차의 실시간 API p95가 모두 50ms 이내였다. 가장 빠른 4회차도 마지막 수락이 12.214초여서 12초를 0.214초 초과했다. 장기 목표인 100만 건·20분에 필요한 평균은 833.33건/초다.

### 순서에 따른 차이

아래 차이는 각 쌍에서 계측을 켠 값에서 끈 값을 뺀 수치다. 양수이면 계측을 켠 쪽에서 더 오래 걸렸다.

| 계측 끔 회차 / 켬 회차 | 마지막 수락 차이(초) | 끔 대비 변화 | 95% 수락 차이(초) | 실시간 API p95 차이(ms) |
| --- | ---: | ---: | ---: | ---: |
| 1 / 2 | +1.816 | +14.12% | +1.776 | +22.00 |
| 4 / 3 | +1.894 | +15.51% | +1.614 | +6.80 |

두 회차씩 평균을 내면 마지막 수락은 끔 12.538초, 켬 14.393초로 켬 회차가 평균 1.855초(14.80%) 더 걸렸다. 두 조건을 각각 두 번 측정한 로컬 결과다.

### 어느 측정이 달라졌나

양쪽에서 기존 HTTP·CPU·DB 트레이스를 계속 기록했다. 메모리 계측을 켠 회차에는 Mock JVM의 시작·종료 메모리 판독과 코디네이터의 100ms 고정 지연 표본 수집이 함께 켜진다. 끈 회차에는 추가 경계 필드와 주기 표본 파일이 모두 없는 것을 확인했다. 마지막 고유 수락 시각은 종료 경계 판독 직전에 기록되므로 종료 판독 시간은 마지막 수락까지 걸린 시간에 포함되지 않는다. [실험용 계측 패치](experiments/s9-scheduled-campaign-mock-memory.patch) · [메모리 수집 코드](../scripts/experiments/MockMemoryProfile.java)

| 회차 | 발송 중 주기 표본(개) | 시작 / 종료 경계 판독(ms) | 워커 HTTP 왕복 평균(ms) | Mock 수락 잠금 대기 평균(ms) | 잠금 중 H2 동기화 평균(ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 미수집 | 31.22 / 2.13 | 2.778 | 0.368 | 0.612 |
| 2 | 141 | 33.40 / 2.25 | 3.095 | 0.451 | 0.684 |
| 3 | 137 | 20.43 / 3.55 | 3.005 | 0.394 | 0.719 |
| 4 | 미수집 | 29.65 / 1.45 | 2.640 | 0.352 | 0.569 |

워커가 관찰한 HTTP 왕복 평균은 계측을 끈 회차에서 2.64–2.78ms, 켠 회차에서 3.01–3.10ms였다. 현재 비교에는 경계 판독과 주기 수집의 영향이 함께 들어 있다. 후속 실험에서 384MiB를 유지하고 100ms 주기 수집의 영향을 따로 비교했다. [주기 수집 결과](#mock-메모리의-100ms-주기-수집-비교)

### 정합성과 재현

측정 캠페인 40,000건, 예열 9,600건, 실시간 456건의 MySQL 발송 기록과 H2 수락 ID 50,056쌍이 일치했다. 추가 발송 시도는 0건, 같은 수락 ID 재응답은 0회였고 유실·중복 수락·최종 실패(DLQ)·최종 Kafka lag는 0건이었다. 매회 두 워커가 각각 5,000건씩 완료했다. Outbox 이벤트 952개를 Kafka 레코드와 전수 대조했고 네 회차 모두 19개 토픽 파티션에서 최종 커밋 오프셋이 끝에 도달했다. 부하 JUnit 4회와 Python 검증 27개를 새로 실행해 모두 통과했다. 기존 메모리 용량 비교의 원시 기록도 다시 집계해 기존 JSON과 바이트 단위로 일치하는지 확인했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML에 기록된 테스트 465건의 실패·오류·건너뜀은 모두 0건이었다. 실험 라벨이 붙은 Docker 컨테이너·네트워크·볼륨은 0개였다. [검증 JSON](experiments/s9-local-mock-memory-toggle-10k-2026-12-04.json) · [회차 비교 코드](../scripts/experiments/summarize_mock_memory.py)

```sh
for run in 01 02 03 04; do
  set --
  case "$run" in 02|03) set -- --mock-memory-profile ;; esac
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 "$@" || exit 1
done
python3 -m scripts.experiments.summarize_mock_memory runs runtime comparison.json --compare-profile
```

## Mock 메모리의 100ms 주기 수집 비교

12월 04일 23:59부터 12월 05일 00:11까지(KST) 로컬 Docker에서 새 합성 캠페인 1만 건씩 네 차례 실행했다. 매회 Mock JVM은 첫 수락 전과 마지막 고유 수락 직후에 같은 메모리 항목을 읽었다. 2·3회차에는 코디네이터가 Mock의 cgroup·프로세스 메모리를 100ms 고정 지연으로 추가 수집했다. 모든 회차에서 같은 Java 21 런타임(클래스 디렉터리 파일 376개·의존 JAR 121개)을 썼다. Mock과 워커에 전달한 실험 옵션이 일치하고, 코디네이터의 옵션에서 주기 수집의 활성화 여부만 달라졌음을 비교했다. [직전 전체 계측 유무 비교](#384mib-고정-mock-메모리-계측-비교)

CPU 0–3, Kafka 4파티션·4컨슈머(워커 JVM당 2개), 공유 MySQL, `campaign-flexible`, 최대 5건 결과 커밋을 고정했다. 앱 계열 총 2GiB 중 코디네이터 768MiB, Mock 384MiB, 워커 각 448MiB를 배정했다. Mock 힙은 `-Xms64m -Xmx128m`이고, 수락을 반환하기 전 파일 원장에 H2 `CHECKPOINT SYNC`를 수행했다.

| 회차 | 메모리 계측 | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 평균 건/초 | 실시간 API p95(ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 경계만 | 0.185 | 16.606 | 17.282 | 578.65 | 19.60 (80건) |
| 2 | 경계+주기 | 0.132 | 15.690 | 16.334 | 612.21 | 24.31 (77건) |
| 3 | 경계+주기 | 0.159 | 11.059 | 11.733 | 852.33 | 11.76 (57건) |
| 4 | 경계만 | 0.136 | 11.870 | 12.574 | 795.28 | 16.78 (61건) |

조건별 두 회차를 합친 수락 속도는 경계만 669.89건/초, 주기 수집 추가 712.59건/초였다. 각 조건의 실시간 API 합산 p95는 19.24ms(141건), 19.76ms(134건)였다. 처리량은 두 회차의 총 2만 건을 예약 시각부터 마지막 고유 수락까지 걸린 시간의 합으로 나눴다. API p95는 발송 중 요청의 원표본을 합쳐 계산했다. 1만 건 마지막 수락 12초 이내와 실시간 API p95 50ms 이내를 함께 통과한 회차는 경계만 0/2회, 주기 수집 추가 1/2회였다. 100만 건·20분에 필요한 평균은 833.33건/초다.

### 주기 수집을 추가했을 때의 차이

인접 두 회차를 한 쌍으로 비교했다. 아래 차이는 주기 수집을 추가한 값에서 경계만 측정한 값을 뺀 것이다. 양수이면 주기 수집을 켠 회차가 더 오래 걸렸다.

| 경계만 회차 / 주기 추가 회차 | 마지막 수락 차이(초) | 경계만 대비 변화 | 95% 수락 차이(초) | API p95 차이(ms) |
| --- | ---: | ---: | ---: | ---: |
| 1 / 2 | -0.947 | -5.48% | -0.916 | +4.71 |
| 4 / 3 | -0.842 | -6.69% | -0.811 | -5.02 |

1만 건 마지막 수락의 조건별 평균은 경계만 14.928초, 주기 추가 14.033초였다. 100ms 수집을 켠 회차가 인접한 비교에서 각각 0.947초와 0.842초 빨랐다. 같은 설정을 반복했을 때도 4.60~4.71초 차이가 나서 주기 수집 자체의 속도 효과를 확정하기는 어렵다.

| 회차 | 발송 중 주기 표본(개) | 경계 판독 시작 / 종료(ms) | 코디네이터 사용자 / 커널 CPU(ms) | Mock 스왑 시작 → 종료(MiB) | 워커 HTTP 왕복 / H2 동기화 평균(ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 미수집 | 22.63 / 2.51 | 2517 / 232 | 0.0 → 13.8 | 3.821 / 0.881 |
| 2 | 160 | 15.87 / 4.08 | 2530 / 245 | 0.0 → 0.0 | 3.641 / 0.829 |
| 3 | 117 | 13.86 / 1.42 | 1102 / 143 | 0.0 → 0.0 | 2.471 / 0.555 |
| 4 | 미수집 | 32.53 / 1.30 | 1116 / 156 | 0.0 → 0.0 | 2.708 / 0.612 |

코디네이터 CPU 시간에는 실시간 API와 캠페인 Relay 작업도 포함된다. 스왑은 네 회차에서 같은 두 시점의 값을 비교했다. 종료 경계 판독은 마지막 수락 시각을 기록한 뒤 시작된다.

### 같은 설정에서 4.60초 차이가 난 구간

주기 수집을 켠 2·3회차의 워커 기록을 예약 시각부터 마지막 고유 수락까지 맞췄다. 같은 1만 건에서 HTTP 왕복과 워커의 DB 커밋이 모두 짧아졌다.

| 지표 | 2회차 | 3회차 |
| --- | ---: | ---: |
| 워커 HTTP 왕복 평균 | 3.641ms | 2.471ms |
| Mock 수락 잠금 대기 / H2 파일 동기화 평균 | 0.626 / 0.829ms | 0.294 / 0.555ms |
| 동시에 진행 중인 HTTP 호출이 0~3개였던 시간 | 13.231초 | 10.018초 |
| 그중 하나 이상의 워커 DB 트랜잭션과 겹친 시간 | 12.647초 | 8.874초 |
| Redis 허가 전 DB 상태 확인 트랜잭션 수 | 10,000회 | 10,016회 |
| 허가 후 선점 / 성공 결과 저장의 JDBC 커밋 p95 | 4.311 / 4.097ms | 2.588 / 2.422ms |

동시 호출 수와 DB가 겹친 시간은 두 워커의 구간을 벽시계 위에서 합쳐 구했다. 선점과 결과 저장 p95는 각 단계의 실제 JDBC 커밋 한 번에 걸린 시간이다. HTTP와 DB 처리는 서로 겹칠 수 있어 각 시간 차이를 더해 전체 차이의 원인으로 돌릴 수 없다. [워커 구간 집계기](../scripts/experiments/summarize_worker_window.py)

후속 실험에서 Redis 허가 전 DB 확인을 단건과 최대 5건으로 비교했다. [비교 결과](#캠페인-워커의-redis-허가-전-db-상태-확인)

### 검증과 재현

캠페인 40,000건, 예열 9,600건, 실시간 475건을 포함해 MySQL 발송 기록과 H2 원장의 수락 ID 50,075쌍이 일치했다. 추가 발송 시도 0건, 동일 수락 ID 재응답 0회였고 유실·중복 수락·DLQ·최종 Kafka lag는 0건이었다. 매회 두 캠페인 워커가 각각 5,000건을 완료했다. Outbox 이벤트 971개를 Kafka 기록과 대조했고 회차별 19개 파티션에서 커밋 오프셋이 끝까지 도달했다. 새 JUnit 부하 실험 4회와 Python 검증 테스트 30개가 통과했다. 이전 두 비교 결과와 이번 결과를 각각 다시 생성해 파일 내용이 일치하는지 확인했다. 기본 Gradle 테스트는 `UP-TO-DATE`였으며 기존 XML 465개 테스트의 실패·오류·건너뜀은 0개였다. 종료 후 실험용 컨테이너·네트워크·볼륨이 모두 0개임을 확인했다. [실측 JSON](experiments/s9-local-mock-memory-boundaries-10k-2026-12-05.json) · [실행 도구](../scripts/run_shared_cpu_comparison.py) · [검증 코드](../scripts/experiments/summarize_mock_memory.py)

```sh
for run in 01 02 03 04; do
  case "$run" in
    01|04) mode=--mock-memory-boundaries-only ;;
    02|03) mode=--mock-memory-profile ;;
  esac
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 "$mode" || exit 1
done
python3 -m scripts.experiments.summarize_mock_memory runs runtime comparison.json --compare-periodic
for run in 02 03; do
  python3 -m scripts.experiments.summarize_worker_window "runs/$run"/01-* runtime "worker-$run.json" || exit 1
done
```

## 캠페인 워커의 Redis 허가 전 DB 상태 확인

2026-12-05 로컬 Docker에서 미리 준비한 캠페인 1만 건을 단건 → 최대 5건 → 최대 5건 → 단건 순으로 발송했다. Redis 허가 전에 워커가 같은 이벤트의 대기 대상을 어떻게 확인하는지만 바꿨다. 직전 실험에서 이 단계에 1만 건당 10,000~10,016회의 트랜잭션이 관측됐다. [이전 워커 구간 분석](#같은-설정에서-460초-차이가-난-구간)

### 사전 확인과 실제 선점

기본값은 단건이다. `campaign-flexible`의 캠페인 HTTP 경로에서 Redis가 활성화되고 회로 차단기가 꺼져 있을 때 `app.worker.campaign-precheck-batch-enabled=true`로 비교할 수 있다. 최대 다섯 대상의 알림·작업 ID 쌍, 이벤트 소속, 재시도 세대, 대기 상태, 남은 시도 횟수를 한 번의 읽기 트랜잭션에서 확인한다. 모두 일치하면 각 대상에 대해 Redis 허가를 받고, 그 후 원래의 잠금 선점 경로에서 현재 상태·소유권을 재검증한다. 하나라도 일치하지 않으면 그 묶음은 기존 단건 경로로 돌아가 만료된 임대·시도 소진·재전달을 처리한다. Redis 요청과 HTTP 호출은 DB 트랜잭션이 종료된 뒤 실행한다. [구현](../src/main/java/dev/jinhyeon/notificationlab/worker/WorkerStore.java) · [MySQL 8.4 일관 읽기](https://dev.mysql.com/doc/refman/8.4/en/innodb-consistent-read.html) · [MySQL 8.4 잠금 읽기](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)

### 1만 건 수락과 실시간 API

CPU 0–3, 요청 4파티션, 캠페인 워커 JVM 두 개에 컨슈머 각 두 개, 공유 MySQL 8.4.8, 초당 1,000건 캠페인 Redis 예산, 허가 후 선점·성공 결과 커밋 최대 5건을 고정했다. 파일 저장형 HTTP Mock은 수락 전 H2 `CHECKPOINT SYNC`를 수행하고 설정상 1ms 뒤 응답했다. 매회 새 DB와 원장에서 2,400건을 예열했다. 코디네이터 768MiB, Mock 384MiB, 워커 각 448MiB였고 Mock 메모리는 네 회차 모두 발송 시작·종료 때만 읽었다.

| 회차 | 허가 전 확인 | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 평균 건/초 | 실시간 API p95(ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 단건 | 0.141 | 11.594 | 12.246 | 816.60 | 21.44 (59건) |
| 2 | 최대 5건 | 0.126 | 11.913 | 12.679 | 788.70 | 16.35 (61건) |
| 3 | 최대 5건 | 0.123 | 11.074 | 11.896 | 840.62 | 11.73 (57건) |
| 4 | 단건 | 0.153 | 11.786 | 12.689 | 788.08 | 17.36 (61건) |

캠페인 2만 건씩 합산하면 허가 전 DB 커밋은 20,030회에서 4,037회로 79.8% 줄었다. 단건·묶음의 수락 속도는 각각 802.08·813.83건/초였다. 처리량은 2만 건을 두 회차의 예약 시각부터 마지막 고유 수락까지 걸린 시간의 합으로 나눴다. 같은 조건의 실시간 요청 원표본을 합친 p95는 단건 17.36ms(120건), 묶음 15.40ms(118건)였다. 마지막 수락 12초 이내와 발송 중 실시간 API p95 50ms 이내를 함께 만족한 횟수는 단건 0/2회, 묶음 1/2회였다. 100만 건을 20분에 수락하려면 평균 약 833.33건/초가 필요하다.

### 실제 DB 작업과 Redis 허가

| 회차 | 허가 전 JDBC 커밋 / SQL 실행(회) | 허가 전 트랜잭션 누적(초) | 허가 전 트랜잭션 p95(ms) | 허가 후 선점 / 성공 결과 커밋(회) | 캠페인 Redis 허가(회) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 10,017 / 30,051 | 3.767 | 0.663 | 2,016 / 2,016 | 10,000 |
| 2 | 2,013 / 2,013 | 1.181 | 1.140 | 2,013 / 2,013 | 10,000 |
| 3 | 2,024 / 2,024 | 1.065 | 0.931 | 2,023 / 2,023 | 10,000 |
| 4 | 10,013 / 30,039 | 3.940 | 0.762 | 2,012 / 2,012 | 10,000 |

커밋은 워커의 실제 JDBC 커밋 호출, SQL은 JDBC 실행기에서 기록한 애플리케이션 문장을 셌다. 허가 전 SQL 실행은 조건별 2만 건에 60,090회와 4,037회였다. 허가 후 선점 SQL은 1만 건당 52,012~52,023회, 결과 저장 SQL은 매회 40,000회였다. 묶음 확인 회차의 허가 전 트랜잭션은 누적 1.065~1.181초였고, 허가 후 선점은 7.200~8.350초, 결과 저장은 6.803~7.868초였다. 이 누적값은 두 워커의 병렬 작업을 더한 시간이다. 인접한 두 쌍에서 묶음과 단건의 마지막 수락 시간 차이(묶음−단건)는 각각 +0.433초와 -0.793초였다. 두 조건의 합산 처리량 차이는 +1.47%였고 순서를 바꾸자 마지막 수락 시간 차이의 방향도 바뀌었다. 묶음 확인은 선택 옵션으로 유지한다. 후속 실험에서 단건과 묶음을 10만 건씩 발송했다. [10만 건 비교](#허가-전-db-확인-방식별-예약-캠페인-10만-건)

### 정합성과 재현

측정 캠페인 40,000건·예열 9,600건·실시간 438건의 MySQL 발송 기록과 H2 수락 ID 50,038쌍이 일치했다. 발송 시도 50,038건, 기존 수락 ID 재응답 0회였다. 유실·중복 수락·DLQ·최종 Kafka lag는 모두 0건이었다. Outbox 이벤트 934개를 Kafka 기록과 대조했고 매회 19개 토픽 파티션에서 마지막 커밋 오프셋이 끝 오프셋과 일치했다. 캠페인 Redis 허가는 총 40,000회였다. 새 로컬 부하 JUnit 4회와 Python 검증 테스트 30개가 통과했다. 커밋 후보만 적용한 별도 소스에서 실제 MySQL·Kafka·Redis로 이벤트 소속·묶음 상한, 시도 소진, 선점 직전 다른 워커의 완료, Redis 예산 키 삭제·복원를 다룬 테스트 4개를 실행해 모두 통과했다. 현재 작업 폴더에서 기본 Gradle 테스트 469개가 새로 실행돼 실패·오류·건너뜀 0개로 통과했다. 작업 폴더의 허가 후 묶음 선점 경로에서도 새 옵션을 켜고 Redis 허가 부족 시 진행, 경쟁 워커의 임대 보호, 이전 이벤트의 재시도 인계를 다룬 기존 테스트 3개를 별도로 새로 실행해 통과했다. 실험 종료 후 전용 컨테이너·네트워크·볼륨은 0개였다.

동일한 JDK 21 런타임에 새 옵션과 JDBC 계측을 넣은 뒤 두 조건에서 같은 바이너리를 사용했다. 이전 런타임의 클래스 23개와 재컴파일한 기준 코드의 명령을 대조했고 의존 JAR 121개는 동일했다. 직전 실험용 소스의 `NotificationWorker`, `WorkerStore`, `DeliveryTiming`에 실험 패치를 적용하고 저장소의 `CampaignPermitPrecheck.java`와 함께 컴파일한다. [실험 패치](experiments/s9-scheduled-campaign-precheck-batch.patch) · [검증 JSON](experiments/s9-local-campaign-precheck-10k-2026-12-05.json) · [회차 집계기](../scripts/experiments/compare_campaign_prechecks.py)

```sh
for run in 01 02 03 04; do
  case "$run" in
    01|04) batch=false ;;
    02|03) batch=true ;;
  esac
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 \
    --mock-memory-boundaries-only --campaign-precheck-batch "$batch" || exit 1
done
python3 -m scripts.experiments.compare_campaign_prechecks runs runtime comparison.json
```

## 허가 전 DB 확인 방식별 예약 캠페인 10만 건

2026-12-05에 단건 → 최대 5건 묶음 순서로 각각 한 번 측정했다. 예약 시각부터 100,000번째 고유 HTTP Mock 수락까지 120초 이하, 같은 캠페인을 처리하는 동안 실시간 접수 API의 클라이언트 p95가 50ms 이하인지를 회차별로 판정했다. 두 회차 모두 두 기준을 함께 충족하지 못했다.

| 허가 전 DB 확인 | 첫 수락(초) | 95,000번째(초) | 마지막(초) | 평균 수락(건/초) | 실시간 API 표본 | API p95(ms) | 허가 전 DB 커밋 | 두 기준 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 단건 | 0.122 | 113.132 | 120.480 | 830.01 | 586 | 9.47 | 100,362 | 미충족 |
| 최대 5건 | 0.269 | 120.470 | 129.598 | 771.62 | 628 | 11.00 | 20,278 | 미충족 |

로컬 Docker의 동일한 4 vCPU에 요청 파티션 4개, 워커 JVM 2개와 JVM당 컨슈머 2개, MySQL 2 vCPU, HTTP Mock 384MiB를 배정했다. 매회 새 MySQL·Kafka·Redis·H2에서 합성 대상 10만 건을 미리 준비했다. 사전 적재는 단건 24.57초, 묶음 25.32초였다. 각 컨슈머가 예열 600건을 마치고 실시간 기준선 50건의 처리가 끝난 뒤 캠페인을 시작했다. 두 워커는 매회 측정 대상 50,000건씩 완료했다.

Redis 캠페인 예산은 초당 1,000건, 대상 청크는 100건, 허가 후 선점과 결과 저장은 각각 최대 5건으로 고정했다. 영속 H2 HTTP Mock의 고유 202 수락 완료 시각과 MySQL 기록을 대조했다. 실시간 API는 응답 후 200ms 간격으로 순차 접수하고 워밍업을 제외한 캠페인 처리 구간 표본으로 최근접 순위 p95를 계산했다. CPU·메모리는 발송 경계에서 읽고 10만 건 비교의 개별 HTTP·SQL 상세 추적은 두 조건 모두 껐다. 허가 전 커밋은 각 워커의 JDBC 커밋 카운터에서 워밍업 직후 값을 뺀 합이다.

허가 전 DB 커밋은 100,362회에서 20,278회로 79.8% 줄었다. 이번 묶음 회차의 마지막 수락은 단건보다 9.118초 늦었다. 두 회차 모두 실시간 p95는 50ms 이하였다. 이후 같은 조건에서 역순으로 측정했다. [역순 비교](#예약-캠페인-10만-건의-허가-전-db-확인-역순-비교) 100만 건 20분 목표에는 초당 평균 833.33건 이상이 필요하며, 이번 측정 규모는 회차당 10만 건이다.

측정 캠페인 200,000건, 예열 4,800건, 실시간 1,314건의 MySQL 발송 ID·공급자 수락 ID가 H2 수락 원장의 206,114쌍과 일치했다. 발송 시도는 206,114회, 기존 수락 ID 재응답은 0회였다. Outbox 이벤트 3,362개를 Kafka 레코드와 대조했고 재발행은 0회였다. 두 회차에서 유실·중복 수락·DLQ는 0건이었고, 19개 파티션 모두 마지막 커밋 오프셋이 끝 오프셋과 일치했다. 부하 JUnit 두 회차와 Python 검증 테스트 30개가 새로 통과했다. 기본 Gradle test는 UP-TO-DATE였다. 실행 후 실험용 컨테이너·네트워크·볼륨 잔여 수는 각각 0개였다.

이전 1만 건 실험 런타임에 10만 건 계측 패치를 적용하고 갱신된 실험용 Java 소스를 다시 컴파일한다. 두 회차는 같은 클래스와 의존 JAR을 사용했다. 전체 수락 ID 쌍은 실험 전용 볼륨에서 대조한 뒤 폐기하고 집계와 검증 체크섬을 보관한다. [계측 패치](experiments/s9-scheduled-campaign-precheck-100k.patch) · [검증 결과](experiments/s9-local-campaign-precheck-100k-2026-12-05.json) · [비교 검증기](../scripts/experiments/compare_campaign_prechecks.py)

```sh
for mode in single grouped; do
  batch=false
  if [ "$mode" = grouped ]; then batch=true; fi
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$mode" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 \
    --mock-memory-boundaries-only --campaign-precheck-batch "$batch" --precheck-100k || exit 1
done
python3 -m scripts.experiments.compare_campaign_prechecks runs runtime comparison.json --precheck-100k
```

## 예약 캠페인 10만 건의 허가 전 DB 확인 역순 비교

2026-12-05에 최대 5건 묶음 → 단건 순서로 10만 건씩 보냈다. 지난 정순 비교와 같이 로컬 Docker의 CPU 0~3에 고정하고, 캠페인 요청 파티션 4개와 워커 JVM 2개, JVM당 컨슈머 2개를 사용했다. 마지막 수락 120초와 실시간 API p95 50ms를 함께 충족한 회차는 완주한 역순 회차 중 1/2회, 정순을 포함하면 단건 0/2회, 묶음 1/2회였다.

| 순서 | 허가 전 DB 확인 | 첫 수락(초) | 95,000번째(초) | 마지막 수락(초) | 평균 수락(건/초) | 실시간 API 표본 | API p95(ms) | 허가 전 DB 커밋 | 두 기준 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 정순 1 | 단건 | 0.122 | 113.132 | 120.480 | 830.01 | 586 | 9.47 | 100,362 | 미충족 |
| 정순 2 | 최대 5건 묶음 | 0.269 | 120.470 | 129.598 | 771.62 | 628 | 11.00 | 20,278 | 미충족 |
| 역순 1 | 최대 5건 묶음 | 0.177 | 108.263 | 115.782 | 863.69 | 563 | 8.37 | 20,417 | 충족 |
| 역순 2 (중단) | 단건 | — | — | — | — | 710 응답 완료 | — | — | 미확정 |
| 역순 3 (단건 재측정) | 단건 | 0.160 | 239.281 | 252.264 | 396.41 | 1,137 | 28.20 | 100,171 | 미충족 |

역순 단건 첫 시도는 실시간 API 클라이언트의 5초 타임아웃으로 중단됐다. 마지막 워커 표본은 예약 후 147.937초에 73,804건 완료였고, 중단 전 응답이 기록된 실시간 요청은 710건이었다. 종료 시 Mock 검증기가 수락 시각이 비어 있는 대상을 함께 정렬하다 예외를 내 마지막 수락과 전체 구간 p95는 미확정이다. 새 컨테이너에서 같은 5초 타임아웃과 자원 설정으로 단건 10만 건을 재측정했다.

정순에서 묶음의 마지막 수락은 단건보다 9.118초 늦었다. 역순에서는 묶음이 단건보다 136.482초 빨랐다. 같은 묶음 방식의 두 회차에서 마지막 수락 시간 차이는 13.816초였고, 95,000번째 수락 때 이미 12.208초 차이가 났다. 정순 대비 역순의 실시간 API p95 변화는 묶음 -2.63ms, 단건 +18.73ms였다. 방식별 20만 건에서 허가 전 DB 커밋은 단건 200,533회, 묶음 40,695회로 묶음이 79.7% 적었다. 두 회차의 마지막 수락 시간 합으로 계산한 평균 수락 속도는 각각 536.56건/초와 815.06건/초였다.

회차마다 새 MySQL·Kafka·Redis·영속 H2 Mock에서 합성 대상을 예약 시각 전에 준비했다. 워밍업은 컨슈머당 600건이고 기준선 실시간 요청은 50건이다. 지난 실험과 동일한 클래스 378개, 의존 JAR 121개, 컨테이너 이미지, CPU·메모리 설정, Redis 예산을 확인했다. 허가 후 선점과 결과 저장은 최대 5건, Mock 응답 지연은 1ms로 유지했다. 마지막 수락은 예약 시각부터 마지막 고유 HTTP 202 수락 완료까지다. 실시간 API p95는 캠페인 처리 중 응답 후 200ms 간격으로 접수한 클라이언트 요청의 최근접 순위로 계산했다.

완주한 역순 두 회차의 캠페인 200,000건, 예열 4,800건, 실시간 1,800건에서 MySQL과 HTTP Mock의 수락 ID 206,600쌍이 일치했다. 발송 시도 206,611회, 기존 수락 ID 재응답 11회, 유실·중복 수락 0건이었다. Outbox 이벤트 3,859개를 Kafka와 대조했고 재발행은 0회, DLQ는 0건이었다. 두 회차 모두 19개 파티션의 최종 지연이 0이었다. 단건 재측정에서 캠페인 10건과 실시간 1건이 HTTP 응답 타임아웃 뒤 재시도됐다. 고유 수락은 대상당 1건이었고 Mock은 11회 모두 기존 수락 ID를 다시 응답했다. 두 워커의 캠페인 완료량은 묶음 50,000·50,000건, 단건 50,001·49,999건이었다. 요청 파티션에서 A가 맡은 대상 1건은 재시도 파티션의 B가 완료했고 B가 맡은 2건은 A가 완료했다. DB의 최종 재시도 세대와 Kafka 재시도 레코드의 파티션 소유자를 대조해 이 차이를 확인했다. 단건 재측정의 실시간 API p99는 423.63ms, 최댓값은 4.376초였다. 새 부하 JUnit은 세 번 실행해 묶음과 단건 재측정이 통과했고 첫 단건 시도는 타임아웃으로 실패했다. Python 검증 테스트 31개가 통과했고 기본 Gradle test는 UP-TO-DATE였다. 실험 컨테이너·네트워크·볼륨 잔여 수는 각각 0개였다.

후속 실험에서 실시간 API 타임아웃 시점의 Mock 수락 기록을 검증했다. [후속 검증](#실시간-api-타임아웃-시점의-캠페인-수락-기록)

정순 두 회차는 보관한 원자료에서 다시 집계해 기존 JSON과 대조했다. 재현할 때는 정순 실행 명령의 반복 순서를 `grouped single`로 지정하고 출력은 새 역순 실험 폴더에 저장한다. 중단된 단건 회차의 원자료는 역순 실험 폴더의 `single-incomplete`에 보관했다. 검증기는 완주 회차의 수락·API 지연을 판정하고 중단 회차의 마지막 워커 관측값과 로그 체크섬도 기록한다. [정순 실행 명령](#허가-전-db-확인-방식별-예약-캠페인-10만-건) · [정순 측정 자료](experiments/s9-local-campaign-precheck-100k-2026-12-05.json) · [역순 측정 자료](experiments/s9-local-campaign-precheck-reverse-100k-2026-12-05.json)

```sh
python3 -m scripts.experiments.compare_campaign_prechecks reverse-runs runtime reverse.json \
  --reverse-100k-against docs/experiments/s9-local-campaign-precheck-100k-2026-12-05.json
```

## 실시간 API 타임아웃 시점의 캠페인 수락 기록

로컬 4파티션·4컨슈머에서 준비한 10만 건 중 실시간 API가 5초 뒤 타임아웃될 때까지 Mock이 수락한 캠페인 알림은 2,138건이었다. 마지막 수락은 `2026-12-04T17:51:26.041578462Z`였다. 실험은 실패로 종료했으며 이 수치를 개별 Mock 관측 기록과 H2 멱등성 영수증으로 대조했다. [측정 JSON](experiments/s9-local-campaign-timeout-checkpoint-2026-12-05.json)

| 실시간 API를 지연시킨 시점 | 캠페인 대상 | 타임아웃 관측 시각 (UTC) | 그때까지 고유 수락 | 마지막 고유 수락 시각 (UTC) |
| --- | ---: | --- | ---: | --- |
| 캠페인 발송 중 첫 실시간 요청 | 100,000 | `2026-12-04T17:51:26.043601921Z` | 2,138 | `2026-12-04T17:51:26.041578462Z` |
| 캠페인 예약 시각 전 첫 실시간 요청 | 100,000 | `2026-12-04T17:53:32.259793632Z` | 0 | `null` |

발송 중 마지막 수락과 타임아웃 사이의 간격은 2.023ms였다. Mock이 체크포인트를 읽을 때까지 추가로 관측한 2건은 타임아웃 이후라 제외했다. 예열·실시간 알림과 동일 대상의 202 재응답도 집계에서 제외했다. 두 회차 모두 클라이언트가 타임아웃된 실시간 요청의 서버 처리 결과는 미확정이다. 완주 시간과 전체 발송 구간의 실시간 API p95 역시 미확정으로 유지한다.

이전 실패에서는 종료 처리 중 미수락 대상의 빈 시각을 정렬하다 전체 스냅샷 생성이 실패했다. 새 경로는 타임아웃을 잡은 같은 호스트의 UTC 시각을 Mock에 보내고, 대상별 첫 202 관측이 그 시각 이하인 항목의 개수와 최댓값을 구한다. 미완료 CPU 측정이나 DB·Kafka 최종 대조를 기다리지 않고 `result.json`의 `partialMockAcceptance`와 별도 파일 `partial-mock-acceptance.json`에 남긴다. 별도 파일은 같은 디렉터리에서 원자적으로 교체한다. 이전 회차의 워커 표본 73,804건은 그대로 보존하며 그 회차의 Mock 수락 수와 시각은 소급할 수 없다.

로컬 Docker Linux에서 워커 JVM 2개에 컨슈머 각 2개, 요청 4파티션, CPU 0–3, 허가 전 DB 확인 단건, 캠페인 예산 1,000건/초와 HTTP Mock 1ms를 사용했다. 장애 재현 옵션은 선택한 단계의 첫 `POST /notifications` 응답을 실제 클라이언트의 5초 제한까지 대기시킨다. 두 회차 모두 부하 JUnit 종료 코드 1과 `HttpTimeoutException`을 유지했고 부분 기록 검증은 통과했다. 지연을 끈 정상 대조 회차는 캠페인 10,000건을 완주했고, 예열·실시간을 포함한 수락 영수증 12,546건이 일치했다. Python 검증 테스트 35개가 통과했고 기본 Gradle test는 UP-TO-DATE였다. 세 회차 종료 후 실험용 컨테이너·네트워크·볼륨은 각각 0개였다.

직전 10만 건 실험 런타임을 복사하고, 당시 시험 소스에 [타임아웃 기록 패치](experiments/s9-scheduled-campaign-timeout-checkpoint.patch)를 적용한다. 변경된 `CampaignDeliveryPilotTest.java`와 `scripts/experiments/`의 `IsolatedCampaignMock.java`, `CampaignAcceptanceCheckpoint.java`, `CampaignTimeoutRehearsal.java`를 Java 21로 함께 컴파일한다. 10만 건 실행기는 타임아웃 기록 기능을 포함한 런타임인지 시작 전에 확인한다. 각 회차는 새로운 출력 폴더를 사용한다. 아래 예에서 `runtime`은 갱신한 클래스와 JAR 디렉터리이고 `campaign-id.txt`는 기존 실험의 합성 캠페인 UUID 파일이다. [재현 실행기](../scripts/run_shared_cpu_comparison.py) · [영수증 및 시각 검증기](../scripts/experiments/verify_campaign_timeout.py)

```sh
python3 scripts/run_shared_cpu_comparison.py runtime mixed-run campaign-id.txt \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 \
  --mock-memory-boundaries-only --campaign-precheck-batch false --precheck-100k \
  --reproduce-realtime-timeout mixed
python3 -m scripts.experiments.verify_campaign_timeout mixed-run
```

시작 전 0건을 확인하려면 출력 폴더를 바꾸고 `--reproduce-realtime-timeout baseline`을 사용한다. 정상 1만 건은 새 폴더에서 두 옵션 `--reproduce-realtime-timeout`과 `--precheck-100k`를 생략해 실행한다.

## 타임아웃 주입 없이 재측정한 예약 캠페인 10만 건

2026-12-05 로컬 Docker Linux에서 허가 전 DB 확인을 단건 → 최대 5건 묶음 순서로 각각 100,000건씩 실행했다. 각 회차에서 새 MySQL·Kafka·Redis·HTTP Mock과 같은 합성 캠페인 ID를 사용했다. 요청 4파티션, 워커 JVM 2개에 컨슈머 각 2개, CPU 0–3, `campaign-flexible`, 순번 균등 배정, 캠페인 예산 1,000건/초, 결과 커밋 최대 5건을 고정했다. 이번 두 회차는 같은 바이너리에서 `app.worker.campaign-precheck-batch-enabled`만 바꿨다. 기존 5초 실시간 클라이언트 제한과 HTTP Mock 1ms 설정을 유지했고 코디네이터·Mock·워커의 실행 옵션에서 타임아웃 주입이 꺼져 있음을 확인했다. [측정 JSON](experiments/s9-local-campaign-precheck-repeat-100k-2026-12-05.json)

| 허가 전 DB 확인 | 캠페인 고유 수락 | 예약부터 마지막 수락 | 발송 중 실시간 API p95 | 허가 전 DB 커밋 | 두 기준 |
| --- | ---: | ---: | ---: | ---: | --- |
| 단건 | 100,000 | 167.224초 | 15.76ms | 100,001 | 미충족 |
| 최대 5건 묶음 | 100,000 | 138.289초 | 13.67ms | 20,019 | 미충족 |

마지막 수락은 예약 시각부터 100,000번째 고유 Mock HTTP 202까지의 시간이다. 실시간 API p95는 캠페인 처리 중 실행한 `MIXED` 요청의 클라이언트 응답 시간으로 계산했다. 마지막 수락 120초 이내와 실시간 API p95 50ms 이하를 반올림 전 값으로 판정했다. 두 회차 모두 완주했고 두 기준을 함께 충족한 회차는 0/2회였다. 이번에는 묶음의 마지막 수락이 단건보다 28.934초 빨랐고 허가 전 DB 커밋은 80.0% 줄었다. 묶음이 120초에 도달하려면 이번 측정에서 18.289초를 더 줄여야 한다. 부분 수락 기록 파일은 두 회차 모두 생성되지 않았다.

완주한 2회에서 캠페인 200,000건, 예열 4,800건, 실시간 1,564건의 DB 기록과 Mock 영수증 206,364쌍을 대조했다. 발송 시도는 206,364회, 기존 수락 ID 재응답은 0회였다. 유실·중복 수락·DLQ는 각각 0건이었다. Outbox 이벤트 3,612개가 Kafka에서 확인됐고 재발행 0회였다. 각 완주 회차의 19개 파티션에서 마지막 커밋 오프셋이 끝 오프셋과 일치했다.

이번 결과에 기존 정순·역순 결과를 더하면, 완주 회차에서 두 기준을 함께 충족한 횟수는 단건 0/3회, 최대 5건 묶음 1/3회였다. 타임아웃으로 중단된 회차 1회는 이 분모에서 제외했다. 이전 회차와 발송 설정 및 Docker 이미지가 같고 이번에는 중단 시 부분 수락 기록을 보존하는 실험 런타임을 썼다. [기존 정순](experiments/s9-local-campaign-precheck-100k-2026-12-05.json) · [기존 역순](experiments/s9-local-campaign-precheck-reverse-100k-2026-12-05.json) · [타임아웃 기록 검증](#실시간-api-타임아웃-시점의-캠페인-수락-기록)

부하 JUnit 두 회차 통과. Python 검증 테스트 35개가 통과했고 기본 Gradle test 결과는 UP-TO-DATE였다. 종료 후 실험용 컨테이너·네트워크·볼륨은 각각 0개였다.

10만 건 정순 실행 명령의 `runtime`에 타임아웃 기록 기능이 포함된 런타임을 지정하고 출력 폴더를 새로 만든다. 각 모드의 원본은 `build/reports/s9-local-campaign-precheck-repeat-100k-20261205/` 아래 `single`과 `grouped`에 보관했다. [실행 명령](#허가-전-db-확인-방식별-예약-캠페인-10만-건) · [회차 비교 검증기](../scripts/experiments/compare_campaign_prechecks.py)

## Mock 메모리 상한과 예약 캠페인 10만 건 수락 시간

직전 최대 5건 묶음의 115.782초와 138.289초 회차를 비교하면 마지막 수락 차이 22.507초 중 18.994초(84.4%)가 이미 95,000번째 수락까지 발생했다. 138.289초 회차의 Mock cgroup에 메모리 상한 도달 이벤트가 18,724회 기록되어, 메모리 추가로 10만 건 수락을 앞당길 수 있는지 확인했다. [직전 정순](experiments/s9-local-campaign-precheck-repeat-100k-2026-12-05.json) · [직전 역순](experiments/s9-local-campaign-precheck-reverse-100k-2026-12-05.json)

2026-12-06 로컬 Docker Linux에서 회차마다 새 MySQL·Kafka·Redis·HTTP Mock을 띄우고 미리 준비한 합성 캠페인 100,000건을 예약 발송했다. 요청 4파티션, 워커 JVM 두 개에 컨슈머 각 2개, 순번 균등 배정, CPU 0–3, `campaign-flexible`, 캠페인 예산 초당 1,000건, 허가 전 DB 확인과 결과 커밋 각각 최대 5건을 고정했다. 같은 런타임에서 Mock RAM 상한만 384 → 768 → 768 → 384MiB로 바꿨다. 코디네이터는 768MiB, 워커는 각각 448MiB, Mock JVM은 `-Xms64m -Xmx128m`였다. Mock은 정상 응답 지연 1ms를 적용하고 새 수락을 H2 파일에 쓴 뒤 `CHECKPOINT SYNC`를 수행했다. [수락 원장 코드](../src/mockServer/java/dev/jinhyeon/notificationmock/MockAcceptanceStore.java)

768MiB 회차에서는 Docker의 RAM·스왑 합산 상한을 1,152MiB로 설정해 스왑 한도를 두 조건 모두 384MiB로 맞췄다. 시작 전 Mock cgroup에서 실제 `memory.max`와 `memory.swap.max`를 읽었다. 발송 중 자원 지표는 시작·종료 경계에서 측정했다. `memory.events:max`는 회수 과정에서 메모리 상한에 닿은 이벤트 수이고, `pgscan`은 스캔한 페이지 수, `workingset_refault_file`은 내보낸 파일 페이지를 다시 참조한 횟수다. [Docker 메모리·스왑](https://docs.docker.com/engine/containers/resource_constraints/#--memory-swap-details) · [Linux cgroup v2 메모리 지표](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory)

마지막 수락은 예약 시각부터 100,000번째 고유 HTTP 202를 관측할 때까지다. 실시간 API p95는 캠페인 발송 중 보낸 `POST /notifications`의 응답 시간을 사용했다. 목표는 마지막 수락 ≤120초, 실시간 API p95 ≤50ms이며 반올림 전 값으로 판정했다. [측정 JSON](experiments/s9-local-campaign-mock-memory-100k-2026-12-06.json)

| 회차 | Mock 메모리 | 95,000번째 수락 | 마지막 수락 | 평균 건/초 | 실시간 API p95 | 두 목표 |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 384MiB | 172.840초 | 196.752초 | 508.25 | 16.16ms (939건) | 미충족 |
| 2 | 768MiB | 172.881초 | 193.631초 | 516.45 | 21.03ms (917건) | 미충족 |
| 3 | 768MiB | 109.635초 | 117.232초 | 853.01 | 11.55ms (567건) | 충족 |
| 4 | 384MiB | 133.817초 | 141.337초 | 707.53 | 23.81ms (668건) | 미충족 |

완주한 회차에서 두 목표를 함께 충족한 횟수는 384MiB 0/2회, 768MiB 1/2회였다. 인접한 384MiB 대조 회차와 비교하면 768MiB의 마지막 수락은 정순에서 3.121초, 역순에서 24.105초 빨랐다. 두 비교 모두 상한 도달 이벤트와 페이지 스캔이 줄었고 종료 시 파일 캐시는 늘었다. 768MiB도 2회 중 1회는 120초를 73.631초 초과했다.

| 회차 | 상한 도달 이벤트 | 스캔한 페이지 | 파일 페이지 재참조 | 종료 시 파일 캐시(MiB) | 워커 HTTP 평균(ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 18,397 | 949,853 | 147,796 | 51.4 | 5.333 |
| 2 | 10,680 | 673,582 | 144,463 | 417.5 | 5.059 |
| 3 | 12,895 | 807,924 | 168,516 | 403.7 | 2.605 |
| 4 | 18,560 | 904,745 | 175,755 | 59.4 | 3.455 |

같은 768MiB였던 2→3회에서도 마지막 수락이 193.631초에서 117.232초로 76.399초 빨라졌다. 더 빠른 3회의 상한 이벤트는 오히려 2,215회 많았다. 같은 두 회차에서 워커의 공급자 호출 평균은 5.059→2.605ms였고, 허가 후 DB 선점 평균은 5.014→3.354ms, 결과 저장 평균은 4.732→2.945ms였다. 공급자 호출은 호출 한 건, DB는 최대 5건을 처리하는 호출 한 번을 단위로 계산했다. Mock의 I/O 대기 비율(PSI some)은 8.11→3.38%, MySQL은 9.39→5.56%였다. 이 지표들은 같은 구간에서 함께 변했다. H2 동기화와 MySQL 커밋이 각각 지연을 몇 초 만들었는지는 이번 집계로 분리할 수 없다.

완주 회차에서 캠페인 400,000건, 예열 9,600건, 실시간 3,291건의 MySQL 발송 ID·공급자 수락 ID가 H2 영수증 412,891쌍과 일치했다. 발송 시도 412,891회, 멱등성 키에 대한 기존 수락 ID 재응답 0회, 캠페인 유실 0건, 중복 저장된 수락 0건이었다. Outbox 이벤트 7,387개를 Kafka와 대조했고 재발행은 0회였다. 매 완주 회차의 파티션 19개에서 최종 lag는 0이었고 DLQ는 총 0건이었다. 네 회차 모두 타임아웃 주입을 끄고 완주했다. 중단 시 부분 수락 기록이 필요한 회차는 0회였다.

부하 JUnit 4회와 Python 검증 테스트 38개를 새로 실행해 모두 통과했다. 기본 Gradle `test`는 `UP-TO-DATE`였고 실험 라벨이 붙은 Docker 컨테이너·네트워크·볼륨은 종료 후 각각 0개였다. 측정에 사용한 클래스 디렉터리(380개 파일)와 의존 JAR 121개의 체크섬을 직전 10만 건 런타임과 대조했다.

후속 실험에서 동일한 768MiB와 4컨슈머로 10만 건을 다시 보내고 1만 건 구간별 저장 시간을 측정했다. [구간별 결과](#예약-캠페인-10만-건의-구간별-영수증-쓰기와-워커-커밋)

재실행에는 [타임아웃 기록이 포함된 실험 런타임](#실시간-api-타임아웃-시점의-캠페인-수락-기록), 합성 캠페인 UUID 파일, 새 출력 폴더가 필요하다. 아래에서 `runtime`과 `synthetic-id.txt`는 해당 로컬 경로다. 비교기는 회차별 실행 옵션과 시간 겹침 여부, 원본과 체크포인트, cgroup 상한, 정합성을 검사한 뒤 결과 JSON을 생성한다. [실행기](../scripts/run_shared_cpu_comparison.py) · [비교 검증기](../scripts/experiments/compare_campaign_mock_memory.py)

```sh
for run in 01-384 02-768 03-768 04-384; do
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib "${run#*-}" \
    --mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k
done
python3 -m scripts.experiments.compare_campaign_mock_memory runs runtime result.json
```

## 예약 캠페인 10만 건의 구간별 영수증 쓰기와 워커 커밋

2026년 12월 6일 서울 시간 17시 29분 59초를 예약 시각으로 잡고 로컬 Docker에서 미리 준비한 합성 캠페인 10만 건을 발송했다. 첫 4만 건은 47.618초(840.0건/초), 뒤 6만 건은 153.578초(390.7건/초)가 걸렸다. 4만 건을 넘기면서 Mock의 직렬 영수증 쓰기와 워커의 MySQL 쓰기 커밋이 함께 느려졌고, 마지막 1만 건에서는 MySQL 결과 커밋의 증가가 두드러졌다. [구간별 측정 자료](experiments/s9-local-campaign-receipt-commit-segments-100k-2026-12-06.json)

| 예약 시각 기준 지표 | 실측 | 기준 |
| --- | ---: | --- |
| 첫 고유 수락 | 95.40ms | |
| 95,000번째 고유 수락 | 184.831초 | |
| 100,000번째 고유 수락 | 201.196초 · 평균 497.0건/초 | 120초 이내 미달 |
| 캠페인 발송 중 실시간 API p95 | 18.70ms · 942회 | 50ms 이하 충족 |

**1만 건 구간별 평균**

구간은 Mock에서 관측한 첫 HTTP 202의 순서다. 소요 시간은 직전 1만 건 경계부터 해당 경계까지이며 첫 구간은 예약 시각에서 시작한다. `INSERT`와 `CHECKPOINT SYNC`는 영수증 한 건 기준이다. 잠금은 Mock의 공용 모니터에 들어가기까지 기다린 시간이다. 워커 열은 Redis 허가 전 DB 확인, 허가 후 선점, 발송 결과 저장에 각각 대응하며 단위는 실제 JDBC `Connection.commit()` 한 번당 ms다. 한 커밋에 최대 5건이 들어간다.

| 누적 수락 구간(만 건) | 구간(초) | 건/초 | H2 INSERT | H2 동기화 | 영수증 쓰기 합계 | Mock 잠금 대기 | 허가 전 커밋 | 선점 커밋 | 결과 커밋 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0–1 | 13.072 | 765.0 | 0.161 | 0.727 | 0.888 | 0.528 | 0.058 | 1.590 | 1.432 |
| 1–2 | 11.525 | 867.7 | 0.155 | 0.532 | 0.687 | 0.271 | 0.044 | 1.009 | 0.964 |
| 2–3 | 11.398 | 877.3 | 0.156 | 0.495 | 0.650 | 0.227 | 0.038 | 0.945 | 0.898 |
| 3–4 | 11.622 | 860.4 | 0.198 | 0.575 | 0.773 | 0.409 | 0.046 | 1.152 | 1.086 |
| 4–5 | 19.903 | 502.4 | 0.365 | 1.397 | 1.762 | 2.556 | 0.043 | 3.038 | 2.932 |
| 5–6 | 24.401 | 409.8 | 0.432 | 1.806 | 2.238 | 3.617 | 0.039 | 3.844 | 3.691 |
| 6–7 | 26.271 | 380.7 | 0.397 | 1.977 | 2.375 | 4.064 | 0.040 | 4.067 | 4.095 |
| 7–8 | 21.060 | 474.8 | 0.392 | 1.365 | 1.758 | 3.048 | 0.038 | 2.915 | 2.960 |
| 8–9 | 29.513 | 338.8 | 0.476 | 1.949 | 2.425 | 5.055 | 0.041 | 3.926 | 3.961 |
| 9–10 | 32.430 | 308.4 | 0.697 | 1.831 | 2.527 | 4.512 | 0.052 | 4.523 | 7.814 |

**어디서 대기가 늘었나**

- Mock은 멱등성 키 조회·새 영수증 저장을 하나의 잠금 안에서 수행한다. 첫 4만 건과 뒤 6만 건을 비교하면 영수증 INSERT는 건당 0.167→0.460ms, 동기화는 0.583→1.721ms, 잠금 대기는 0.359→3.809ms였다. 뒤 6만 건을 처리하는 153.578초 동안 직렬 영수증 쓰기 누적 시간은 130.843초(85.2%)였다. 전체 캠페인 영수증 쓰기만 합쳐도 160.831초로 120초 목표를 넘었다.
- 같은 두 기간에 워커의 허가 전 확인 커밋은 0.046→0.042ms였고, 허가 후 선점 커밋은 1.172→3.718ms, 결과 커밋은 1.093→4.260ms였다. 가장 느린 마지막 1만 건에서 선점 커밋이 평균 4.523ms(p95 10.841ms), 결과 커밋이 평균 7.814ms(p95 13.460ms, 최댓값 850.758ms)에 달했다. 결과 커밋은 2,078회였다. 네 컨슈머의 커밋과 Mock 쓰기가 겹치므로 이 시간들을 더해 전체 지연을 나눌 수는 없다.
- 768MiB 조건에서 직전 두 회차의 마지막 수락은 117.232초와 193.631초였다. 이번에는 한 회차에서 영속 쓰기 구간과 대기를 직접 측정했다. H2 수치는 애플리케이션이 SQL 호출을 마칠 때까지의 경과 시간이다. Mock과 MySQL이 같은 Docker VM을 쓰므로 파일시스템·장치의 지연 원인을 개별 단계만으로 단정하기 어렵다. 후속 실험에서 내구성 설정과 컨슈머 수를 고정하고 두 저장소의 파일 동기화와 I/O 대기를 수집했다. [실측](#캠페인-10만-건의-구간별-파일-동기화와-i/o-대기) [직전 768MiB 회차](#mock-메모리-상한과-예약-캠페인-10만-건-수락-시간)

**실행 조건과 정합성**

- 같은 로컬 Linux CPU 0–3에서 Kafka 4파티션을 균등 배정했다. 워커 JVM 2개(각 448MiB)가 컨슈머 2개씩 실행했다. Mock RAM 768MiB·스왑 상한 384MiB·힙 상한 설정 128MiB, 코디네이터 768MiB, MySQL CPU 상한 2개를 확인했다. 캠페인 예산은 초당 1,000건, 실시간 예산은 800건이었다. 허가 전 DB 확인·선점·결과 저장은 최대 5건씩 묶고 Mock 정상 응답 지연은 1ms였다.
- H2는 파일 모드와 `WRITE_DELAY=0`을 사용하고 매번 영수증 INSERT 및 `CHECKPOINT SYNC`가 끝난 뒤 수락 응답을 돌려줬다. MySQL의 `innodb_flush_log_at_trx_commit`과 `sync_binlog`는 각각 1이었다. 본 발송 전에 컨슈머마다 600건씩 예열했고 타임아웃을 주입하지 않았다.
- 두 워커가 캠페인 대상 50,000건씩 완료했다. 캠페인 전송 시도는 100,002회였다. 자연 발생 `HTTP_UNKNOWN_TIMEOUT` 2건이 재시도됐고 Mock이 기존 영수증을 돌려줬다. 캠페인 100,000건·예열 2,400건·실시간 992건의 MySQL 기록과 H2 영수증 103,392쌍이 일치했다. 공급자 수락 유실·추가 저장 0건, Kafka와 대조한 Outbox 이벤트 2,018개, 반복 발행 0회였다. 검사한 19개 파티션의 최종 lag와 DLQ는 모두 0이었다.
- Mock 계측은 10만 개 첫 수락 시각을 개별 영수증 저장 시간에 연결했다. 재시도의 기존 영수증 조회는 새 쓰기 표본에서 제외했다. 워커는 트랜잭션 완료 시각으로 구간을 배정했다. 허가 전 확인 20,197회, 선점 20,191회, 결과 커밋 20,351회를 워커별 독립 카운터로 대조했다. 마지막 고유 수락 이후 끝난 허가 전 확인 1회·선점 1회·결과 2회는 별도로 기록했다.
- JDBC 시간은 각 JVM의 단조 시계로 측정했다. 각 워커에서 17개 시각 쌍을 수집해 공통 UTC에 맞췄고, 두 시계 간 오프셋의 전체 관측 범위(각각 3.762ms)를 적용해 경계 민감도를 확인했다. 선점 커밋 중 경계를 넘을 수 있는 것은 0회였고, 결과 커밋은 전체에서 5회였다. 마지막 1만 건의 결과 커밋 평균은 경계 배정을 달리해도 7.809–7.818ms였다. JSON에는 모든 구간의 표본 수·평균·p95·p99·최댓값과 경계에 따른 평균 범위를 담았다.

**검증과 재현**

기존 768MiB 실험 런타임을 복사하고 수정 전 18개 클래스의 바이트코드 명령을 대조한 뒤 실험 계측을 추가했다. 새 런타임은 클래스 파일 382개, 기존과 같은 의존 JAR 121개였다. 영수증·커밋 추적 파일은 완료 후 회수했다. 부하 JUnit 1개와 Python 검증 테스트 42개를 새로 실행해 통과했다. 기본 Gradle `test`는 `UP-TO-DATE`였다. 종료 후 실험 라벨을 가진 Docker 컨테이너·네트워크·볼륨은 각각 0개였다. [Java 영수증 계측](../scripts/experiments/CampaignReceiptSegments.java) · [계측 패치](experiments/s9-scheduled-campaign-receipt-commit-segments.patch) · [구간 검증기](../scripts/experiments/summarize_campaign_segments.py)

[타임아웃 체크포인트가 포함된 런타임](#실시간-api-타임아웃-시점의-캠페인-수락-기록)의 계측 소스에 위 패치를 적용하고 `CampaignReceiptSegments.java`와 변경된 다섯 소스를 같은 클래스 경로로 컴파일한다. 아래 `runtime`은 해당 런타임, `synthetic-id.txt`는 합성 캠페인 UUID 파일, `run`은 새 출력 경로다.

```sh
python3 scripts/run_shared_cpu_comparison.py runtime run synthetic-id.txt \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 768 \
  --mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k --segment-timing
python3 -m scripts.experiments.summarize_campaign_segments run runtime result.json
```

## 캠페인 10만 건의 구간별 파일 동기화와 I/O 대기

2026년 12월 6일 18시 04분 25초(KST)에 미리 준비한 합성 캠페인 10만 건을 예약 발송했다. 처음 4만 건은 47.433초(843.3건/초), 뒤 6만 건은 154.490초(388.4건/초)가 걸렸다. 후반에는 Mock의 H2 영수증 파일과 MySQL 로그의 동기화 호출이 함께 길어졌고, 두 컨테이너에서 I/O를 기다리는 시간 비율도 올랐다. 4만~5만 구간은 11.281초였고, 가장 느린 구간은 7만~8만의 35.832초였다. [구간별 측정 자료](experiments/s9-local-campaign-file-io-100k-2026-12-06.json)

| 예약 시각 이후 | 이번 파일 I/O 계측 | 직전 회차 |
| --- | ---: | ---: |
| 첫 고유 수락 | 197.53ms | 95.40ms |
| 95,000번째 고유 수락 | 178.082초 | 184.831초 |
| 100,000번째 고유 수락 | 201.923초 | 201.196초 |
| 평균 고유 수락 | 495.24건/초 | 497.03건/초 |
| 발송 중 실시간 API p95 | 16.89ms · 947회 | 18.70ms · 942회 |

두 회차 모두 실시간 API p95 50ms 기준을 충족했고 마지막 수락 120초를 초과했다. 새 회차에는 JFR과 MySQL 파일 대기 이력 계측을 켰다. 각 한 번 측정한 전체 시간 차이는 약 0.73초였다. [직전 영수증 쓰기·워커 커밋 실험](#예약-캠페인-10만-건의-구간별-영수증-쓰기와-워커-커밋)

**1만 건씩 실제 수락 순서로 본 파일 동기화**

파일 열은 차례로 **호출 횟수 / 호출 한 번당 평균 ms**다. H2는 영수증 파일의 Java `FileChannel.force`, MySQL은 파일별 `OPERATION='sync'`를 집계했다. 맨 오른쪽 두 열은 각 컨테이너에서 하나 이상의 작업이 I/O로 대기한 시간 비율(Linux PSI `some`)이다. 같은 시각에 처리한 실시간 알림과 DB 백그라운드 I/O도 파일 계측에 포함된다.

| 수락 구간(만 건) | 구간(초) | H2 영수증 | MySQL redo | MySQL binlog | InnoDB 데이터 | Mock I/O 대기 | MySQL I/O 대기 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0–1 | 13.265 | 10,064 / 0.699 | 13,978 / 0.273 | 6,138 / 0.675 | 325 / 0.616 | 1.87% | 6.82% |
| 1–2 | 11.433 | 10,055 / 0.560 | 11,094 / 0.214 | 4,309 / 0.569 | 378 / 0.601 | 1.46% | 5.62% |
| 2–3 | 11.412 | 10,056 / 0.487 | 11,286 / 0.175 | 4,383 / 0.503 | 375 / 0.564 | 1.30% | 4.77% |
| 3–4 | 11.323 | 10,055 / 0.523 | 11,366 / 0.186 | 4,353 / 0.543 | 439 / 0.575 | 1.66% | 5.38% |
| 4–5 | 11.281 | 10,057 / 0.595 | 11,053 / 0.218 | 4,272 / 0.649 | 432 / 0.620 | 3.98% | 6.18% |
| 5–6 | 15.906 | 10,075 / 0.988 | 11,350 / 0.363 | 4,333 / 1.186 | 634 / 0.910 | 7.62% | 8.92% |
| 6–7 | 31.257 | 10,146 / 2.291 | 12,361 / 0.807 | 4,565 / 2.740 | 1,137 / 0.963 | 11.52% | 11.61% |
| 7–8 | 35.832 | 10,170 / 2.631 | 12,910 / 0.852 | 4,708 / 3.053 | 1,265 / 1.004 | 13.15% | 11.43% |
| 8–9 | 26.529 | 10,132 / 1.830 | 12,006 / 0.648 | 4,513 / 2.111 | 1,039 / 1.021 | 13.21% | 10.98% |
| 9–10 | 33.685 | 10,134 / 2.155 | 12,404 / 1.141 | 4,631 / 2.928 | 1,173 / 5.191 | 13.18% | 20.26% |

**느려진 경로**

- 첫 4만 건과 뒤 6만 건 사이 H2 동기화가 호출당 0.567→1.751ms, MySQL redo 로그가 0.215→0.686ms, 바이너리 로그가 0.582→2.142ms로 늘었다. 1만 건당 H2 동기화 횟수는 10,055~10,170회였다. 호출 수가 비슷해도 각 호출을 기다리는 시간이 후반에 길어졌다.
- 가장 느린 7만~8만 구간에서 H2 동기화만 누적 26.753초였다. 같은 구간 MySQL redo·바이너리 로그는 각각 10.999초·14.375초였다. 두 프로세스와 MySQL 내부 스레드가 동시에 작업하므로 이 세 값을 더해 구간 소요 시간을 계산할 수 없다.
- 마지막 1만 건에서 MySQL의 데이터 파일 동기화가 1,173회, 평균 5.191ms까지 늘었다. MySQL I/O 대기 비율은 20.26%였고, 같은 구간에서 워커의 JDBC 결과 커밋은 평균 10.124ms였다. 데이터 파일의 동기화·로그 동기화는 DB 전체 지표여서 이 숫자만으로 특정 워커 트랜잭션과 일대일로 연결하기 어렵다.
- Linux가 보고한 VM 블록 장치는 두 컨테이너 모두 `254:0`이었다. 같은 장치에서 두 경로의 지연이 함께 관측됐지만, 물리 디스크의 경합이 각각의 지연을 얼마나 일으켰는지는 이번 한 회차에서 분리하지 못했다. 후속 실험에서 단건과 최대 5건 묶음의 수락 성능, 응답 순서, 재시작 뒤 영수증을 확인했다. [비교 결과](#캠페인-10만-건의-단건-및-묶음-영수증-동기화)

**측정 범위와 검증**

- 로컬 Docker Linux의 CPU 0–3, Kafka 4파티션 균등 배정, 워커 JVM 2개(각 컨슈머 2개), Mock RAM 768MiB·스왑 상한 384MiB·힙 설정 128MiB를 사용했다. 허가 전 확인·선점·결과 저장은 최대 5건 묶음이고 Mock 정상 지연은 1ms였다. MySQL 8.4.8의 `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`과 H2의 파일 기반 `WRITE_DELAY=0` 및 건별 `CHECKPOINT SYNC`를 유지했다.
- H2는 Java 21의 `jdk.FileForce` 이벤트를 임계값 0으로 기록했다. 완료 시각이 해당 수락 구간에 속하고 경로가 영수증 `.mv.db` 파일인 이벤트를 셌다. 해당 원장은 1개였고 JFR 손실은 0바이트였다. 전체 동기화 100,944회에 누적 129.144초가 걸렸다. 기록은 tmpfs에서 처리했다. 원장 파일 경로와 개별 수신자 정보는 결과에 넣지 않았다. [OpenJDK 21 FileForce 이벤트](https://github.com/openjdk/jdk21u/blob/master/src/jdk.jfr/share/classes/jdk/jfr/events/FileForceEvent.java)
- MySQL은 성능 스키마의 redo 로그·InnoDB 데이터 파일·바이너리 로그 세 종류만 파일 대기 집계 대상으로 삼았다. 2,000건마다 완료된 파일 작업 이력의 경계를 읽고 5개 구간을 합쳤다. 관찰용 DB 계정은 성능 스키마 두 테이블에 대한 조회 권한만 받았다. 50개 구간 모두 65,536행 순환 버퍼에서 직전 경계를 다시 확인했다. 세 파일 유형의 전체 작업 수가 독립 누적 카운터를 경계 판독 전후에 읽어 얻은 범위에 매번 들었다. 캠페인 시작 경계 판독은 예약 시각 뒤 121.2ms에 끝났고, 1만~10만 건 경계 판독은 수락 뒤 약 42~63ms에 끝났다. 개별 알림에 대한 지연 귀속에는 이 오차가 있다. [MySQL 대기 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-history-long-table.html) · [MySQL 대기 이벤트와 시간 단위](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-current-table.html)
- Linux `io.pressure`의 누적 마이크로초 차이를 실제 관찰 시간으로 나눴다. 첫 4만 건과 뒤 6만 건을 비교하면 Mock의 I/O 대기는 1.59→11.60%, MySQL은 5.70→12.67%였다. `io.stat`의 읽기·쓰기 바이트와 횟수는 장치별로 보존했다. [Linux PSI](https://docs.kernel.org/accounting/psi.html) · [cgroup v2 I/O 통계](https://docs.kernel.org/admin-guide/cgroup-v2.html)
- 캠페인 100,000건, 예열 2,400건, 실시간 997건의 MySQL 발송 기록과 Mock 영수증 103,397쌍을 대조했다. 캠페인 워커 두 개가 각각 대상 50,000건씩 완료했다. 자연 발생 HTTP 타임아웃 2건에서 기존 영수증을 재사용해 캠페인 유실·추가 수락 모두 0건이었다. Outbox와 Kafka 이벤트 2,023개가 일치했고, 반복 발행·DLQ·19개 파티션의 최종 lag가 모두 0이었다. 여기서 수락은 HTTP Mock이 영수증을 저장한 결과다.
- 부하 JUnit 1개와 Python 검증 테스트 45개를 새로 실행해 통과했다. 기본 Gradle `test`는 `UP-TO-DATE`였다. 종료 후 실험 라벨을 가진 컨테이너·네트워크·볼륨은 각각 0개였다.

**재실행**

직전 구간 계측 런타임을 복사하고 [파일 I/O 계측 패치](experiments/s9-scheduled-campaign-file-io.patch)와 [관찰 코드](../scripts/experiments/CampaignFileIo.java)를 적용한다. 원래 두 계측 지점의 바이트코드를 대조했고 새 런타임의 의존 JAR 121개가 앞선 회차와 같음을 확인했다. 전용 출력 폴더에 실행한 뒤 [파일 I/O 검증기](../scripts/experiments/summarize_campaign_file_io.py)로 수락 순서, 워커 커밋, 영수증, 파일 이력 및 Linux 카운터를 대조한다.

```sh
python3 scripts/run_shared_cpu_comparison.py runtime run synthetic-id.txt \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 768 \
  --mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k --segment-timing --file-io
python3 -m scripts.experiments.summarize_campaign_file_io run runtime result.json
```

## 캠페인 10만 건의 단건 및 묶음 영수증 동기화

로컬 Linux Docker에서 합성 캠페인 100,000건을 두 번 예약 발송했다. 기준 시각은 준비가 끝난 캠페인의 예약 시각이고, 마지막 수락은 Mock이 마지막 고유 캠페인 알림에 202를 반환한 시각이다. 실시간 API p95는 같은 발송 구간에 별도로 보낸 실시간 알림 생성 요청의 클라이언트 응답 시간으로 계산했다.

| 영수증 동기화 | 첫 수락 | 95% 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 (표본 수) | 두 기준 동시 충족 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 단건 | 0.174초 | 126.590초 | 135.935초 | 735.6 | 19.38ms (647건) | 미충족 |
| 최대 5건 | 0.131초 | 128.828초 | 135.809초 | 736.3 | 15.58ms (649건) | 미충족 |

두 기준은 마지막 수락 120초 이내와 실시간 API p95 50ms 이하다. 두 기준을 함께 충족한 회차는 0/2회였다. 묶음의 마지막 수락은 단건보다 0.126초(0.1%) 짧았다. 두 방식을 단건→묶음 순서로 한 번씩 측정해 반복 실행의 변동폭은 추정하지 않았다. 발송 구간의 동기화 호출은 53.7% 줄었다. 같은 구간에서 Linux가 집계한 Mock의 I/O 대기 비율은 4.68→1.72%였고, 워커가 본 공급자 호출 평균은 3.25→3.76ms였다. 실제 요청이 함께 모이기를 기다리는 시간도 이 호출에 포함된다.

**실제로 디스크 동기화를 얼마나 묶었나**

두 실행은 같은 Java 클래스 385개와 의존 JAR 121개를 사용했다. 캠페인 4파티션, 워커 JVM 2개에 컨슈머 2개씩, 공유 CPU 4개, MySQL 2 CPU, Mock 768MiB(힙 상한 128MiB, 스왑 상한 384MiB), Redis 캠페인 허가 초당 1,000건과 균등 배정을 고정했다. 허가 전 DB 확인·선점·결과 저장도 양쪽 모두 최대 5건이었다. 실시간 타임아웃과 응답 지연 장애는 주입하지 않았다. Mock의 정상 응답 지연은 1ms로 고정했다.

| 발송 구간 | 저장한 영수증 | 완료한 동기화 | 회당 영수증 | 1건 그룹 | 2건 그룹 | 3건 그룹 | 4건 그룹 | 5건 그룹 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 단건 | 100,647 | 100,647 | 1.00 | 100,647 | 0 | 0 | 0 | 0 |
| 최대 5건 | 100,649 | 46,557 | 2.16 | 13,860 | 16,844 | 10,375 | 5,414 | 64 |

H2의 `CHECKPOINT SYNC`가 성공한 호출을 한 번으로 센다. 두 실행 모두 예열 2,400건과 발송 전 실시간 요청 50건을 제외했고, 발송 중 들어온 캠페인과 실시간 요청의 영수증을 함께 셌다. 묶음은 다섯 번째 건이 도착하거나 첫 건에 대해 설정한 1ms 대기가 끝나면 그때 모인 행들을 한 SQL 문으로 저장한다. 스케줄링과 디스크 쓰기 시간은 이 대기에 더해진다. [영수증 저장 코드](../src/mockServer/java/dev/jinhyeon/notificationmock/MockAcceptanceStore.java) · [H2 2.3.232의 동기화 구현](https://github.com/h2database/h2database/blob/version-2.3.232/h2/src/main/org/h2/command/dml/TransactionCommand.java#L58-L61)

**내구성과 재시작**

- 멱등성 키를 보낸 원 요청과 재시도가 같은 저장 결과를 기다린다. 파일 H2는 두 설정 모두 `WRITE_DELAY=0`이다. 실제 HTTP 테스트에서 체크포인트 직전과 디스크 동기화가 끝나고 저장 메서드가 반환하기 직전을 각각 멈춰, 그동안 클라이언트에 응답 헤더가 도착하지 않았음을 확인했다. 게이트를 풀자 202와 같은 영수증이 돌아왔다. 테스트에서 5건 그룹을 확실히 채우기 위한 수집 대기는 100ms였고 성능 측정과 별도 JVM 재시작 실험은 모두 1ms였다.
- 체크포인트 오류를 주입하자 대기하던 요청과 후속 요청이 503을 받았고 성공 응답 수는 0이었다. 저장 용량이 한 자리만 남은 상태에서 서로 다른 두 키가 동시에 들어와도 한 키만 수락했다. [동기화 경계 테스트](../src/test/java/dev/jinhyeon/notificationmock/ReceiptSyncTest.java)
- 부하와 같은 4 CPU·768MiB 및 Temurin 21 JRE의 Linux 컨테이너에서 클라이언트가 마지막 202 응답을 읽고 단건 2.091ms, 묶음 4.392ms 뒤에 SIGKILL을 보냈다. 부하 실행과 별개인 재시작 검증에서만 응답에 완료한 동기화 카운터를 실어, 종료 직전 다섯 영수증이 실제로 한 그룹에 저장된 것을 확인했다. 같은 파일로 새 JVM을 시작해 재시도 전 각각 1건과 5건이 이미 저장돼 있음을 확인했다. 재시도 1/1건과 5/5건이 최초 영수증 ID와 일치했고 재시작 뒤 신규 수락은 모두 0건이었다. 단건과 묶음 모두 같은 키의 본문을 바꾸면 409를 반환했다. 종료한 대상은 Mock 프로세스이고, 같은 로컬 디스크의 H2 파일을 다시 열었다. [재시작 검증 도구](../scripts/experiments/verify_receipt_sync_restart.py)
- 각 회차에서 캠페인 100,000건을 모두 확인했다. 예열·실시간을 포함해 MySQL 발송 기록과 Mock 영수증이 단건 103,097쌍, 묶음 103,099쌍 일치했다. 캠페인 유실과 추가 수락, 최종 Kafka lag와 DLQ는 각각 0건이었다. 발송 중 멱등 재응답은 각각 0건과 0건이었다.

**재실행**

직전 파일 I/O 실험의 계측 런타임을 복사한다. Java 21로 이 회차의 `HttpMockProperties`, `MockAcceptanceStore`, `MockPushEndpoint`와 [측정 패치](experiments/s9-scheduled-campaign-receipt-sync.patch)를 적용한 `IsolatedCampaignMock`을 같은 클래스 경로에 컴파일한다. 이번에는 영수증별 추적을 끄고 예약 발송 전후의 그룹 카운터 차이를 집계했다. 같은 합성 UUID 파일과 새 출력 폴더를 사용한다. 재시작 검증은 같은 Temurin 21 JRE 이미지를 사용한다. 로컬 JDK 21로 응답 관측기를 컴파일하고, 캐시된 UBI의 Python으로 접속해 별도 네트워크가 없는 Linux 컨테이너 안에서 Mock JVM을 종료·재기동한다. [Linux 재시작 실행기](../scripts/experiments/verify_receipt_sync_restart_linux.py)

```sh
python3 -m scripts.experiments.verify_receipt_sync_restart_linux runtime runs/crash
for mode in 01-single 02-grouped; do
  case "$mode" in 01-single) limit=1 ;; 02-grouped) limit=5 ;; esac
  python3 scripts/run_shared_cpu_comparison.py runtime "runs/$mode" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 768 \
    --mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k \
    --receipt-sync-batch-size "$limit" || exit 1
done
python3 -m scripts.experiments.compare_campaign_receipt_sync runs runtime runs/crash/restart result.json
```

기본 Gradle 테스트 473개(동기화 경계 4개 포함), 부하 JUnit 2개, Python 검증 테스트 48개를 새로 실행해 모두 통과했다. 실패와 건너뜀은 0개였다. 실행 뒤 실험 라벨이 붙은 컨테이너·네트워크·볼륨은 모두 0개였다. [측정·재시작 결과 JSON](experiments/s9-local-campaign-receipt-sync-100k-2026-12-06.json)

## 영수증 동기화 역순 비교와 묶음 대기 및 워커 커밋

2026-12-07 로컬 Linux Docker에서 최대 5건 묶음부터 단건까지 각각 100,000건을 발송했다. 이번에는 묶음이 21.103초(15.1%) 더 걸렸다. 직전 정순은 묶음이 0.126초 빨랐다. 네 회차 모두 실시간 API p95 50ms를 충족했고, 캠페인 마지막 수락은 모두 120초를 넘었다. [직전 정순 원자료](experiments/s9-local-campaign-receipt-sync-100k-2026-12-06.json) · [이번 역순 원자료](experiments/s9-local-campaign-receipt-sync-reverse-100k-2026-12-07.json)

| 회차 | 동기화 | 완료한 H2 동기화 | 95% 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 단건 | 100,647회 | 126.590초 | 135.935초 | 735.6 | 19.38ms (647건) |
| 정순 2 | 최대 5건 | 46,557회 | 128.828초 | 135.809초 | 736.3 | 15.58ms (649건) |
| 역순 1 | 최대 5건 | 48,196회 | 146.040초 | 160.532초 | 622.9 | 14.29ms (772건) |
| 역순 2 | 단건 | 100,666회 | 130.613초 | 139.430초 | 717.2 | 20.89ms (666건) |

**동기화 횟수가 줄어도 수락 시간이 줄지 않은 이유**

- 묶음은 발송 중 영수증 100,772건을 48,196회에 동기화했다. 한 그룹에 평균 2.09건이 모였고, 5건을 모두 채운 그룹은 43개였다. 단건은 영수증 100,666건을 각각 동기화했다. 영수증 수로 보정하면 묶음의 동기화 호출이 52.2% 적었다.
- H2에 행을 쓰고 동기화를 마치는 누적 시간은 단건 102.629초에서 묶음 74.679초로 27.950초 줄었다. 반면 첫 영수증을 받은 뒤 그룹 쓰기를 시작하기까지의 누적 대기는 0.011초에서 55.155초로 55.144초 늘었다. 각 그룹을 한 번만 합산한 값이다. 캠페인 영수증 한 건이 실제로 기다린 시간은 묶음 평균 1.015ms, p95 1.294ms였다. 단건은 평균 약 0.0001ms였다.
- 워커가 MySQL에서 발송을 선점할 때 JDBC 커밋은 묶음 평균 1.930ms, 단건 1.659ms였다. 발송 결과를 저장할 때는 각각 2.008ms와 1.590ms였다. SQL까지 포함한 전체 선점 단계는 3.982ms와 4.042ms, 결과 저장 단계는 3.830ms와 3.669ms였다. 같은 구간에서 워커의 공급자 HTTP 호출 평균은 묶음 4.612ms, 단건 3.382ms였다.

| 역순에서 직접 계측한 항목 | 최대 5건 (먼저) | 단건 (나중) |
| --- | ---: | ---: |
| 동기화 1회당 영수증 수 | 2.09건 | 1.00건 |
| 그룹 수집 시간 (그룹의 첫 건부터), 평균 / p95 ms | 1.144 / 1.337 | 0.0001 / 0.0002 |
| 캠페인 영수증의 수집 대기, 평균 / p95 ms | 1.015 / 1.294 | 0.0001 / 0.0002 |
| 캠페인 요청의 저장소 잠금 진입 대기, 평균 / p95 ms | 0.683 / 4.018 | 0.936 / 3.753 |
| 캠페인 영수증이 속한 그룹의 쓰기, 평균 / p95 ms | 1.445 / 4.853 | 1.017 / 2.792 |
| 동기화 후 저장 호출이 반환하기까지, 평균 / p95 ms | 0.038 / 0.063 | 0.001 / 0.003 |
| 그룹 수집 누적, 각 그룹을 한 번씩 합산 | 55.155초 | 0.011초 |
| H2 INSERT + 동기화 누적, 각 그룹을 한 번씩 합산 | 74.679초 | 102.629초 |
| 그중 H2 동기화 누적 | 58.581초 | 75.129초 |
| 워커 공급자 HTTP 호출 평균 | 4.612ms | 3.382ms |
| 허가 전 확인 JDBC 커밋 횟수 / 평균 / p95 ms | 20,001 / 0.042 / 0.068 | 20,229 / 0.048 / 0.089 |
| 허가 후 선점 JDBC 커밋 횟수 / 평균 / p95 ms | 20,001 / 1.930 / 7.145 | 20,227 / 1.659 / 4.224 |
| 발송 결과 JDBC 커밋 횟수 / 평균 / p95 ms | 20,014 / 2.008 / 7.372 | 20,272 / 1.590 / 4.084 |

**어느 구간에서 차이가 벌어졌나**

7만 건까지는 묶음 88.534초, 단건 87.810초로 차이가 0.724초였다. 뒤 3만 건은 71.999초와 51.620초가 걸렸다. 전체 차이 21.103초 중 20.379초(96.6%)가 이때 발생했다. 묶음의 영수증 수집 대기는 마지막 1만 건에도 평균 1.028ms였다. 같은 구간의 영수증당 H2 그룹 쓰기는 묶음 3.537ms와 단건 1.572ms, MySQL 선점 커밋은 5.408ms와 2.542ms, 결과 커밋은 5.659ms와 2.372ms였다. 수집 대기는 묶음 전반에 발생했고, 후반에 더 벌어진 차이는 두 저장소의 쓰기 지연과 함께 나타났다.

아래 각 셀은 **최대 5건 / 단건** 순서다. 구간 시간은 해당 1만 건에 걸린 시간이며, 나머지 열은 구간 평균이다.

| 누적 수락 | 구간 시간 (초) | 건당 수집 대기 (ms) | 건당 그룹 쓰기 (ms) | 선점 JDBC 커밋 (ms/회) | 결과 JDBC 커밋 (ms/회) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 13.823 / 13.048 | 0.996 / 0.000 | 0.892 / 0.895 | 1.221 / 1.517 | 1.265 / 1.468 |
| 20,000 | 11.569 / 11.876 | 0.989 / 0.000 | 0.732 / 0.783 | 0.908 / 1.315 | 0.978 / 1.277 |
| 30,000 | 11.292 / 11.216 | 0.972 / 0.000 | 0.760 / 0.658 | 0.881 / 0.962 | 0.964 / 0.874 |
| 40,000 | 11.876 / 11.413 | 0.992 / 0.000 | 0.807 / 0.722 | 0.953 / 1.054 | 0.975 / 0.995 |
| 50,000 | 11.676 / 11.482 | 0.982 / 0.000 | 0.816 / 0.722 | 0.902 / 1.023 | 0.967 / 0.995 |
| 60,000 | 12.796 / 15.260 | 1.008 / 0.000 | 0.997 / 1.264 | 1.189 / 2.168 | 1.177 / 2.182 |
| 70,000 | 15.501 / 13.514 | 1.046 / 0.000 | 1.392 / 1.079 | 1.796 / 1.940 | 1.858 / 1.838 |
| 80,000 | 19.429 / 14.590 | 1.068 / 0.000 | 1.953 / 1.177 | 2.679 / 1.978 | 2.642 / 1.891 |
| 90,000 | 22.704 / 16.093 | 1.068 / 0.000 | 2.566 / 1.295 | 3.368 / 2.151 | 3.589 / 2.052 |
| 100,000 | 29.866 / 20.936 | 1.028 / 0.000 | 3.537 / 1.572 | 5.408 / 2.542 | 5.659 / 2.372 |

이번 두 회차에서는 영수증을 모으는 비용이 실제로 발생했고, 캠페인 후반에는 워커의 DB 커밋도 오래 걸렸다. 같은 시간에 여러 요청과 컨슈머가 진행되므로 이 값들을 합쳐 21.103초를 단계별로 배분할 수는 없다. 정순에는 묶음 대기와 JDBC 커밋을 개별 계측하지 않았고, 각 순서에서 방식별 표본은 한 회차다. 정순의 0.126초 차이까지 같은 원인으로 확정하거나 순서 자체의 효과를 추정하려면 반복 측정이 필요하다.

**정합성과 검증**

- 두 회차 모두 캠페인 100,000건을 고유 수락했다. 예열·실시간을 포함한 MySQL 발송 기록과 Mock 영수증은 묶음 103,222쌍, 단건 103,116쌍이 일치했다. 누락·추가 수락·멱등 재응답·Kafka 재처리·DLQ는 모두 0건, 각 회차에서 확인한 Kafka 19개 파티션의 최종 lag는 0이었다.
- 부하 JUnit은 각 회차에서 1개씩 실제 통과했다. 집계 검증용 Python 테스트 52개가 통과했고 두 회차 원자료에서 다시 생성한 JSON이 바이트 단위로 같았다. 기본 `./gradlew --offline test`는 `UP-TO-DATE`였다. 종료 뒤 실험 라벨이 붙은 컨테이너·네트워크·볼륨은 각각 0개였다. [계측 검증 및 집계 코드](../scripts/experiments/compare_receipt_group_timing.py)

**계측 기준**

- 같은 합성 캠페인과 Docker 이미지, CPU 0–3, 캠페인 요청 4파티션, 워커 JVM 두 대에 컨슈머 둘씩, Mock 768MiB(힙 128MiB, 스왑 384MiB)를 사용했다. MySQL은 2 CPU, Redis 캠페인 허가는 초당 1,000건, 허가 전 DB 확인·선점·결과 저장은 최대 5건이다. 예약 시각부터 마지막 고유 캠페인 HTTP 202까지 쟀다. 실시간 API p95는 이 구간의 별도 알림 생성 요청에서 계산했다.
- Mock은 신규 영수증이 대기 목록에 들어왔을 때, 그룹 쓰기를 시작할 때, H2의 `CHECKPOINT SYNC`를 호출하고 반환할 때, 신규 영수증의 저장 호출이 풀릴 때를 단조 시계로 쟀다. 그룹의 첫 영수증과 뒤에 들어온 영수증은 서로 다른 시간만큼 기다린다. H2 INSERT와 동기화 시간은 물리 그룹당 한 번만 집계했다. 각 요청이 경험한 지연 표에서는 같은 그룹의 구성원이 동일한 쓰기 시간을 공유한다. H2 쓰기에는 SQL 준비와 실행이 포함된다. [Mock 계측 지점](experiments/s9-scheduled-campaign-receipt-group-timing.patch) · [영수증 계측 코드](../scripts/experiments/ReceiptGroupTiming.java)
- 캠페인 10만 건의 최초 고유 수락 시각을 기준으로 1만 건씩 나눴다. 예열 2,400건과 발송 전 실시간 요청 50건은 제외했다. 물리 동기화 횟수에는 발송 중 실시간 영수증도 포함되고, 건당 Mock 대기는 캠페인 영수증만 집계했다. 워커의 JDBC `Connection.commit()`은 종료 시점에 해당하는 구간에 배정했다. 허가 전 조회, 허가 후 발송 선점, 발송 결과 저장을 따로 집계했으며 전체 커밋 통계에는 마지막 수락 뒤 마친 커밋도 포함했다. 컨슈머 네 개의 처리 시간이 겹치므로 커밋 누적 시간과 건별 대기 시간을 더해서 마지막 수락 시간을 계산할 수 없다.
- 역순 두 회차는 같은 계측 런타임에서 순차 실행했다. 정순과 의존 JAR 121개 및 워커 바이트코드는 동일하다. 역순에는 Mock의 시간 기록과 기존 워커 JDBC 추적을 켰다. 계측 배열은 발송 전에 고정 크기로 할당하고, 측정이 끝난 뒤 파일로 썼다. 정순 자료에서 바로 확인할 수 있는 값은 수락 시간·동기화 횟수·워커 단계 전체 시간이다.

**재실행**

[직전 영수증 묶음 런타임](#캠페인-10만-건의-단건-및-묶음-영수증-동기화)을 복사한다. 해당 버전의 Mock 엔드포인트·저장소와 `IsolatedCampaignMock`의 계측 소스에 위 패치를 적용하고, `ReceiptGroupTiming.java`와 함께 Java 21로 컴파일한다. `runtime`은 이 빌드 결과이고, 두 회차에 같은 합성 UUID 파일을 사용한다.

```sh
for run in 01-grouped 02-single; do
  case "$run" in 01-grouped) limit=5 ;; 02-single) limit=1 ;; esac
  python3 -B scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 768 \
    --mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k \
    --receipt-sync-batch-size "$limit" --receipt-group-timing || exit 1
done
python3 -B -m scripts.experiments.compare_receipt_group_timing runs runtime \
  docs/experiments/s9-local-campaign-receipt-sync-100k-2026-12-06.json result.json
```

## 영수증 동기화 정순 재측정과 마지막 3만 건의 저장 지연

2026-12-07 로컬 Linux Docker에서 직전 역순과 같은 계측을 켜고 단건→최대 5건 묶음 순서로 캠페인을 10만 건씩 보냈다. 이번에도 두 회차 모두 뒤 3만 건에서 영수증당 Mock 쓰기 시간과 워커의 MySQL 선점·결과 커밋 시간이 함께 늘었다. 증가 폭과 지연이 가장 컸던 구간은 회차에 따라 달랐다. 아래 직전 역순과 이번 정순은 같은 계측 코드를 사용했다. [이번 정순 원자료](experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json) · [직전 역순 실험 기록](#영수증-동기화-역순-비교와-묶음-대기-및-워커-커밋)

| 측정 순서 | Mock 영수증 | 완료한 동기화 | 95% 수락 | 마지막 수락 | 뒤 3만 건 | 실시간 API p95 (표본 수) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 직전 역순 1 | 최대 5건 | 48,196회 | 146.040초 | 160.532초 | 71.999초 | 14.29ms (772건) |
| 직전 역순 2 | 단건 | 100,666회 | 130.613초 | 139.430초 | 51.620초 | 20.89ms (666건) |
| 이번 정순 1 | 단건 | 101,254회 | 272.813초 | 285.563초 | 116.382초 | 37.00ms (1254건) |
| 이번 정순 2 | 최대 5건 | 47,573회 | 144.016초 | 155.793초 | 53.861초 | 20.26ms (742건) |

두 정순 회차 모두 실시간 API p95 50ms 기준을 충족했고, 마지막 수락은 120초를 넘었다. 이번 정순에서는 묶음이 단건보다 129.769초 빨랐다. 앞 7만 건에서 67.248초, 뒤 3만 건에서 62.522초 차이가 났다. 직전 역순에서는 묶음이 단건보다 21.103초 느렸고, 그중 20.379초가 뒤 3만 건에서 발생했다. 순서를 바꾼 두 실험 사이에서 단건의 마지막 수락은 139.430→285.563초, 묶음은 160.532→155.793초였다. 계측한 두 쌍만으로 어느 방식이 일반적으로 빠른지, 순서 자체가 시간을 얼마나 바꿨는지 추정하기는 어렵다.

**앞 7만 건과 뒤 3만 건**

각 셀의 화살표는 같은 회차의 앞 7만 건 평균에서 뒤 3만 건 평균으로의 변화다. Mock 쓰기는 캠페인 영수증 1건 기준, 선점·결과 커밋은 각 단계의 실제 JDBC 커밋 1회 기준이다.

| 회차 | Mock 쓰기 (ms/영수증) | 선점 커밋 (ms/커밋) | 결과 커밋 (ms/커밋) | 묶음 수집 대기 (ms/영수증) |
| --- | ---: | ---: | ---: | ---: |
| 직전 역순 1 · 최대 5건 | 0.914 → 2.685 | 1.121 → 3.818 | 1.170 → 3.964 | 0.9979 → 1.0548 |
| 직전 역순 2 · 단건 | 0.875 → 1.348 | 1.421 → 2.224 | 1.371 → 2.106 | 0.0001 → 0.0001 |
| 이번 정순 1 · 단건 | 2.026 → 3.259 | 3.583 → 6.332 | 3.871 → 11.738 | 0.0003 → 0.0002 |
| 이번 정순 2 · 최대 5건 | 1.046 → 1.727 | 1.349 → 2.326 | 1.409 → 2.374 | 1.0136 → 0.9920 |

- 단건의 후반 Mock 쓰기와 MySQL 선점·결과 커밋은 각각 전반의 1.61배, 1.77배, 3.03배였다. 평균 결과 커밋은 3.871ms에서 11.738ms로 늘어 세 지표 중 증가율이 가장 컸다.
- 묶음은 각각 1.65배, 1.72배, 1.68배였다. 영수증을 모으는 대기는 1.014→0.992ms였고 H2 쓰기는 1.046→1.727ms였다. 동기화는 47,573회로 회당 평균 2.12건이 모였고, 실시간 요청 수 차이를 보정한 영수증당 호출 수는 단건보다 52.8% 적었다.
- 직전 역순도 뒤 3만 건 평균에서 세 지표가 함께 올랐다. 묶음은 2.94·3.40·3.39배, 단건은 1.54·1.57·1.54배였다.

**뒤 3만 건을 1만 건씩 나눈 결과**

이번 단건의 7만~8만 번째 수락 구간은 50.217초로 10개 구간 중 가장 길었다. 이후에는 35.931초, 30.234초로 짧아졌고 쓰기·선점·결과 커밋도 함께 짧아졌다. 그래도 뒤 세 구간 각각의 세 지표는 앞 7만 건 평균보다 높았다. 이번 묶음에서는 7만~8만 구간의 세 지표가 모두 앞 7만 건 평균보다 낮았고, 8만~9만과 9만~10만 구간에서 이를 넘어섰다. 직전 역순 두 회차는 뒤 세 구간에서 세 지표가 차례로 증가했다.

| 회차 | 누적 수락 | 구간 시간 (초) | Mock 쓰기 (ms/영수증) | 선점 커밋 (ms/커밋) | 결과 커밋 (ms/커밋) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 직전 역순 1 · 최대 5건 | 80,000 | 19.429 | 1.953 | 2.679 | 2.642 |
| 직전 역순 1 · 최대 5건 | 90,000 | 22.704 | 2.566 | 3.368 | 3.589 |
| 직전 역순 1 · 최대 5건 | 100,000 | 29.866 | 3.537 | 5.408 | 5.659 |
| 직전 역순 2 · 단건 | 80,000 | 14.590 | 1.177 | 1.978 | 1.891 |
| 직전 역순 2 · 단건 | 90,000 | 16.093 | 1.295 | 2.151 | 2.052 |
| 직전 역순 2 · 단건 | 100,000 | 20.936 | 1.572 | 2.542 | 2.372 |
| 이번 정순 1 · 단건 | 80,000 | 50.217 | 4.283 | 8.861 | 13.386 |
| 이번 정순 1 · 단건 | 90,000 | 35.931 | 3.011 | 5.694 | 11.836 |
| 이번 정순 1 · 단건 | 100,000 | 30.234 | 2.484 | 4.444 | 9.908 |
| 이번 정순 2 · 최대 5건 | 80,000 | 12.031 | 0.917 | 0.996 | 1.068 |
| 이번 정순 2 · 최대 5건 | 90,000 | 18.686 | 1.757 | 2.347 | 2.428 |
| 이번 정순 2 · 최대 5건 | 100,000 | 23.144 | 2.508 | 3.637 | 3.619 |

**정합성과 검증**

- 이번 두 회차에서 각각 100,000건을 고유 수락했다. 예열·실시간을 합친 MySQL 발송 기록과 Mock 영수증은 단건 103,704쌍, 묶음 103,192쌍이 일치했다. 단건에서는 캠페인 6건이 첫 시도에서 `HTTP_UNKNOWN_TIMEOUT`을 기록한 뒤 재시도했다. Mock은 기존 영수증을 6회 반환했다. 묶음에서 멱등 재응답은 0회였다. 두 회차 모두 캠페인 누락·추가 수락, Kafka 중복 이벤트, 최종 lag 및 DLQ는 0이었다.
- 두 부하 JUnit이 각각 1개씩 통과했다. Python 집계 테스트 54개가 통과했다. 같은 원자료로 정순 결과 JSON을 다시 생성해 바이트까지 대조했고, 집계기를 갱신한 뒤 직전 역순 JSON도 그대로 재현했다. 기본 `./gradlew --offline test`는 `UP-TO-DATE`였다. 두 회차 종료 뒤 실험 라벨의 컨테이너·네트워크·볼륨은 각각 0개였다.

**측정 기준과 재현**

- 이번 정순과 직전 역순에서 계측 플래그, Java 21 클래스 387개와 의존 JAR 121개의 해시, Docker 이미지·자원 제한·DB 동기화 설정, 합성 캠페인 파일을 맞췄다. 공유 CPU 0–3, 캠페인 토픽 4파티션, 캠페인 워커 JVM 두 개에 컨슈머 둘씩, MySQL 2 CPU, Mock 768MiB(힙 128MiB·스왑 384MiB), Redis 캠페인 허가 초당 1,000건, 균등 파티션 배정과 `campaign-flexible`을 유지했다. 워커의 허가 전 DB 확인·선점·결과 저장은 모두 최대 5건, Mock 묶음 수집 설정은 1ms였다. 실시간 타임아웃·응답 지연 장애를 주입하지 않았다. 각 회차가 끝난 뒤 해당 Docker 자원을 제거하고 다음 회차를 시작했다.
- 예약 시각부터 Mock의 고유 캠페인 수락 시각을 순서대로 1만 건씩 나눴다. 앞 7만 건과 뒤 3만 건의 비용을 같은 회차 안에서 비교했다. Mock 쓰기는 영수증이 속한 그룹의 H2 INSERT 시작부터 `CHECKPOINT SYNC` 반환까지다. 수집 대기는 쓰기 전에 따로 측정한다. MySQL은 워커 JDBC `Connection.commit()` 호출이 끝난 시각을 해당 구간에 배정했다. 선점과 결과 저장 각각의 누적 커밋 시간을 실제 커밋 수로 나눴으며 마지막 고유 수락 후 끝난 커밋은 구간 통계에서 제외했다. 실시간 API p95는 발송 중 실시간 알림 생성 요청의 클라이언트 응답 시간이다.
- 발송 구간 동기화 수에는 캠페인과 동시에 접수된 실시간 영수증도 포함한다. 예열 2,400건과 발송 전 실시간 50건은 이 수에서 제외한다. 고유 수락 시각과 Mock 쓰기 평균에는 캠페인만 포함한다. 동시 진행되는 Mock·워커의 지연을 관측한 값이므로, 세 지표만으로 어느 저장소가 다른 저장소를 늦췄는지 결정할 수 없다. [직전 계측과 원자료](experiments/s9-local-campaign-receipt-sync-reverse-100k-2026-12-07.json) · [구간 집계와 정합성 검증](../scripts/experiments/compare_receipt_group_timing.py)

직전 역순과 같은 계측 `runtime`과 합성 UUID 파일을 사용한다. 단건과 묶음에 서로 다른 새 출력 디렉터리를 지정한다.

```sh
for run in 01-single 02-grouped; do
  case "$run" in 01-single) limit=1 ;; 02-grouped) limit=5 ;; esac
  python3 -B scripts/run_shared_cpu_comparison.py runtime "runs/$run" synthetic-id.txt \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 768 \
    --mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k \
    --receipt-sync-batch-size "$limit" --receipt-group-timing || exit 1
done
python3 -B -m scripts.experiments.compare_receipt_group_timing --forward-repeat runs runtime \
  docs/experiments/s9-local-campaign-receipt-sync-reverse-100k-2026-12-07.json result.json
```

## 워커 없는 로컬 HTTP Mock 10만 건 직접 발송

2026-12-07 06:36 KST에 Mac의 로컬 Linux Docker에서 예열을 마친 뒤 본 발송을 시작했다. 10만 건 중 첫 고유 HTTP 202 수락은 4.569ms, 95,000번째는 97.531초, 마지막은 102.785초였다(평균 972.90건/초). 10만 건 120초 기준보다 17.215초 빨랐다. 직접 호출 중 별도의 실시간 알림 생성 API 부하는 없었다. [이번 직접 호출 측정 데이터](experiments/s9-local-direct-mock-100k-2026-12-07.json)

**1만 건씩 본 서버 수락과 H2 동기화**

수락 시간은 발송 시작 신호부터 서버가 고유 캠페인 요청의 202 처리를 마친 시각을 기준으로 한다. 아래의 H2 동기화 시간은 완료한 `CHECKPOINT SYNC` SQL 호출 1회당 경과 시간이다. 실제 묶음 크기는 해당 구간에 배정된 영수증 수를 물리 동기화 횟수로 나눴다.

| 누적 수락 | 구간 시간(초) | 누적 시간(초) | 동기화 횟수 | 동기화 평균 / p95(ms) | 실제 평균 묶음(건) | 1 / 2 / 3 / 4 / 5건 그룹 수 |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 10,000 | 9.304 | 9.304 | 4,448 | 0.522 / 0.797 | 2.25 | 650 / 2,594 / 654 / 550 / 0 |
| 20,000 | 9.618 | 18.922 | 4,614 | 0.505 / 0.745 | 2.17 | 411 / 3,406 / 414 / 383 / 0 |
| 30,000 | 10.295 | 29.217 | 4,345 | 0.655 / 0.941 | 2.30 | 505 / 2,676 / 511 / 653 / 0 |
| 40,000 | 10.622 | 39.840 | 4,353 | 0.659 / 0.899 | 2.30 | 823 / 2,059 / 825 / 646 / 0 |
| 50,000 | 9.942 | 49.782 | 4,483 | 0.556 / 0.934 | 2.23 | 309 / 3,341 / 323 / 510 / 0 |
| 60,000 | 10.205 | 59.987 | 4,606 | 0.554 / 0.858 | 2.17 | 406 / 3,396 / 413 / 391 / 0 |
| 70,000 | 10.178 | 70.165 | 4,458 | 0.575 / 0.851 | 2.24 | 389 / 3,134 / 397 / 538 / 0 |
| 80,000 | 10.420 | 80.585 | 4,686 | 0.562 / 0.856 | 2.13 | 663 / 3,043 / 669 / 311 / 0 |
| 90,000 | 11.320 | 91.905 | 4,927 | 0.654 / 1.238 | 2.03 | 668 / 3,514 / 676 / 69 / 0 |
| 100,000 | 10.880 | 102.785 | 4,058 | 0.769 / 1.977 | 2.46 | 919 / 1,273 / 929 / 937 / 0 |

동기화는 총 44,978회였다. 1건 묶음 5,743회, 2건 28,436회, 3건 5,811회, 4건 4,988회였다. 동시 요청 상한이 4개여서 5건 그룹은 0회였다. 묶음이 1만 건 수락 경계에 걸치면 마지막 구성원이 202를 받은 구간에 물리 쓰기를 한 번 배정했다. 이 규칙이 적용된 그룹은 4개였으며 경계에서 수락 시각이 같은 경우는 없었다. 영수증당 지연은 각 건이 실제로 수락된 구간에 배정했다.

**뒤 3만 건의 쓰기 지연**

| 구간 | 수락 시간 | 1만 건당 평균 | H2 동기화 평균 / p95(회당) | H2 쓰기 평균(영수증당) | 실제 평균 묶음 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 앞 7만 건 | 70.165초 | 10.024초 | 0.574 / 0.867ms | 0.874ms | 2.24건 |
| 뒤 3만 건 | 32.621초 | 10.874초 | 0.657 / 1.412ms | 1.030ms | 2.19건 |

영수증을 모으는 대기는 건당 1.169→1.179ms였다. H2 동기화는 회당 14.4%, INSERT부터 동기화 반환까지의 쓰기는 영수증당 17.9% 길어졌다. 뒤 세 구간의 동기화 평균은 0.562→0.654→0.769ms였다. 1만 건 수락은 열 구간 모두 12초 이내였다.

같은 Mock 계측을 켠 직전 전체 경로의 최대 5건 회차에서는 앞 7만 건과 뒤 3만 건의 쓰기가 1.046→1.727ms/영수증으로 65.2% 늘었고, 뒤 3만 건에 53.861초가 걸렸다. 워커 없이도 후반 지연이 관측됐다. 전체 경로에는 MySQL·Kafka·Redis와 실시간 요청이 포함되고 요청 도착 간격도 달라지므로, 두 회차 시간 차이 전체를 한 구성요소에 귀속할 수 없다. [전체 경로 10만 건](#영수증-동기화-정순-재측정과-마지막-3만-건의-저장-지연)

**목표까지 남은 차이**

100만 건 20분과 중간 기준 10만 건 120초에 필요한 평균은 약 833.33건/초다. 직전 전체 경로는 641.88건/초였고 마지막 수락은 155.793초였다. 중간 기준까지 35.793초 단축, 또는 처리량 29.8% 향상이 필요하다. 실시간 API p95는 20.26ms로 50ms 이하였다. 같은 처리량이 유지된다고 단순 환산하면 100만 건은 약 25분 58초다. 이 구성에서 최종 목표 달성 여부는 전체 경로 100만 건 실측으로 판단한다. [단계별 목표](../PLAN.md#예약-캠페인-100만-건을-20분-안에-수락하는-실험)

**실행 조건과 정합성**

- 로컬 Docker 소켓과 루프백만 사용했다. 같은 CPU 0–3에서 Mock과 발송용 JVM 두 개에 각각 별도 메모리 한도를 적용했다. Mock은 768MiB, 추가 스왑 한도 384MiB, JVM 힙 설정 128MiB였다. 각 발송 JVM은 실험용 워커 로직을 거치지 않고 기존 `HttpPushProvider`로 두 HTTP 호출을 동시에 보냈다. 동시 호출 최대 4개를 관측했다. 실제 AWS·FCM 연결 및 실시간 API 트래픽은 실험 경로에 없다.
- 직전 전체 경로와 같은 Java 21 런타임 클래스 387개, 의존 JAR 121개, JRE 이미지와 합성 캠페인 파일을 사용했다. 파일 H2의 `WRITE_DELAY=0`, `CHECKPOINT SYNC`가 반환된 뒤 응답하는 Mock, 정상 응답 지연 1ms, 영수증 묶음 크기 최대 5건·수집 대기 1ms를 유지했다. 닫힌 루프의 발송기 네 개가 각 600건을 예열하고 각 25,000건을 보냈다. 요청·응답 ID의 임시 대조 파일은 본 발송 후 전용 Docker 볼륨에만 썼다.
- 본 발송 요청 100,000건을 모두 고유 수락했다. Mock을 정상 종료하고 같은 H2 파일을 읽기 전용으로 다시 열어 예열까지 102,400개 응답에서 본 요청 키·영수증 ID를 대조했다. 누락·추가 수락·중복 영수증 ID·멱등 재응답·HTTP 오류는 0건이었다. 세 JVM 모두 종료 코드 0이었고 OOM 종료는 없었다.
- 시각 표본 100,000개를 다시 정렬해 구간별 시간·동기화 횟수·묶음 분포·평균을 검산했다. 원자료로 요약 JSON을 다시 생성해 바이트까지 같음을 확인했다. Python 계측 테스트 57개가 통과했다. 기존 1만 건 발송기는 해당 런타임으로 재컴파일했고, 기본 `./gradlew --offline test`는 `UP-TO-DATE`였다. 종료 뒤 전용 컨테이너·네트워크·볼륨은 각각 0개였다. [발송 실행기](../scripts/run_direct_mock.py) · [Mock과 발송기](../scripts/experiments/DirectMockReceiptTrial.java) · [집계와 대조](../scripts/experiments/summarize_direct_receipt_groups.py)

직전 그룹 시간 계측 런타임과 동일한 합성 캠페인 UUID 파일, 새 출력 디렉터리를 사용한다.

```sh
python3 -B scripts/run_direct_mock.py runtime runs/direct-100k synthetic-id.txt --grouped-100k
python3 -B -m scripts.experiments.summarize_direct_receipt_groups runs/direct-100k \
  docs/experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json result.json
```

## 직접 HTTP 발송과 워커 MySQL 커밋 동시 실행

로컬 Linux Docker에서 2026-12-07 09:10 KST에 본 발송을 시작했다. 합성 캠페인 10만 건을 같은 HTTP Mock에 직접 보냈을 때, 워커의 MySQL 선점·결과 저장을 병행한 회차는 마지막 수락까지 151.289초(660.99건/초)가 걸렸다. 같은 날 06:36의 단독 회차는 102.785초(972.90건/초)였다. 95,000번째 수락은 97.531초에서 142.430초로 늘었다. 두 회차 모두 AWS나 외부 공급자 호출 없이 실행했다. [이번 실험 자료](experiments/s9-local-direct-mock-mysql-100k-2026-12-07.json) · [직전 단독 실험 자료](experiments/s9-local-direct-mock-100k-2026-12-07.json)

### 직접 호출에 추가한 MySQL 작업

- 두 JVM의 HTTP 발송기 네 개가 각각 앞 요청의 응답을 받은 뒤 다음 요청을 보냈다. Mock은 768MiB, JVM 최대 힙 128MiB, 스왑 384MiB, 응답 지연 1ms였다. H2 영수증을 최대 5건씩 모으고 최대 1ms 기다린 뒤 동기화를 마쳐야 202를 반환했다. 두 회차는 같은 Java 런타임·앱 클래스·의존 JAR·합성 캠페인·CPU 0–3을 사용했다.
- 추가한 로컬 MySQL 8.4.8은 같은 CPU 집합에 2 CPU 한도와 메모리 2GiB, InnoDB 버퍼 풀 512MiB를 사용했다. 바이너리 로그를 켜고 `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`을 확인했다. Flyway와 캠페인 대상 저장기로 행을 준비하고 MySQL을 정상 종료·재시작한 다음, HTTP와 DB에서 예열 2,400건을 마치고 시간을 재기 시작했다.
- 별도 JDBC 세션 네 개에서 앱의 `WorkerStore.claimCampaignBatch`로 5건씩 선점했다. HTTP 발송기는 응답으로 받은 영수증 ID를 순서대로 공유 메모리에 기록했다. DB 스레드는 해당 영수증 5개가 도착하면 `WorkerStore.complete`를 같은 트랜잭션으로 커밋했다. HTTP는 DB를 기다리지 않았고 DB도 영수증을 기다리는 동안 트랜잭션을 열어두지 않았다. 측정한 작업은 성공 경로의 선점과 결과 저장이었다. Kafka·Redis·실시간 API 부하는 실행 범위에서 제외했다.
- MySQL 세션별 `Com_commit` 증가량은 모두 10,000회였다. JDBC 커밋 종료 시각으로 집계한 선점 20,000회와 결과 20,000회가 일치했다. 마지막 HTTP 수락까지 선점 20,000회·결과 19,999회가 끝났다. 남은 결과 커밋 1회(5건)는 그로부터 4.706ms 후에 끝났다.

### 1만 건마다 비교한 수락과 동기화

각 칸의 두 값은 단독 / MySQL 병행 순서다. 수락 구간은 서버의 고유 캠페인 수락 순서로 잘랐다. H2 시간은 물리적 `CHECKPOINT SYNC` SQL 한 번의 경과 시간이다. 두 수락 구간에 걸친 묶음은 마지막 영수증이 수락된 구간에 한 번 배정했다. MySQL 커밋은 완료 시각으로 배정했다.

| 누적 건수 | 1만 건 수락(초) | 차이(초) | 누적 수락(초) | H2 동기화 평균(ms/회) | H2 동기화 p95(ms/회) | MySQL 선점 / 결과 커밋 횟수 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 9.304 / 10.794 | +1.490 | 9.304 / 10.794 | 0.522 / 0.841 | 0.797 / 1.784 | 2,001 / 1,997 |
| 20,000 | 9.618 / 10.296 | +0.678 | 18.922 / 21.090 | 0.505 / 0.721 | 0.745 / 1.288 | 2,000 / 2,001 |
| 30,000 | 10.295 / 9.926 | -0.369 | 29.217 / 31.016 | 0.655 / 0.656 | 0.941 / 1.198 | 2,000 / 2,000 |
| 40,000 | 10.622 / 13.900 | +3.278 | 39.840 / 44.916 | 0.659 / 1.278 | 0.899 / 4.318 | 2,001 / 2,000 |
| 50,000 | 9.942 / 19.698 | +9.756 | 49.782 / 64.614 | 0.556 / 2.511 | 0.934 / 5.886 | 1,999 / 1,999 |
| 60,000 | 10.205 / 16.661 | +6.456 | 59.987 / 81.275 | 0.554 / 2.043 | 0.858 / 5.437 | 2,001 / 2,002 |
| 70,000 | 10.178 / 16.304 | +6.126 | 70.165 / 97.579 | 0.575 / 2.048 | 0.851 / 5.553 | 1,999 / 1,999 |
| 80,000 | 10.420 / 17.079 | +6.659 | 80.585 / 114.658 | 0.562 / 2.015 | 0.856 / 5.783 | 1,999 / 1,998 |
| 90,000 | 11.320 / 17.851 | +6.530 | 91.905 / 132.509 | 0.654 / 2.267 | 1.238 / 6.081 | 2,002 / 2,002 |
| 100,000 | 10.880 / 18.780 | +7.900 | 102.785 / 151.289 | 0.769 / 2.415 | 1.977 / 6.126 | 1,998 / 2,001 |

### 마지막 3만 건과 영수증 대조

- 단독 회차의 뒤 3만 건은 32.621초, 병행 회차는 53.710초였다. 같은 건수를 수락하는 데 21.089초(+64.6%)가 더 걸렸다. 앞 7만 건의 차이는 27.414초(+39.1%)였다. 병행 회차의 지연은 3만~4만 구간부터 커졌고, 4만~5만 구간의 증가폭이 9.756초로 가장 컸다.
- 뒤 3만 건의 H2 동기화 평균은 0.657→2.231ms/회(3.40배), p95는 1.412→6.020ms/회였다. 같은 구간의 물리 동기화 횟수는 13,671→13,243회였고, 해당 SQL 호출의 경과 시간을 합하면 8.978→29.548초였다. 영수증마다 관측한 쓰기 시간(INSERT와 동기화)은 평균 1.030→2.708ms였다.
- 병행 회차 안에서 MySQL의 실제 JDBC 선점 커밋은 앞 7만 건 평균 2.545ms에서 뒤 3만 건 3.895ms로, 결과 커밋은 2.598ms에서 3.998ms로 늘었다. 같은 구간에서 두 저장소의 동기화가 함께 느려졌다. 공유 디스크 대기와 CPU 스케줄링 대기의 기여도는 이 비교만으로 분리할 수 없다. 후속 실험에서 두 조건을 역순으로 반복해 같은 구간의 파일 I/O와 CPU 대기를 측정했다. [역순 계측 결과](#직접-http-역순-비교에서-본-파일-동기화와-cpu-대기)
- 서버의 고유 캠페인 수락 100,000건과 예열 2,400건을 확인했다. Mock을 정상 종료한 뒤 파일 H2를 읽기 전용으로 다시 열어 HTTP 응답의 요청 ID·영수증 ID 102,400쌍과 전부 대조했다. MySQL도 같은 영수증으로 합성 대상별 수락 완료 1건·완료된 발송 시도 1건을 확인했다. 두 원장 모두 유실·중복 0건이었고, Mock 멱등 재응답·HTTP 오류는 0건이었다.
- 병행 직접 호출은 10만 건 120초 기준을 31.289초 초과했다. 실시간 API p95와 실제 단말 도착은 이번 실험에서 측정하지 않았다. 10만 건 측정과 원시 추적 재집계를 새로 실행했고, Python 분석 테스트 59개가 통과했다. Gradle 기본 `test`는 기존 결과를 재사용했다. 종료 후 이번 실험의 컨테이너와 볼륨이 모두 제거된 것을 확인했다.

이번 비교는 각 조건 1회다. 재현할 때는 단독 실험과 같은 계측 런타임과 합성 ID 파일을 `scripts/run_direct_mock.py`에 넘기고 `--grouped-100k --worker-mysql-load`로 실행한다. `python3 -m scripts.experiments.compare_direct_worker_mysql`은 병행 회차 디렉터리, 기존 단독 JSON, 단독 원시 결과 디렉터리, 새 출력 파일을 순서대로 받는다. 두 회차의 원시 추적에서 1만 건별 경계를 다시 계산하고 DB 커밋 추적과 대조한다.

## 직접 HTTP 역순 비교에서 본 파일 동기화와 CPU 대기

2026-12-07 서울 시각 09:29에 MySQL 병행, 09:31에 Mock 단독 본 발송을 시작했다. 각각 로컬에서 합성 캠페인 10만 건을 모두 수락했다. 마지막 수락은 병행 143.601초(696.37건/초), 단독 115.581초(865.20건/초)였다. 95,000번째 수락은 병행 133.485초, 단독 109.506초였다. 10만 건 120초 기준을 병행은 23.601초 초과했고 단독은 4.419초 앞섰다. [이번 원시 자료의 요약과 해시](experiments/s9-local-direct-mock-mysql-reverse-100k-2026-12-07.json) · [정순 비교](experiments/s9-local-direct-mock-mysql-100k-2026-12-07.json)

### 순서를 바꿔도 재현된 후반 지연

정순은 기존 단독→병행, 역순은 이번 병행→단독이다. 완료한 회차만 비교했다. 지난 정순과 이번 역순 모두 MySQL을 함께 돌릴 때 뒤 3만 건이 오래 걸렸다. 이번 역순에서 전체 차이 28.020초 중 25.056초(89.4%)가 뒤 3만 건에서 발생했다.

| 실행 순서 | 구간 | 단독 수락(초) | MySQL 병행 수락(초) | 병행 시 증감 |
| --- | --- | ---: | ---: | ---: |
| 정순 | 앞 7만 | 70.165 | 97.579 | +27.414초 (+39.1%) |
| 정순 | 뒤 3만 | 32.621 | 53.710 | +21.089초 (+64.6%) |
| 정순 | 전체 10만 | 102.785 | 151.289 | +48.503초 (+47.2%) |
| 역순 | 앞 7만 | 80.240 | 83.205 | +2.965초 (+3.7%) |
| 역순 | 뒤 3만 | 35.341 | 60.396 | +25.056초 (+70.9%) |
| 역순 | 전체 10만 | 115.581 | 143.601 | +28.020초 (+24.2%) |

### 1만 건마다 비교한 수락과 자원 대기

아래 표의 두 값은 단독 / 병행 순서다. 첫 시간은 해당 1만 건의 고유 Mock 수락에 걸린 시간이다. H2 체크포인트는 SQL 호출 한 번의 경과 시간, H2 파일 동기화는 영수증 파일에 대한 Java `FileChannel.force` 호출 한 번의 경과 시간이다. 물리 체크포인트는 묶음의 마지막 수락, 파일 동기화는 호출 완료 시각을 기준으로 배정했다.

| 누적 수락 | 1만 건 수락(초) | 누적 수락(초) | H2 체크포인트 평균(ms/회) | H2 파일 동기화 평균(ms/회) | Mock I/O 대기(%) | Mock CPU 대기(%) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 11.115 / 11.207 | 11.115 / 11.207 | 0.710 / 0.805 | 0.696 / 0.786 | 0.99 / 1.10 | 6.27 / 9.57 |
| 20,000 | 11.457 / 10.428 | 22.572 / 21.635 | 0.718 / 0.836 | 0.721 / 0.826 | 1.08 / 1.33 | 2.13 / 4.12 |
| 30,000 | 11.274 / 10.317 | 33.846 / 31.952 | 0.884 / 0.772 | 0.869 / 0.765 | 1.15 / 1.26 | 1.39 / 3.98 |
| 40,000 | 13.234 / 10.464 | 47.080 / 42.416 | 1.168 / 0.679 | 1.162 / 0.672 | 1.12 / 1.38 | 1.54 / 3.95 |
| 50,000 | 10.673 / 9.562 | 57.753 / 51.978 | 0.671 / 0.620 | 0.666 / 0.615 | 2.10 / 1.35 | 1.39 / 3.26 |
| 60,000 | 11.169 / 13.390 | 68.922 / 65.368 | 0.801 / 1.263 | 0.798 / 1.254 | 2.69 / 3.87 | 1.18 / 4.14 |
| 70,000 | 11.319 / 17.837 | 80.240 / 83.205 | 0.801 / 2.452 | 0.797 / 2.446 | 2.21 / 6.75 | 1.52 / 1.89 |
| 80,000 | 11.569 / 21.994 | 91.810 / 105.199 | 0.755 / 2.870 | 0.752 / 2.862 | 2.99 / 7.54 | 1.34 / 1.97 |
| 90,000 | 11.861 / 19.918 | 103.670 / 125.117 | 0.854 / 2.792 | 0.848 / 2.783 | 3.27 / 7.22 | 1.54 / 2.14 |
| 100,000 | 11.911 / 18.484 | 115.581 / 143.601 | 0.739 / 2.717 | 0.734 / 2.712 | 2.61 / 7.71 | 1.53 / 1.25 |

### 두 저장소에서 실제로 늘어난 대기

| 조건·구간 | H2 파일 동기화 평균(ms/회) | Mock I/O 대기 | Mock CPU 대기 | MySQL I/O 대기 | MySQL CPU 대기 | 리두 / 바이너리 로그 동기화 평균(ms/회) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 단독·앞 7만 | 0.812 | 1.60% | 2.18% | — | — | — |
| 단독·뒤 3만 | 0.775 | 2.95% | 1.47% | — | — | — |
| 병행·앞 7만 | 1.049 | 2.87% | 4.24% | 7.83% | 4.68% | 0.373 / 0.881 |
| 병행·뒤 3만 | 2.789 | 7.48% | 1.81% | 14.97% | 2.64% | 0.897 / 2.355 |

- 뒤 3만 건의 H2 파일 동기화는 단독 13,582회·누적 10.532초, 병행 12,870회·누적 35.892초였다. 병행 회차에서 호출 횟수는 줄고 평균 시간은 0.775→2.789ms(3.60배)로 늘었다. 후반 수락 차이 25.056초와 같은 구간에서 파일 동기화 누적 시간 차이는 25.360초였다.
- 병행 회차의 앞 7만→뒤 3만 건에서 MySQL 리두 로그 동기화는 평균 0.373→0.897ms, 바이너리 로그 동기화는 0.881→2.355ms로 늘었다. JDBC에서 잰 실제 선점 커밋도 1.932→5.248ms, 결과 커밋은 2.013→5.300ms였다.
- 같은 병행 회차에서 Mock의 I/O 대기는 2.87→7.48%, MySQL은 7.83→14.97%로 늘었다. CPU 대기는 각각 4.24→1.81%, 4.68→2.64%로 줄었고 CPU 쿼터로 제한된 주기는 두 역할 모두 0회였다. 두 cgroup이 기록한 블록 장치는 모두 `254:0`이었다. 이번 4 CPU 환경에서는 후반 지연의 다음 조사 지점으로 두 저장소의 영속 쓰기를 우선한다.
- Linux PSI의 `some`은 해당 컨테이너 태스크 중 적어도 하나가 자원을 기다린 시간 비율이다. JFR·MySQL 동기화와 PSI는 서로 겹칠 수 있어서 수치를 더해 원인별 기여율로 환산할 수 없다. 호스트 물리 디스크 수준의 경합은 별도 검증이 필요하다. [Linux PSI](https://docs.kernel.org/accounting/psi.html) · [OpenJDK 21 파일 동기화 이벤트](https://github.com/openjdk/jdk21u/blob/master/src/jdk.jfr/share/classes/jdk/jfr/events/FileForceEvent.java) · [MySQL 8.4 파일 대기 집계](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-file-summary-tables.html)

### 실행 조건과 정합성

- CPU 0–3, 동시 직접 HTTP 4개(두 JVM), Mock 768MiB·힙 상한 128MiB, H2 영수증 최대 5건·수집 대기 1ms, 응답 지연 1ms를 두 회차에 고정했다. 병행은 직전과 같은 MySQL 8.4.8을 2 CPU·2GiB로 띄웠다. 선점·결과 5건 단위와 로그 내구성 설정 두 개(`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`)를 유지했다. 각 회차에 측정 전 예열 2,400건을 보냈다. 이번 범위는 로컬 Mock 수락까지이며 실시간 API p95·단말 수신·100만 건 발송은 측정하지 않았다.
- 완료한 두 회차에서 각각 HTTP 응답과 재개방한 H2 원장의 요청 ID·영수증 ID 102,400쌍이 일치했다(합계 204,800쌍). 누락·중복 수락·멱등 재응답·HTTP 오류는 모두 0건이었다. MySQL 병행 회차에서는 같은 102,400건이 대상마다 발송 시도 한 번과 수락 완료 한 번으로 남았다. 본 발송 실제 선점·결과 커밋은 각각 20,000회였다. 마지막 결과 커밋은 마지막 HTTP 수락 10.042ms 뒤에 끝났다.
- 두 회차 모두 영수증 파일 한 개에 대한 JFR 이벤트를 tmpfs에 수집했고 손실은 0바이트였다. 전체 H2 파일 동기화 수(병행 41,894회·단독 45,021회)가 각 회차의 영수증 체크포인트 수와 일치했다. Linux 카운터 읽기는 수락 경계 후 병행 최대 18.248ms, 단독 최대 6.517ms에 끝났다. MySQL은 2,000건 간격의 이력 50개 모두에서 이전 커서가 남아 있었고 독립 집계의 사건 수 범위를 벗어난 건수는 0이었다. MySQL 커서 표본은 수락 경계보다 최대 171.960ms 늦었다.
- 한 JDBC 세션의 UTC 완료 시각이 1회 3.924ms 역행했다. 두 시각 모두 6만~7만 건 구간에 있었고 가장 가까운 구간 경계까지 3초 이상 남아 있었다. 커밋 순번과 원래 타임스탬프를 보존해 같은 구간에서만 집계했다. 커밋 경과 시간은 단조 시계로 측정했다. 경계를 넘는 역행은 집계를 실패시키는 회귀 테스트를 추가했다.

### 중단 회차와 재현

첫 병행 시도는 `HTTP_UNKNOWN_TIMEOUT`과 `HTTP_UNKNOWN_IO`가 기록되며 중단됐다. 네 직접 발송기의 공유 메모리에서 예열을 제외하고 적어도 60,274건의 성공 응답을 확인했다. 정확한 중단 시점 수락 건수와 마지막 수락 시각은 첫 시도에 저장되지 않아 해당 회차의 최종 유실·중복은 판정할 수 없다. 시간 제한을 유지하고 새 빈 원장에서 병행→단독 순으로 다시 실행했다.

실험기는 이후 발송 실패 시각을 공유하고 Mock이 그 시점까지 확인한 고유 수락 건수와 마지막 수락 시각을 원자적으로 저장한다. 별도 로컬 재현에서 4건 성공 뒤 응답 시간 초과를 주입해 4건과 마지막 수락 시각이 파일에 남은 것을 확인했다. 10만 건 두 정상 회차에는 시간 초과를 주입하지 않았다. 원시 수락 시각 20만 개와 1만 건 구간 20개를 독립 계산으로 대조했다. Python 분석 테스트 62개가 통과했고 Gradle 기본 테스트는 기존 결과를 재사용했다. 실험 레이블에 해당하는 로컬 컨테이너·볼륨·네트워크가 모두 정리됐다.

재실행은 기존 계측 런타임과 합성 캠페인 ID 파일을 `scripts/run_direct_mock.py`에 넘긴다. 첫 회차는 `--grouped-100k --resource-waits --worker-mysql-load`, 두 번째는 `--grouped-100k --resource-waits`로 실행한다. `python3 -m scripts.experiments.summarize_direct_resource_waits`에 두 결과 디렉터리(`01-with-mysql`, `02-direct`)의 부모 경로, 직전 정순 비교 JSON, 출력 파일을 전달하면 된다.

후속 실험에서 두 저장 경로를 교차 측정하고 커널 마운트와 블록 장치별 쓰기를 확인했다. [저장 경로 비교](#h2-영수증-쓰기-계층과-전용-볼륨-교차-비교)

## H2 영수증 쓰기 계층과 전용 볼륨 교차 비교

2026-12-07 로컬 Docker에서 H2 영수증 파일 위치만 바꾸어 직접 HTTP 발송과 워커의 MySQL 트랜잭션을 함께 실행했다. 쓰기 계층 → 전용 볼륨 → 전용 볼륨 → 쓰기 계층 순서로 각 10만 건을 측정했다. 마지막 쓰기 계층 순번은 두 번 중단된 뒤 세 번째 시도에 완료했다. 아래 시간은 예열 후 본 발송 시작부터 Mock이 수락한 시점까지다. [구간별 측정 자료와 체크섬](experiments/s9-local-h2-receipt-storage-100k-2026-12-07.json)

| 실행 순서 | 첫 수락(ms) | 95% 수락(초) | 마지막 수락(초) | 초당 수락 | 앞 7만(초) | 뒤 3만(초) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 쓰기 계층 ① | 49.63 | 150.423 | 156.430 | 639.3 | 122.966 | 33.464 |
| 전용 볼륨 ② | 35.14 | 121.905 | 133.016 | 751.8 | 88.705 | 44.310 |
| 전용 볼륨 ③ | 29.40 | 146.719 | 154.400 | 647.7 | 94.086 | 60.314 |
| 쓰기 계층 ④ | 32.29 | 144.502 | 160.238 | 624.1 | 98.789 | 61.449 |

완료한 회차 기준으로 전용 볼륨은 정순에서 23.414초(15.0%), 역순에서 5.838초(3.6%) 빨랐다. 저장 경로별 두 회차 평균은 쓰기 계층 158.334초, 전용 볼륨 143.708초로 14.626초(9.2%) 차이였다. 두 회차의 총 수락 건수를 총 경과 시간으로 나눈 처리량은 각각 631.6건/초, 695.9건/초였다. 뒤 3만 건에서 전용 볼륨은 정순에서 10.846초 더 걸렸고 역순에서 1.135초 덜 걸렸다. 두 순서 모두 앞 7만 건에서 얻은 단축이 더 컸다.

10만 건 120초를 충족한 회차는 0/4회다. 가장 빠른 직접 발송도 133.016초(751.8건/초)로 13.016초 초과했다. 실시간 API를 함께 호출한 직전 전체 경로의 최대 5건 묶음은 155.793초, 실시간 API p95는 20.26ms였다. 전체 경로에서 35.793초 단축이 남았고, 목표 처리량은 100만 건을 20분에 수락하는 데 필요한 833.3건/초다. 이번 실험에서 실시간 API p95와 100만 건 도달 시간은 측정하지 않았다. [직전 전체 경로 자료](experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json)

### 1만 건별 수락과 파일 동기화

각 칸은 해당 1만 건의 수락 시간(초) / H2 영수증 파일 동기화 한 번의 평균 시간(ms)이다.

| 누적 수락(만 건) | 쓰기 계층 ① | 전용 볼륨 ② | 전용 볼륨 ③ | 쓰기 계층 ④ |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 13.578 / 1.228 | 15.534 / 1.311 | 15.439 / 1.395 | 11.812 / 0.860 |
| 2 | 17.028 / 2.010 | 12.509 / 1.019 | 14.420 / 1.346 | 10.336 / 0.769 |
| 3 | 17.153 / 2.274 | 11.012 / 0.865 | 13.846 / 1.345 | 16.155 / 1.780 |
| 4 | 19.032 / 2.387 | 10.936 / 0.811 | 11.147 / 0.902 | 15.822 / 1.330 |
| 5 | 17.206 / 2.066 | 13.332 / 1.183 | 11.119 / 0.914 | 12.786 / 1.162 |
| 6 | 19.731 / 2.375 | 11.852 / 0.989 | 13.570 / 1.294 | 16.268 / 1.724 |
| 7 | 19.238 / 2.450 | 13.531 / 1.522 | 14.545 / 1.444 | 15.610 / 1.430 |
| 8 | 9.983 / 0.646 | 11.358 / 0.909 | 17.177 / 1.925 | 15.783 / 1.440 |
| 9 | 10.967 / 0.836 | 16.044 / 1.759 | 18.849 / 2.498 | 20.981 / 2.554 |
| 10 | 12.514 / 1.031 | 16.908 / 1.964 | 24.288 / 4.061 | 24.684 / 3.135 |

### 같은 구간에서 본 H2와 MySQL

| 회차·구간 | 묶음 크기(건) | H2 체크포인트(ms/묶음) | H2 파일 동기화(ms/회) | MySQL 리두 / 바이너리 로그(ms/회) | MySQL 선점 / 결과 커밋(ms/회) | Mock / MySQL I/O 대기(%) | Mock / MySQL CPU 대기(%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 쓰기 계층 ①·앞 7만 | 2.20 | 2.115 | 2.105 | 0.858 / 1.983 | 4.718 / 4.753 | 4.92 / 12.48 | 2.96 / 3.19 |
| 쓰기 계층 ①·뒤 3만 | 2.47 | 0.836 | 0.829 | 0.258 / 0.710 | 1.393 / 1.423 | 2.19 / 7.00 | 3.77 / 5.04 |
| 전용 볼륨 ②·앞 7만 | 2.36 | 1.111 | 1.099 | 0.431 / 0.948 | 2.126 / 2.179 | 2.63 / 7.92 | 5.84 / 6.75 |
| 전용 볼륨 ②·뒤 3만 | 2.32 | 1.563 | 1.556 | 0.522 / 1.455 | 3.196 / 3.211 | 5.13 / 12.98 | 2.58 / 3.02 |
| 전용 볼륨 ③·앞 7만 | 2.19 | 1.247 | 1.237 | 0.503 / 1.178 | 2.734 / 2.675 | 3.14 / 9.37 | 4.05 / 4.12 |
| 전용 볼륨 ③·뒤 3만 | 2.40 | 2.799 | 2.791 | 0.853 / 2.396 | 4.888 / 5.149 | 6.50 / 18.58 | 2.10 / 2.82 |
| 쓰기 계층 ④·앞 7만 | 2.25 | 1.318 | 1.305 | 0.511 / 1.181 | 2.783 / 2.773 | 2.98 / 8.98 | 4.63 / 5.16 |
| 쓰기 계층 ④·뒤 3만 | 2.14 | 2.384 | 2.369 | 0.732 / 2.107 | 4.452 / 4.408 | 6.07 / 15.15 | 3.28 / 4.69 |

전용 볼륨 두 회차에서 앞 7만→뒤 3만 건의 H2 파일 동기화는 1.099→1.556ms, 1.237→2.791ms로 늘었다. 같은 구간에 MySQL 결과 커밋도 2.179→3.211ms, 2.675→5.149ms로 늘었다. 쓰기 계층의 첫 회차에서는 두 지표가 모두 줄었고, 마지막 회차에서는 모두 늘었다. 파일 동기화와 커밋 대기는 같은 구간에서 움직였지만, 지연이 집중된 구간은 회차마다 달랐다.

Docker Engine 29.9.2의 `overlay2`에서 H2 파일 `/lab/.mock-data/acceptances.mv.db`는 쓰기 계층일 때 컨테이너 루트 `overlay`에, 전용 볼륨일 때 별도 마운트 `/lab/.mock-data`의 `ext4`에 있었다. 파일 존재와 쓰기 가능 여부, 커널 마운트와 Docker 마운트 유형을 확인했다. MySQL은 항상 `/var/lib/mysql`의 별도 볼륨을 썼다. 두 볼륨의 파일시스템 장치 번호는 `254:1`이었고, 네 회차 모두 Mock과 MySQL의 실제 쓰기 카운터는 VM 블록 장치 `254:0`에 올라갔다. 저장 경로는 달라졌지만 이 구성에서는 디스크 I/O를 서로 독립시킬 수 없었다. 호스트 물리 디스크의 포화 여부는 이번 계측 범위 밖이다. [Docker 볼륨 저장 방식](https://docs.docker.com/engine/storage/volumes/)

후속 회차에서 같은 응답 제한으로 직전 구간의 파일 동기화와 VM 블록 장치 대기를 보존하고 요청 시각과 대조했다. [시간 초과 진단](#http-시간-초과-전후의-h2-동기화와-mysql-로그-및-vm-디스크-대기)

### 실행 조건과 검증

네 회차 모두 Mac의 Docker Linux/arm64 VM 안에서 실행했다. CPU 0–3, 동시 HTTP 4개(두 클라이언트 JVM), Mock 768MiB·힙 상한 128MiB, 응답 지연 1ms, 영수증 최대 5건·수집 대기 1ms를 고정했다. MySQL 8.4.8은 2 CPU·2GiB·버퍼 풀 512MiB를 사용했다. 매번 빈 H2 원장과 새 MySQL 볼륨으로 시작해 데이터를 준비하고 MySQL을 정상 재시작한 뒤 2,400건을 예열했다. 공통 런타임은 Java 21, H2 2.3.232, 워커 선점·결과 저장 JDBC 4개 연결이다.

H2 설정은 `WRITE_DELAY=0`이며 묶음을 하나의 INSERT로 저장하고 `CHECKPOINT SYNC`가 끝나야 HTTP 202를 반환한다. MySQL은 `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`로 고정했다. HTTP 클라이언트가 받은 실제 영수증 ID를 MySQL 작업에 넘기고, 5건 단위의 선점과 결과 저장을 각각 커밋했다. 직접 HTTP 발송에는 Kafka와 실시간 API가 참여하지 않는다.

1만 건 종료 시점은 Mock이 기록한 수락 순위로 정했다. H2 체크포인트는 묶음의 마지막 수락이 속한 구간에 한 번 배정하고, JFR 파일 동기화(`jdk.FileForce`)와 JDBC 커밋은 각각 종료 시각이 속한 구간에 배정했다. 구간 평균은 호출 수로 가중했다. Linux PSI는 각 역할의 태스크 한 개 이상이 해당 자원을 기다린 시간의 비율이다. 파일 동기화 시간, 커밋 시간, PSI는 서로 겹칠 수 있다.

완료한 회차마다 본 발송 100,000건과 예열 2,400건을 처리했다. Mock을 정상 종료한 뒤 H2를 읽기 전용으로 다시 열어 HTTP 영수증 ID와 대조했고, MySQL에서도 단일 시도와 같은 공급자 ID를 확인했다. 네 회차 합계 409,600쌍이 일치했고 누락·중복 수락은 0건이었다. 본 발송의 실제 JDBC 커밋은 회차마다 선점 20,000회·결과 20,000회였다. 마지막 Mock 수락까지 선점 20,000회·결과 19,999회가 끝났고 나머지 결과 1회도 완료됐다.

쓰기 계층은 총 4번 시도해 2번 완료했고, 전용 볼륨은 2번 모두 완료했다. 마지막 쓰기 계층 순번의 첫 두 시도는 양쪽 HTTP 클라이언트가 `HTTP_UNKNOWN_TIMEOUT`을 기록했다. 첫 중단 시점까지 23,144건(마지막 수락 KST 09:56:33.281, 실패 시각 09:56:34.242), 두 번째는 68,647건(10:00:07.084, 실패 시각 10:00:08.104)을 확인했다. 시각은 밀리초 단위로 절삭했고 JSON에는 원시 시각을 보존했다. 두 Mock 모두 OOM 종료 표시는 없었다. 이 두 시도의 최종 영수증 대조는 미완료이며 완료 회차의 평균과 정합성 합계에서 제외했다. 응답 제한 1초를 유지하고 매번 새 원장으로 재실행했다. 소수의 완료 회차와 중단 두 건만으로 저장 경로별 장애 확률을 추정하기는 어렵다.

별도 검산으로 원시 수락 시각 400,000개, 선점·결과 커밋 160,000개, 1만 건 구간 40개의 시간과 집계를 대조했다. Python 분석 테스트 65개가 새로 통과했고 직전 역순 비교 자료를 재계산한 JSON은 기존 파일과 바이트 단위로 일치했다. Gradle 기본 `test`는 기존 결과를 재사용했다. 실험 종료 후 해당 레이블로 남은 Docker 컨테이너·볼륨·네트워크는 0개였다.

재현할 때는 같은 계측 런타임과 합성 캠페인 ID 파일을 사용한다. 아래 루프를 비어 있는 결과 디렉터리에서 실행하면 각 회차마다 새 H2 원장과 MySQL 볼륨이 생긴다. 분석기는 각 회차의 런타임 해시·마운트·시간 순서·영수증·커밋과 1만 건 경계를 대조한다.

```sh
input=build/reports/s9-local-campaign-receipt-reverse-100k-20261207
out=build/reports/s9-local-h2-receipt-storage-rerun
for trial in 01-layer 02-volume 03-volume 04-layer; do
  python3 scripts/run_direct_mock.py "$input/runtime" "$out/$trial" "$input/synthetic-id.txt" \
    --grouped-100k --worker-mysql-load --resource-waits --receipt-storage "${trial#*-}" || break
done
python3 -m scripts.experiments.compare_direct_receipt_storage "$out" \
  docs/experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json "$out/verified.json"
```

실행이 중단되면 해당 회차 디렉터리에 로그와 중단 시점 수락 기록이 남는다. 같은 순번을 다시 실행할 때는 기존 디렉터리를 결과 루트 아래 `attempts/04-layer-1`처럼 옮겨 보존한 뒤 원래 이름으로 재실행한다. 분석기는 중단 시도와 완료 회차를 따로 집계한다.

## HTTP 시간 초과 전후의 H2 동기화와 MySQL 로그 및 VM 디스크 대기

2026-12-07 로컬 Docker의 H2 쓰기 계층에서 시간 초과가 발생해도 실패한 HTTP 요청, H2 영수증 파일, MySQL 리두·바이너리 로그, VM 블록 장치의 자료를 함께 회수했다. 직전 실험의 두 중단 시도에는 수락 건수와 시각만 있었다. 기존 숫자에 소급해 원인을 붙일 수 없어 응답을 지연한 대조 회차 1번과 무주입 부하 2번을 새로 실행했다. [이번 측정 자료](experiments/s9-local-direct-timeout-io-2026-12-07.json) · [직전 저장 경로 비교](experiments/s9-local-h2-receipt-storage-100k-2026-12-07.json)

### 실제로 중단된 시점

모든 회차의 목표는 예열 2,400건 이후 본 발송 100,000건이었다. 표의 수락 건수는 클라이언트가 실패를 관측한 시각까지 Mock 감사 필터가 202로 기록한 고유 캠페인 요청이다. 발송 시간은 클라이언트 단조 시계로 측정했고, 서버와의 정렬에는 같은 VM의 UTC 시각을 사용했다. 마지막 수락과 실패 시각은 한국 시각으로 밀리초까지 절삭했다.

| 회차 | 중단 시 수락 | 마지막 수락 시각 | 실패 시각 | 실패 호출 | 클라이언트 시작→서버 필터 진입 | 시간 초과→서버 필터 종료 |
| --- | ---: | --- | --- | ---: | ---: | ---: |
| 2초 응답 지연 주입 | 5,114 | 11:40:47.350 | 11:40:47.717 | 1,337.5ms | 0.318ms | 817.7ms |
| 무주입 ① | 218 | 11:43:20.367 | 11:43:21.201 | 1,194.5ms | 190.899ms | 568.4ms |
| 무주입 ② | 59,267 | 11:48:46.313 | 11:48:47.284 | 1,010.6ms | 0.176ms | 338.8ms |

지연 주입은 합성 캠페인 순번 5,001의 실제 영수증 저장 후 HTTP 응답만 보류했다. 실패한 요청 키가 주입 대상과 같았고 서버에서 측정한 보류 시간은 2,010ms였다. 세 회차 모두 기준이 된 클라이언트의 오류는 소켓 응답 시간 초과(`HTTP_UNKNOWN_TIMEOUT`)였다. 전체 발송기는 실패 상태를 반환했고 Mock의 OOM 표시는 없었다. 중단 뒤에도 진행 중이던 서버 호출이 끝날 수 있어 해당 수락 건수로 최종 원장이나 유실·중복 여부를 판정하지 않았다.

### 실패한 HTTP 호출과 겹친 저장 작업

| 회차 | H2 파일 동기화 한 번의 최장 겹침 | 요청 안에 온전히 속한 MySQL 표본 구간 | VM 디스크 표본 구간 | 디스크 busy / 평균 미완료 I/O |
| --- | ---: | ---: | ---: | ---: |
| 2초 응답 지연 주입 | 124.0ms | 548.8ms | 567.8ms | 54.4% / 2.13개 |
| 무주입 ① | 182.1ms | 0개 | 639.2ms | 55.4% / 0.71개 |
| 무주입 ② | 967.8ms | 853.9ms | 814.2ms | 86.6% / 18.30개 |

- **무주입 ①.** 서버 필터 진입 뒤 클라이언트 시간 초과까지 1,003.6ms였다. 이 구간을 포함한 실패 호출에서 H2 파일 동기화 3회가 관측됐다. MySQL 타이머를 읽는 간격이 최대 1,123.4ms로 벌어져 호출 안에 온전히 들어온 표본은 0개였다. 요청과 겹칠 가능성이 있는 리두·바이너리 로그 동기화의 최대값은 각각 367.6ms와 38.1ms였다. 이 수치로 첫 실패의 주된 대기를 특정할 수 없다.
- **무주입 ②.** H2 동기화는 HTTP 호출 시작 42.5ms 뒤에 시작해 클라이언트 시간 초과 187.0ms 뒤에 끝났다. 한 번의 호출이 총 1,154.8ms 걸렸고 클라이언트 대기와 967.8ms 겹쳤다. 실패 요청을 처리한 서블릿 스레드와 이 파일을 동기화한 스레드는 달랐다.
- 같은 H2 동기화와 MySQL 리두 로그 동기화(총 1,017.0ms)가 최소 692.2ms, 바이너리 로그 동기화(총 1,165.0ms)가 최소 923.1ms 겹쳤다. **클라이언트가 기다리는 동안 세 작업 모두가 동시에 진행된 구간은 최소 692.2ms**였다. VM 블록 장치 `254:0`에서는 경계가 요청 안에 든 두 표본 사이에 쓰기 123회, busy 705ms, 가중 I/O 시간 14,901ms를 기록했다. 이 814.2ms에서 평균 미완료 I/O가 18.30개였다. 같은 VM의 다른 작업도 장치 카운터에 포함된다.
- 후속 실험에서 합성 요청과 영수증 묶음 및 저장 스레드를 함께 추적했다. [요청별 계측](#실패-요청의-영수증-묶음과-저장소-잠금-대기) 지금 자료로는 두 번째 실패 당시 공유 저장장치에서 긴 동기화가 겹쳤다는 것까지 확인했다.

### 측정 방법과 검증 범위

- 직전의 Java 21 계측 런타임, 로컬 Linux/arm64 CPU 0–3, HTTP 동시 4개, Mock 768MiB·힙 상한 128MiB, H2 2.3.232 영수증 최대 5건·1ms·`CHECKPOINT SYNC`를 유지했다. 별도 MySQL 8.4.8 컨테이너는 2 CPU·2GiB, JDBC 연결 4개, 선점·결과 5건 커밋, 리두·바이너리 로그의 내구성 설정을 모두 1로 유지했다. 응답 제한은 세 회차 모두 1초였다. 각 회차의 원장과 DB는 새로 만들었다.
- `--timeout-io`는 수락 순위와 독립적으로 디스크와 MySQL 시계 표본을 각각 200ms 간격으로 요청한다. 각 링은 최대 128개 표본을 보유한다. 실패 전 최대 4초와 실패 후 약 1.4초를 회수한다. 이 관측 종료 이전에 완료한 파일 호출만 분석할 수 있다.
- JFR의 `jdk.FileForce`에서 해당 영수증 파일만 골라 시작·끝을 실패 호출과 겹쳐 보았다. MySQL은 관찰 전용 세션에서 같은 wait 타이머의 짧은 `SLEEP` 이벤트를 찍고, 그 종료를 감싼 UTC 읽기 두 개로 로그 동기화 시각의 범위를 제한했다. 가장 오래된 마커와 가장 최근 마커가 이력 조회 전후 모두 남아 있음을 확인했다. 겹침의 하한은 MySQL 작업이 가장 늦게 시작하고 가장 일찍 끝났다고 가정해 계산했다. 완료된 이벤트의 누적 시간을 합산해 원인별 기여율로 해석할 수는 없다. [Java 21 JFR Recording](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.jfr/jdk/jfr/Recording.html) · [MySQL 8.4 이벤트 시계](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-timing.html) · [MySQL 완료 이벤트 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-history-long-table.html)
- 디스크는 예열 중 Mock·MySQL이 실제 쓴 장치 번호를 찾아 `/proc/diskstats`를 읽었다. 표의 관측 시간과 장치 비율은 표본 시각 범위의 중점을 사용했다. 무주입 ②의 814.2ms는 경계 오차를 포함해 812.9–815.5ms였고 무주입 ①의 639.2ms는 363.0–915.5ms였다. 평균 미완료 I/O는 가중 I/O 시간의 증가분을 관측 시간으로 나눈 값이다. [Linux 디스크 통계 필드](https://docs.kernel.org/admin-guide/iostats.html)
- 세 원본의 1초 구간 12개와 실패 호출 3개를 독립 검산했다. 세 JFR의 손실 표시는 0바이트였다. 무주입 두 회차 모두 중단돼 이번 단계에서 새로운 10만 건 완료 시간이나 실시간 API p95를 얻지는 않았다. 별도의 정상 동작 점검에서 본 발송 48건과 예열 1건의 HTTP·H2 영수증이 모두 일치했고 MySQL에 서로 다른 본 발송 영수증 48개를 확인했다. Python 분석 테스트 70개가 통과했고 Gradle 기본 테스트는 기존 결과를 재사용했다.

정상 수락 후 진단 파일을 내보낼 경로에 일반 파일을 두어 저장 오류도 재현했다. 보고서에 `FileSystemException`이 남았고, 예열을 포함한 HTTP·H2 영수증 49쌍이 일치했다. MySQL에도 본 발송의 서로 다른 영수증 48개가 남았다. 실행기는 완료 보고서와 영수증·MySQL 자료를 먼저 회수한 뒤 선택 진단 파일을 복사한다.

아래 명령은 로컬 Docker와 직전에 사용한 계측 런타임을 사용한다. 첫 명령의 주입 회차는 시간 초과로 종료된다. 무주입 회차는 같은 명령에서 `--inject-timeout`을 빼고 새 출력 디렉터리를 사용한다. 중단 시에도 수락 기록은 `partial-mock-acceptance.json`, 진단 원본은 `direct-io-tail.json`에 남는다. 정상이면 재조회한 영수증과 MySQL 결과도 기존 완료 기록에 남는다.

```sh
input=build/reports/s9-local-campaign-receipt-reverse-100k-20261207
out=build/reports/s9-local-direct-timeout-io-rerun
python3 scripts/run_direct_mock.py "$input/runtime" "$out/rehearsal" "$input/synthetic-id.txt" \
  --grouped-100k --worker-mysql-load --resource-waits --receipt-storage layer --timeout-io --inject-timeout
python3 scripts/run_direct_mock.py "$input/runtime" "$out/natural-01" "$input/synthetic-id.txt" \
  --grouped-100k --worker-mysql-load --resource-waits --receipt-storage layer --timeout-io
python3 -m scripts.experiments.summarize_direct_timeout_io \
  docs/experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json \
  "$out/verified.json" "$out/rehearsal" "$out/natural-01"
```

## 실패 요청의 영수증 묶음과 저장소 잠금 대기

2026-12-07 로컬에서 실패 요청 한 건이 어느 묶음에 참여했고 어느 스레드의 저장을 기다렸는지 확인할 수 있게 했다. 직전 자연 시간 초과 두 회차는 218건·59,267건에서 중단됐고, 두 번째 호출은 다른 스레드의 H2 동기화와 967.8ms 겹쳤다. 당시의 요청별 묶음 번호는 남아 있지 않아 새 무주입 회차와 두 종류의 지연 대조 시험을 실행했다. [검증 결과 JSON](experiments/s9-local-direct-receipt-wait-2026-12-07.json) · [직전 시간 초과 기록](experiments/s9-local-direct-timeout-io-2026-12-07.json)

### 지연을 주입하지 않은 10만 건 세 회차

| 회차 | 첫 수락 | 95% 수락 | 마지막 수락 | 평균 처리량 | 마지막 수락 120초 |
| --- | ---: | ---: | ---: | ---: | --- |
| 1 | 30.4ms | 136.163초 | 146.390초 | 683.1건/초 | 26.390초 초과 |
| 2 | 39.4ms | 119.203초 | 125.282초 | 798.2건/초 | 5.282초 초과 |
| 3 | 41.5ms | 103.725초 | 114.379초 | 874.3건/초 | 5.621초 여유 |

세 회차 모두 캠페인 100,000건·예열 2,400건을 수락했다. 다시 연 H2와 HTTP 영수증은 총 307,200쌍이 일치했고 누락·중복 수락은 0건이었다. 별도 MySQL 워커 부하에서도 캠페인 영수증 300,000건·예열 7,200건이 일치했다. 지연 없는 세 회차에서는 HTTP 시간 초과가 발생하지 않았다.

완주 기록에서 저장소 진입 대기·묶음 수집·INSERT·체크포인트·반환 대기의 합이 가장 긴 **같은 요청 한 건**을 회차마다 골랐다. 1회차는 합계 188.2ms 중 INSERT 구간이 182.9ms, 2회차는 126.0ms 중 동기화 완료 후 반환 대기가 52.0ms, 3회차는 101.6ms 중 묶음 수집이 97.4ms였다. 이 합계는 일부 저장소 단계에 한정된다. HTTP 역직렬화·저장 전 조회·응답 전송은 별도로 걸린다. 직전 실패의 대기 위치를 이 회차로 소급해 결정할 수 없다.

### 의도한 두 지연을 구별한 결과

**영수증을 저장한 뒤 응답 보류.** 같은 10만 건 Docker 부하에서 합성 요청 하나의 응답만 2초 늦췄다. 클라이언트는 1,001.1ms에 시간 초과됐다. 해당 요청은 두 건 묶음의 작성자였다. 자기 묶음의 파일 동기화와 겹친 시간은 1.41ms였고, 영수증 저장소가 반환된 뒤부터 시간 초과까지 996.1ms가 흘렀다. 중단 시 캠페인 수락은 5,751건, 마지막 수락과 실패 시각은 각각 한국 시각 12:40:47.627과 12:40:47.628이었다. 이 수치는 실패 순간의 수락 건수다.

**작성자가 영수증을 저장하는 동안 체크포인트 보류.** 별도 로컬 루프백 HTTP 시험에서 두 요청을 같은 묶음에 넣고 세 번째를 저장소 잠금 앞에 세웠다. 실제 Mock의 체크포인트 호출에서 시험용 래치를 잡고, 세 `HttpPushProvider` 호출이 모두 `HTTP_UNKNOWN_TIMEOUT`을 반환한 뒤 실제 H2 체크포인트를 수행했다. 세 요청이 동시에 막혀 있음을 확인하고 나서 래치를 해제하기까지 1,000.023ms가 걸렸다. 아래 값에는 의도적으로 보류한 시간이 포함된다.

| 실제 요청 | 클라이언트 호출 | 시간 초과까지 확인한 구간 |
| --- | ---: | --- |
| 같은 묶음의 대기 요청 | 1,004.6ms | 1,003.0ms를 `timedWait`와 잠금 재획득에 사용 |
| 같은 묶음의 작성 요청 | 1,004.6ms | 1,002.3ms를 보류된 체크포인트 호출 안에서 사용 |
| 다음 묶음의 요청 | 1,002.0ms | 1,000.9ms를 앞선 묶음이 보유한 저장소 잠금 진입에 사용 |

해제 후 세 키를 각각 한 번 재시도했다. Mock은 각 키의 기존 영수증을 202로 반환했고, 재개방한 H2에는 예열 1행·본 발송 3행이 있었다. HTTP에서 받은 네 영수증 ID가 모두 원장과 일치했다. 이 대조는 로컬 Java 21과 실제 HTTP·H2로 실행했다. 워커와 MySQL 부하는 위의 10만 건 회차에 포함된다.

### 요청과 쓰기를 어떻게 연결했는가

- 그룹 번호는 한 회차의 영수증 저장소 안에서 부여했다. 첫 요청이 빈 묶음에 들어가면 새 번호를 만들고 나머지 요청은 같은 번호를 가진다. 저장소 잠금을 가진 스레드가 실제 쓰기를 시작할 때 작성자 스레드 번호를, H2 `CHECKPOINT SYNC` 전후에 시각을 남겼다. 요청이 자기 묶음에 참여하기 전 다른 묶음의 쓰기를 기다리는 경우도 추적했다.
- `synchronized (acceptances)` 직전과 진입 직후, `timedWait` 호출 직전과 반환 직후를 측정했다. 후자는 묶음 수집을 위해 잠금을 놓고 기다린 뒤 다시 획득하는 시간을 포함한다. 물리 쓰기 시간은 영수증 파일의 JFR `jdk.FileForce`를 그룹 쓰기 구간, 작성자 스레드, 클라이언트 시간 초과 시각과 교차해 계산했다. 한 요청에서 겹친 시간은 한 번만 셌다. [Java 21 Object.wait](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/lang/Object.html#wait(long,int))
- 실험 전용 옵션 `--receipt-wait`는 임시 폴더에 Mock 소스를 복사해 계측 패치를 적용한다. 실행 시 동결된 Java 21 런타임 앞에 실험용 클래스를 로드한다. 진단 데이터에는 요청 키, 수신자, 알림 본문이 들어가지 않는다. 최근 묶음 8,192개와 요청별 대기 32회로 범위를 제한하고, 원본에 이력 범위와 기록한 대기 횟수를 남긴다.
- 직전과 같은 로컬 Linux/arm64 CPU 0–3, 직접 HTTP 동시 4개, Mock 768MiB·힙 상한 128MiB, H2 2.3.232 쓰기 계층, 영수증 최대 5건·대기 1ms, HTTP 응답 제한 1초였다. MySQL 8.4.8은 2 CPU·2GiB, JDBC 4개 연결에서 실제 워커 선점·결과 트랜잭션을 최대 5건씩 커밋했다. 회차마다 새 DB와 H2를 쓰고 2,400건을 예열한 다음 본 발송 10만 건을 시도했다. Kafka·실시간 API·실제 단말은 이 직접 발송 경로 밖에 있다.

분석 회귀 테스트 77개가 통과했고 이전 세 회차의 JSON을 다시 생성해 바이트 단위로 일치함을 확인했다. 이번 네 회차의 원본 SHA-256과 수락 수를 다시 대조했다. 응답 지연 회차는 파일 이벤트와 잠금 대기의 교집합을 독립 계산했고, 정상 회차는 HTTP·H2 영수증을 검산했다. 세부 진단의 수집 오류와 네 회차의 JFR 데이터 손실은 모두 0이었다. 기본 Gradle `:test`는 캐시를 재사용했다. 별도로 `ReceiptSyncTest` 네 사례를 재실행해 실패·건너뜀 0건을 확인했다.

후속 4파티션·4컨슈머 전체 경로의 세 회차에서 캠페인과 실시간 목표를 함께 확인했다. [전체 발송 결과](#전체-발송-경로에서-느린-http-요청과-영수증-묶음-대조) 이번 95% 수락 시간은 캠페인 대상 95,000건이 수락될 때까지의 시간이다.

```sh
input=build/reports/s9-local-campaign-receipt-reverse-100k-20261207
out=build/reports/s9-local-direct-receipt-wait-rerun
mkdir -p "$out"
python3 -B scripts/run_direct_mock.py "$input/runtime" "$out/rehearsal" "$input/synthetic-id.txt" \
  --grouped-100k --worker-mysql-load --resource-waits --receipt-storage layer --timeout-io --receipt-wait --inject-timeout
for trial in natural-01 natural-02 natural-03; do
  python3 -B scripts/run_direct_mock.py "$input/runtime" "$out/$trial" "$input/synthetic-id.txt" \
    --grouped-100k --worker-mysql-load --resource-waits --receipt-storage layer --timeout-io --receipt-wait
done
python3 -B scripts/check_direct_receipt_wait.py "$input/runtime" "$out/checkpoint-control"
python3 -B -m scripts.experiments.summarize_direct_timeout_io \
  docs/experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json "$out/verified.json" \
  "$out/rehearsal" "$out/natural-01" "$out/natural-02" "$out/natural-03" --store-control "$out/checkpoint-control/check.json"
```

`rehearsal`은 클라이언트 시간 초과 시 실패 종료한다. 종료 시각까지 수락한 캠페인 건수는 `partial-mock-acceptance.json`, 파일 이벤트와 해당 요청의 묶음·잠금 구간은 `direct-io-tail.json`에 남는다.

## 전체 발송 경로에서 느린 HTTP 요청과 영수증 묶음 대조

캠페인 대상 10만 건을 미리 준비한 뒤 Kafka·Redis·Worker·MySQL·HTTP Mock을 모두 거치는 세 회차를 순서대로 실행했다. 예약 시각부터 마지막 고유 수락까지 120초, 발송 중 실시간 API p95 50ms를 기준으로 삼았다. 실시간 목표는 3/3회, 두 목표는 0/3회 충족했다. [측정 자료와 구간별 검산 결과](experiments/s9-local-campaign-slow-receipts-100k-2026-12-07.json)

| 10만 건 회차 | 첫 수락 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 실시간 POST 수 | 실시간 p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 기준 | 0.216초 | 180.639초 | 198.219초 | 504.5건 | 936건 | 20.27ms |
| 느린 요청 추적 | 0.214초 | 168.321초 | 175.768초 | 568.9건 | 840건 | 16.00ms |
| 저장 오류 보완 후 재측정 | 0.130초 | 189.287초 | 215.030초 | 465.1건 | 974건 | 34.31ms |

10만 건을 120초에 수락하려면 평균 833.33건/초가 필요하다. 이번에 가장 빨랐던 회차를 기준으로 55.768초 단축, 처리량으로는 46.5% 향상이 남았다. 이번 검증의 단위는 회차당 10만 건이다. 100만 건 20분 목표는 100만 건 회차에서 확인한다. 기준 회차와 계측 회차의 시간 차이에는 실행 순서와 부하 변동도 들어 있다.

### 느린 요청이 실제로 기다린 구간

두 계측 회차에서 Mock이 끝낸 캠페인 HTTP 요청은 각각 100,000건과 100,003건이었고 모두 202였다. 두 번째 수에는 타임아웃 후 기존 영수증을 돌려준 세 응답이 포함된다. 회차별 Mock 서블릿 처리 시간이 가장 긴 10건을 골랐다. 20건 모두 감사 기록의 수락 시각과 영수증 묶음 번호가 전체 묶음 파일에서 같은 멤버를 가리켰다. 작성자와 요청 스레드, 전체 대기 시각, 다른 묶음의 쓰기와 겹친 시간은 측정 자료에 보존했다.

| 계측 회차 | 최장 요청 | 수락 순번 | 묶음 번호·크기 | 가장 긴 구간 |
| --- | ---: | ---: | --- | --- |
| 느린 요청 추적 | 141.27ms | 63,684 | 29,806번·3건 | H2 INSERT 구간 90.79ms |
| 저장 오류 보완 후 재측정 | 2373.34ms | 96,066 | 46,428번·2건 | H2 체크포인트 1582.22ms |

첫 계측에서 가장 느린 세 요청은 63,684·63,683·63,682번째 수락이었다. 셋이 같은 29,806번 묶음의 H2 다중 행 INSERT 구간 90.79ms와 이어지는 `CHECKPOINT SYNC` 26.09ms를 공유했다. 한편 64,720번째 요청은 저장소 잠금 진입에 114.23ms를 썼고, 그중 113.88ms가 앞선 30,407번 묶음의 쓰기와 겹쳤다. 64,721번째 수락에서는 서블릿 진입부터 저장소 잠금을 시도하기 전까지 113.36ms가 걸렸다. 한 묶음에서 동시에 기다린 시간을 요청 수만큼 더하면 실제 저장 비용을 중복 집계하게 된다.

느린 요청 추적 상위 10건에서 요청마다 가장 길었던 구간은 H2 INSERT 구간 4건 · 서블릿 진입 후 저장소 호출 전 2건 · 저장소 잠금 진입 대기 2건 · 묶음 참여 후 쓰기 시작 대기 2건이었다.

저장 오류 보완 후 재측정 상위 10건에서 요청마다 가장 길었던 구간은 H2 체크포인트 6건 · 저장소 잠금 진입 대기 4건이었다. SQL 구간에는 문장 준비와 실행, 스레드가 다시 실행되기까지의 시간도 포함된다.

최종 회차에서 96,066·96,068번째 수락은 한 묶음(46,428번)의 H2 체크포인트에서 1,582.22ms를 보냈다. 96,067번째 수락은 다음 46,429번 묶음으로 들어가기 전 저장소 잠금을 1,529.94ms 기다렸고, 그중 1,529.61ms가 46,428번의 쓰기와 겹쳤다. 워커 재시도 세 건은 이력과 영수증으로 검증했다. 상위 서블릿 표본과 재시도 이력 사이에는 공통 식별 표식을 내보내지 않아, 두 집합의 개별 요청 대응은 미확인이다. 실시간 POST 974건 중 p95는 34.31ms, 최댓값은 1,607.00ms였다.

### 후반 처리량과 정합성

| 회차 | 구간 | 수락에 걸린 시간 | Mock 영수증당 쓰기 | MySQL 선점 커밋당 | MySQL 결과 커밋당 |
| --- | --- | ---: | ---: | ---: | ---: |
| 기준 | 앞 7만 건 | 116.785초 | 1.464ms | 1.922ms | 1.981ms |
| 기준 | 뒤 3만 건 | 81.435초 | 3.141ms | 4.563ms | 5.112ms |
| 느린 요청 추적 | 앞 7만 건 | 111.771초 | 1.375ms | 1.740ms | 1.861ms |
| 느린 요청 추적 | 뒤 3만 건 | 63.997초 | 2.297ms | 3.111ms | 3.184ms |
| 저장 오류 보완 후 재측정 | 앞 7만 건 | 93.209초 | 0.991ms | 1.227ms | 1.258ms |
| 저장 오류 보완 후 재측정 | 뒤 3만 건 | 121.820초 | 5.152ms | 7.700ms | 12.023ms |

앞 7만 건보다 뒤 3만 건에서 H2 쓰기와 MySQL 선점·결과 커밋이 모두 길어진 회차는 3/3회였다. 최종 회차의 후반 값은 초반 대비 영수증당 H2 쓰기 5.20배, MySQL 선점 커밋 6.27배, 결과 커밋 9.56배였다. 묶음이 쓰기를 시작하기까지의 평균은 0.98→1.08ms였다. 실제 H2 체크포인트 횟수는 회차 순서대로 51,324·48,645·48,787회였다. 이 수에는 캠페인 발송 중 수락한 실시간 알림이 포함된다.

영수증은 예열 2,400건, 기준 실시간 50건, 캠페인 발송 중의 실시간 알림까지 포함해 회차별 103,386·103,290·103,424쌍이 HTTP 수락·H2 원장·MySQL 성공 결과에서 일치했다. 각 워커 JVM은 본 발송을 50,000건씩 완료했다. 대상 유실·추가 영수증·DLQ는 0건이었고 회차별 Kafka 파티션 19개의 마지막 미처리량도 0이었다. 최종 회차에서 워커 HTTP 타임아웃 세 건을 각각 한 번 재시도했다. MySQL 시도 이력은 세 건 모두 두 번째 시도에서 공급자 수락이었고, H2·HTTP 영수증은 세 건 모두 일치했다. 세 번의 멱등 재응답을 포함해 최종 회차 전체 HTTP 요청은 103,427건, 고유 영수증은 103,424개였다.

### 진단 파일 저장 실패 재현과 복구

별도의 로컬 컨테이너에서 실제 HTTP 202 한 건을 받은 후, 진단 파일의 목적지를 비어 있지 않은 디렉터리로 만들어 원자적 파일 교체를 실패시켰다. 초기 계측본에서는 이 예외가 타임아웃 수락 기록을 쓰기 전에 Mock까지 종료시켰다. 최종 빌드는 진단 저장 오류를 기록하고 기본 수락 증거를 계속 저장한다. 같은 장애에서 타임아웃 시점의 고유 수락 1건과 마지막 수락 시각이 보존됐다. 수신한 202의 시간 범위와 독립 대조했고, 정상 10만 건 재측정에서는 상위 10건의 진단 파일까지 회수했다. [저장 실패 재현 시험](../scripts/check_campaign_slow_snapshot.py)

기본 Gradle `:test`를 새로 실행해 57개 클래스 473건이 모두 통과했다. 실패·오류·건너뜀은 0건이었고 나머지 빌드 태스크 5개는 최신 상태를 재사용했다. Python 실험 분석 테스트 81개도 모두 통과했다. 별도 루프백 HTTP·H2 시험에서는 체크포인트를 보류했을 때 같은 묶음의 대기 요청, 쓰기 스레드, 다음 묶음의 잠금 대기를 구별했다. 세 키를 재시도해 받은 영수증 세 개가 다시 연 H2 원장과 일치했다.

후속 실험에서 전체 경로의 H2 영수증 저장 위치를 바꿔 네 번 실행했다. [전체 발송 결과](#전체-발송-경로에서-h2-영수증-저장-위치-교차-비교) 이전 직접 HTTP 비교에서 전용 볼륨 회차가 각각 23.414초와 5.838초 빨랐다. [직접 HTTP의 저장 위치 비교](#h2-영수증-쓰기-계층과-전용-볼륨-교차-비교)

### 측정 방법과 재실행

세 회차는 로컬 Docker의 서로 다른 내부 네트워크, 빈 MySQL과 H2에서 순서대로 실행했다. Linux CPU 0–3을 앱과 인프라가 공유했고 MySQL 상한은 2 CPU였다. 캠페인 파티션 4개를 워커 JVM 2개가 각각 컨슈머 2개로 처리했다. 캠페인 대상은 미리 준비했고, 2,400건 예열과 실시간 기준 요청 50건을 본 측정에서 제외했다. Mock은 768MiB, Java 힙 128MiB, H2 영수증은 최대 5건·수집 대기 1ms로 동기화했다. 실시간 POST는 캠페인 진행 중에 보냈다. 최종 재측정은 기본 Gradle 회귀가 끝난 뒤 시작했다. 세 회차에서 Docker VM과 그 디스크 캐시는 공유했다.

캠페인 시간은 예약 시각부터 각 대상의 첫 고유 Mock 202 수락을 관측한 시각까지다. 실시간 p95는 같은 회차 실시간 API 요청의 클라이언트 지연을 정렬해 95백분위 순번에서 다시 구했다. 느린 요청 10건은 캠페인 요청이 Mock 서블릿 필터 안에 머문 시간을 단조 시계로 순위화했다. 요청별 저장소 진입·묶음 참여·쓰기·동기화·반환 시각과 작성 스레드를 보존했다. 수락 시각과 묶음 번호를 전체 영수증 기록에서 함께 찾아 해당 요청을 확인했다. 다른 묶음의 쓰기와 겹친 시간은 최초 잠금 대기와 `Object.wait` 구간의 교집합을 한 번만 더했다. H2 동기화 시간은 SQL `CHECKPOINT SYNC` 호출 전체를 포함한다.

진단은 실험용 Mock과 계측 클래스에만 적용했다. 기존·계측 런타임의 워커와 의존 JAR 121개는 바이트 단위로 같았다. 상위 요청 원본에는 요청 키·수신자 ID·본문이 없다. 기존 그룹 계측을 세 회차에 공통 적용하고, 두 번째와 세 번째 회차에서 `--slow-receipts`를 켰다. 세 번째 회차는 진단 파일 오류 보완까지 포함한 빌드다. 첫 계측은 [요청 추적 패치](experiments/s9-campaign-slow-receipts.patch)까지 적용했고 최종 빌드는 [진단 내보내기 오류 처리](experiments/s9-campaign-slow-receipts-export.patch)도 적용했다.

[영수증 묶음 계측 런타임 준비](#영수증-동기화-역순-비교와-묶음-대기-및-워커-커밋)에서 사용한 Java 21 런타임과 동일한 합성 캠페인 ID 파일을 사용한다. 아래 명령은 저장소 루트에서 최종 빌드로 두 계측 회차를 재현한다. 최초 계측과 최종 빌드 각각의 지문은 측정 자료에 있다.

```bash
base=build/reports/s9-local-campaign-receipt-reverse-100k-20261207
out=build/reports/s9-local-campaign-slow-receipts-rerun
python3 -B scripts/prepare_campaign_slow_receipts.py "$base/runtime" "$out/runtime"
run_full() {
  local runtime="$1" output="$2"
  shift 2
  python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$output" "$base/synthetic-id.txt" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 768 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --receipt-sync-batch-size 5 --receipt-group-timing "$@"
}
run_full "$base/runtime" "$out/01-control"
run_full "$out/runtime" "$out/02-traced" --slow-receipts
python3 -B scripts/prepare_campaign_slow_receipts.py "$base/runtime" "$out/runtime-final"
run_full "$out/runtime-final" "$out/03-traced-repeat" --slow-receipts
python3 -B scripts/check_campaign_slow_snapshot.py "$out/runtime-final" > "$out/export-control.log"
python3 -B scripts/check_direct_receipt_wait.py "$base/runtime" "$out/checkpoint-control"
python3 -B -m scripts.experiments.summarize_campaign_slow_receipts \
  "$out" "$base/runtime" docs/experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json \
  "$out/verified.json"
```

## 전체 발송 경로에서 H2 영수증 저장 위치 교차 비교

로컬 Docker Desktop의 Linux VM에서 캠페인 대상을 미리 준비하고 쓰기 계층 → 전용 볼륨 → 전용 볼륨 → 쓰기 계층 순으로 10만 건씩 실행했다. Kafka 요청 파티션 4개, 워커 JVM 2개에 컨슈머 2개씩, 균등 배정, 4개 CPU 공유, MySQL 상한 2 CPU, Mock 768MiB와 영수증 최대 5건·대기 1ms를 고정했다. 캠페인 발송 상한은 초당 1,000건이었다. 정상적인 API·Kafka·Redis·워커·MySQL·HTTP Mock 경로로 발송했으며 장애를 주입하지 않았다.

각 회차에서 Mock이 연 H2 파일과 MySQL `ibdata1`의 실제 커널 마운트와 Docker 마운트를 대조했다. 쓰기 계층은 컨테이너 루트의 `overlay`, 전용 볼륨은 `/lab/.mock-data`의 쓰기 가능한 로컬 `ext4`였다. 전용 볼륨과 MySQL 볼륨은 같은 VM 장치 `254:1`을 사용했다. 회차마다 새 H2 파일과 새 DB로 시작했고, Java 클래스와 의존 JAR의 지문은 네 회차와 이전 최종 계측 빌드에서 일치했다.

### 캠페인과 동시 실시간 API

예약 시각부터 고유 캠페인 영수증의 첫 번째·95,000번째·100,000번째 수락까지 측정했다. 실시간 API는 캠페인 처리 중 동시 전송한 POST의 클라이언트 응답 시간이며, 직전 응답 후 200ms 간격으로 다음 요청을 보냈다.

| 회차 · H2 저장 위치 | 첫 수락 | 95% 수락 | 마지막 수락 | 120초까지 수락 | 실시간 표본 | 실시간 API p95 | 50ms 기준 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 · 쓰기 계층 | 0.147초 | 186.159초 | 202.066초 | 68,349건 | 940 | 16.53ms | 충족 |
| 2 · 전용 볼륨 | 0.177초 | 130.945초 | 140.638초 | 87,358건 | 678 | 12.54ms | 충족 |
| 3 · 전용 볼륨 | 0.213초 | 119.186초 | 125.375초 | 95,653건 | 607 | 9.80ms | 충족 |
| 4 · 쓰기 계층 | 0.132초 | 122.374초 | 130.928초 | 93,526건 | 633 | 12.08ms | 충족 |

### 뒤 3만 건의 H2 쓰기와 MySQL 커밋

70,000번째 수락 직후부터 100,000번째 수락까지를 후반 구간으로 잡았다. 영수증당 H2 쓰기는 그 영수증이 속한 묶음의 INSERT와 `CHECKPOINT SYNC` 호출 시간을 합한 값이다. ‘묶음당’ 열은 같은 영수증 묶음의 쓰기를 한 번만 센다. MySQL은 두 워커에서 이 구간에 끝난 선점과 결과 기록의 JDBC 커밋 시간을 각각 실제 커밋 횟수로 나눴다. H2와 MySQL은 병행하므로 각 평균을 더해 전체 시간을 계산할 수 없다.

| 회차 · H2 저장 위치 | 뒤 3만 수락 시간 | H2 영수증당 쓰기 | H2 묶음당 쓰기 | MySQL 선점 커밋당 | MySQL 결과 커밋당 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 · 쓰기 계층 | 76.741초 | 3.095ms | 3.194ms (16,042묶음) | 3.949ms (5,999회) | 7.050ms (6,054회) |
| 2 · 전용 볼륨 | 49.360초 | 1.490ms | 1.544ms (14,713묶음) | 1.985ms (5,999회) | 2.052ms (6,003회) |
| 3 · 전용 볼륨 | 38.008초 | 0.955ms | 0.960ms (13,496묶음) | 1.007ms (5,998회) | 1.041ms (6,005회) |
| 4 · 쓰기 계층 | 40.832초 | 1.095ms | 1.116ms (13,639묶음) | 1.223ms (5,998회) | 1.272ms (6,005회) |

앞 7만 건 대비 뒤 3만 건의 비용 변화를 같은 회차 안에서 비교했다.

| 회차 · H2 저장 위치 | H2 영수증당 | MySQL 선점 커밋당 | MySQL 결과 커밋당 |
| --- | ---: | ---: | ---: |
| 1 · 쓰기 계층 | 1.74배 | 1.72배 | 2.91배 |
| 2 · 전용 볼륨 | 1.66배 | 1.82배 | 1.84배 |
| 3 · 전용 볼륨 | 1.13배 | 0.99배 | 1.00배 |
| 4 · 쓰기 계층 | 1.21배 | 1.17배 | 1.14배 |

전용 볼륨에서 마지막 수락이 정순(1·2회차)에는 61.428초, 역순(3·4회차)에는 5.553초 빨랐다. 뒤 3만 건도 각각 27.381초와 2.825초 짧았다. 저장 위치별 두 회차의 평균 마지막 수락은 쓰기 계층 166.497초, 전용 볼륨 133.007초였다. 같은 쓰기 계층의 두 회차 사이에도 71.137초 차이가 있어 저장 위치만으로 일정한 단축 폭을 예측하기는 어렵다.

뒤 3만 건의 영수증당 H2 쓰기는 쓰기 계층 2.095ms, 전용 볼륨 1.222ms였다. MySQL 선점 커밋은 2.586→1.496ms, 결과 커밋은 4.173→1.546ms였다. 한 묶음의 H2 쓰기를 한 번만 셌을 때도 쓰기 계층 2.239ms, 전용 볼륨 1.265ms였다. H2 체크포인트 호출만 보면 네 회차의 영수증당 시간이 차례로 2.586·1.088·0.584·0.703ms였다. 첫 쓰기 계층 회차에서 H2와 MySQL 양쪽의 후반 지연이 가장 컸다. 세 번째 회차는 뒤 3만 건에서 H2가 초반보다 13% 길어졌고 MySQL 선점·결과 커밋은 초반과 거의 같았다.

실시간 API p95 50ms는 4/4회 충족했다. 마지막 수락 120초와 두 목표 동시 충족은 각각 0/4회였다. 가장 빠른 세 번째 회차는 120초까지 95,653건을 수락했고 나머지 4,347건에 5.375초가 더 걸렸다. 후속 네 회차에서는 전용 볼륨부터 시작해 같은 비용을 다시 측정했다. [역순 측정 결과](#전용-볼륨부터-시작한-h2-영수증-저장-위치-비교)

### 발송 기록과 영수증 대조

| 회차 · H2 저장 위치 | 고유 캠페인 수락 | MySQL·H2 일치 (전체) | 추가 시도 | 기존 영수증 재응답 | 캠페인 누락 | 추가 저장 | 최종 Kafka lag · DLQ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · 쓰기 계층 | 100,000 | 103,390 | 3 | 3 | 0 | 0 | 0 · 0 |
| 2 · 전용 볼륨 | 100,000 | 103,128 | 0 | 0 | 0 | 0 | 0 · 0 |
| 3 · 전용 볼륨 | 100,000 | 103,057 | 0 | 0 | 0 | 0 | 0 · 0 |
| 4 · 쓰기 계층 | 100,000 | 103,083 | 0 | 0 | 0 | 0 | 0 · 0 |

캠페인 400,000건, 예열 9,600건, 실시간 3,058건(기준 200건과 동시 발송 2,858건)의 MySQL 발송 기록과 H2 영수증 412,658쌍이 일치했다. 첫 회차에서 캠페인 2건과 실시간 1건이 HTTP 응답 타임아웃으로 재시도됐다. 세 요청 모두 같은 영수증을 반환해 전체 HTTP 호출 412,661회에서 고유 수락은 412,658건이었다. 네 회차 모두 고아 영수증, 누락, 중복 저장, 미발행 Outbox, Kafka에서 중복으로 관측된 Outbox 이벤트, 최종 lag, DLQ가 0이었다. 19개 토픽 파티션의 종료·커밋 오프셋을 회차별로 대조했다. 측정 종점은 HTTP Mock의 영수증 수락이다.

부하 테스트(JUnit) 4개를 새로 실행해 모두 통과했다. 원본 영수증 시각, H2 쓰기 묶음, 두 워커의 커밋, 실시간 POST 표본으로 수치를 다시 계산했다. Python 분석 테스트 85개도 새로 통과했다. 기본 Gradle 테스트는 `:test UP-TO-DATE`였으며 기존 결과는 57개 클래스·473개 테스트, 실패·건너뜀 0개였다. 측정 종료 후 실험 라벨의 컨테이너·볼륨·네트워크는 각각 0개였다.

### 재현

앞 절에서 준비한 최종 계측 런타임과 합성 캠페인 ID를 사용한다. 각 저장 위치를 측정 전에 확인하며 다음 명령은 새 출력 디렉터리에 쓴다.

```bash
set -e
runtime=build/reports/s9-local-campaign-slow-receipts-100k-20261207/runtime-final
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
out=build/reports/s9-campaign-h2-storage-rerun
for slot in 01-layer 02-volume 03-volume 04-layer; do
  python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$out/$slot" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 768 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --receipt-sync-batch-size 5 \
    --receipt-group-timing --slow-receipts --receipt-storage "${slot#*-}"
done
python3 -B -m scripts.experiments.compare_campaign_receipt_storage \
  "$out" "$runtime" docs/experiments/s9-local-campaign-slow-receipts-100k-2026-12-07.json "$out/verified.json"
```

[전체 측정 자료와 1만 건 구간별 수치](experiments/s9-local-campaign-h2-storage-100k-2026-12-07.json)

## 전용 볼륨부터 시작한 H2 영수증 저장 위치 비교

전용 볼륨 → 쓰기 계층 → 쓰기 계층 → 전용 볼륨 순으로 미리 준비한 캠페인 10만 건씩을 로컬에서 보냈다. 지난 네 회차와 같은 런타임·이미지, 4파티션·4컨슈머(두 JVM에 둘씩), 공유 CPU 4개, MySQL 상한 2 CPU, Mock 768MiB, 영수증 최대 5건·대기 1ms를 사용했다. 실시간 API는 캠페인 중 직전 응답 200ms 후에 다음 POST를 전송했다. 각 회차마다 새 H2 원장과 DB로 시작했고, 예약 시각 전에 실제 파일의 컨테이너 마운트를 확인했다.

이전 쓰기 계층 시작 실험의 원본을 같은 분석기로 다시 집계해 저장된 JSON과 바이트 단위로 대조했다. 비교의 종점은 Mock이 영수증을 기록한 수락 시각이다. [지난 네 회차와 측정 정의](#전체-발송-경로에서-h2-영수증-저장-위치-교차-비교)

### 캠페인 수락과 실시간 API

| 회차 · H2 저장 위치 | 첫 수락 | 95% 수락 | 마지막 수락 | 120초까지 수락 | 실시간 표본 | 실시간 API p95 | 두 목표 동시 충족 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 · 전용 볼륨 | 0.161초 | 185.540초 | 197.688초 | 74,925건 | 935건 | 21.70ms | 미충족 |
| 2 · 쓰기 계층 | 0.122초 | 172.428초 | 180.958초 | 72,566건 | 867건 | 15.74ms | 미충족 |
| 3 · 쓰기 계층 | 0.258초 | 130.653초 | 138.356초 | 90,464건 | 666건 | 13.01ms | 미충족 |
| 4 · 전용 볼륨 | 0.230초 | 132.679초 | 139.892초 | 86,295건 | 672건 | 14.88ms | 미충족 |

### 뒤 3만 건의 쓰기와 커밋

70,000번째 수락 직후부터 100,000번째 수락까지를 비교했다. H2 쓰기는 영수증이 속한 묶음의 INSERT 및 CHECKPOINT SYNC 경과 시간이다. 묶음당 평균에서는 같은 쓰기를 한 번만 센다. MySQL 선점·결과 값은 같은 시간대에 끝난 두 워커의 JDBC 커밋당 평균이다.

| 회차 · H2 저장 위치 | 뒤 3만 건 | H2 영수증당 쓰기 | H2 묶음당 쓰기 | MySQL 선점 커밋당 | MySQL 결과 커밋당 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 · 전용 볼륨 | 93.908초 | 3.869ms | 3.874ms (16,869묶음) | 5.133ms (5,999회) | 5.224ms (6,028회) |
| 2 · 쓰기 계층 | 64.600초 | 2.328ms | 2.415ms (15,995묶음) | 3.095ms (5,999회) | 3.043ms (6,014회) |
| 3 · 쓰기 계층 | 44.505초 | 1.233ms | 1.296ms (13,814묶음) | 1.563ms (5,998회) | 1.651ms (6,012회) |
| 4 · 전용 볼륨 | 41.528초 | 1.058ms | 1.080ms (13,770묶음) | 1.127ms (5,998회) | 1.181ms (6,006회) |

같은 회차의 앞 7만 건과 비교한 후반 평균의 배율은 다음과 같다.

| 비용 | 1 · 전용 볼륨 | 2 · 쓰기 계층 | 3 · 쓰기 계층 | 4 · 전용 볼륨 |
| --- | ---: | ---: | ---: | ---: |
| H2 쓰기 | 3.62배 | 1.64배 | 1.32배 | 1.05배 |
| MySQL 선점 커밋 | 3.64배 | 1.67배 | 1.37배 | 0.95배 |
| MySQL 결과 커밋 | 3.72배 | 1.60배 | 1.39배 | 0.95배 |

두 회차씩 합칠 때 H2에는 영수증 수, MySQL에는 실제 커밋 수를 가중치로 썼다. 아래 차이는 인접한 두 회차에서 전용 볼륨 값에서 쓰기 계층 값을 뺀 값이다. 음수이면 전용 볼륨이 빨랐다.

| 실행 순서 | 뒤 3만 건 평균 비용 | 쓰기 계층 | 전용 볼륨 | 1·2회차 차이 | 3·4회차 차이 |
| --- | --- | ---: | ---: | ---: | ---: |
| 지난 측정 | H2 영수증당 쓰기 | 2.095ms | 1.222ms | −1.605ms | −0.141ms |
| 지난 측정 | MySQL 선점 커밋당 | 2.586ms | 1.496ms | −1.965ms | −0.216ms |
| 지난 측정 | MySQL 결과 커밋당 | 4.173ms | 1.546ms | −4.998ms | −0.232ms |
| 이번 측정 | H2 영수증당 쓰기 | 1.780ms | 2.463ms | +1.541ms | −0.175ms |
| 이번 측정 | MySQL 선점 커밋당 | 2.329ms | 3.130ms | +2.038ms | −0.436ms |
| 이번 측정 | MySQL 결과 커밋당 | 2.347ms | 3.206ms | +2.181ms | −0.470ms |

지난 측정에서는 전용 볼륨의 후반 H2 쓰기·MySQL 선점 커밋·결과 커밋이 두 비교 모두에서 짧았다. 이번에는 세 지표 모두 두 번째 비교에서만 짧았다. 1·2회차에서 전용 볼륨은 영수증당 H2 쓰기가 1.541ms, MySQL 선점·결과 커밋이 각각 2.038ms와 2.181ms 길었다. 3·4회차에서는 전용 볼륨이 각각 0.175ms, 0.436ms, 0.470ms 짧았다. 두 회차씩 합친 이번 후반 평균도 쓰기 계층이 세 지표 모두에서 낮았다.

지난번에는 전용 볼륨에서 마지막 수락이 61.428초와 5.553초 빨랐고 이번에는 16.730초와 1.536초 늦었다. 3·4회차의 전용 볼륨은 뒤 3만 건에서 2.977초를 줄였지만 앞 7만 건에 4.513초가 더 걸렸다. 쓰기 계층을 연달아 사용한 2·3회차 사이에서도 마지막 수락이 42.602초 달라졌다. 두 실험 모두 첫 회차가 가장 느렸고 시작 저장 위치는 서로 달랐다. 전용 볼륨은 같은 Docker VM 장치에서 MySQL과 I/O를 공유했다. 이 여덟 번의 측정에서 저장 위치 변경만으로 반복되는 단축 폭은 확인되지 않았다.

이번 네 회차에서 마지막 수락 120초는 0/4회, 실시간 API p95 50ms는 4/4회, 두 목표 동시 충족은 0/4회였다. 가장 빠른 3회차는 120초까지 90,464건을 수락했고 나머지 9,536건에 18.356초가 더 걸렸다. 지난번 최고 기록은 125.375초였고 두 측정의 총 8회 모두 실시간 API 기준을 충족했다.

### 발송 기록과 영수증 대조

| 회차 | 고유 캠페인 수락 | 전체 MySQL·H2 일치 | 추가 시도 | 기존 영수증 재응답 | 누락 · 추가 저장 | 최종 Kafka lag · DLQ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 · 전용 볼륨 | 100,000 | 103,385 | 0 | 0 | 0 · 0 | 0 · 0 |
| 2 · 쓰기 계층 | 100,000 | 103,317 | 0 | 0 | 0 · 0 | 0 · 0 |
| 3 · 쓰기 계층 | 100,000 | 103,116 | 0 | 0 | 0 · 0 | 0 · 0 |
| 4 · 전용 볼륨 | 100,000 | 103,122 | 0 | 0 | 0 · 0 | 0 · 0 |

캠페인 400,000건, 예열 9,600건, 실시간 3,340건(기준 200건과 동시 발송 3,140건)을 확인했다. HTTP 호출 412,940회와 MySQL 발송 기록·H2 영수증 412,940쌍이 일치했다. 재시도, 기존 영수증 재응답, 캠페인 유실, 중복 저장, 고아 영수증은 모두 0건이었다. Outbox 이벤트 7,436개를 Kafka와 대조했고 미발행·반복 관측 이벤트와 DLQ는 0건이었다. 회차별 19개 토픽 파티션의 종료·커밋 오프셋이 일치해 최종 lag는 0이었다.

부하 테스트(JUnit) 4개를 새로 실행해 모두 통과했다. 이전·이번 총 8개 H2 파일이 서로 다른지 확인했고, 이번 원본 영수증·워커 커밋·클라이언트 응답 표본에서 수락 시각, 120초 시점 건수, 구간 평균과 p95를 다시 계산했다. Python 분석 테스트 87개는 새로 통과했다. 기본 Gradle 테스트는 `:test UP-TO-DATE`로 기존 473개 테스트 결과를 재사용했다. 종료 후 실험 라벨이 붙은 컨테이너·볼륨·네트워크는 각각 0개였다.

### 재현

저장소 루트에서 지난 실험의 런타임과 합성 캠페인 ID를 사용한다. 자세한 설정은 각 회차의 실행 기록과 [측정 JSON](experiments/s9-local-campaign-h2-storage-reverse-100k-2026-12-07.json)에 있다.

```bash
set -e
runtime=build/reports/s9-local-campaign-slow-receipts-100k-20261207/runtime-final
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
out=build/reports/s9-campaign-h2-storage-reverse-rerun
for slot in 01-volume 02-layer 03-layer 04-volume; do
  python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$out/$slot" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 768 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --receipt-sync-batch-size 5 \
    --receipt-group-timing --slow-receipts --receipt-storage "${slot#*-}"
done
python3 -B -m scripts.experiments.compare_campaign_receipt_storage --reverse \
  "$out" "$runtime" docs/experiments/s9-local-campaign-h2-storage-100k-2026-12-07.json "$out/verified.json"
```

## 전용 볼륨에서 첫 실행과 연속 실행의 입출력 대기

지난 두 저장 위치 비교에서는 쓰기 계층과 전용 볼륨 중 어느 쪽으로 시작하든 첫 회차가 가장 오래 걸렸다. 이번에는 H2를 네 번 모두 새 전용 볼륨에 두고, 로컬 Docker Desktop에서 휴지기 뒤의 첫 실행과 바로 이어진 실행을 한 쌍으로 두 번 측정했다. 캠페인 한 회차는 사전에 준비한 합성 대상 100,000건이며 시작점은 예약 시각, 종점은 마지막 고유 HTTP Mock 수락이다.

- 두 쌍 모두 첫 실행 전에 실험 컨테이너를 내리고 120초 쉬었다. 휴지기 전후 Linux 부팅 시각을 대조해 한 Docker VM을 계속 사용했음을 확인했다. 페이지 캐시와 물리 디스크 캐시의 온도는 관측하지 않았다.
- 매번 빈 MySQL, Kafka 토픽, Redis, 새 H2 파일과 새 워커 JVM을 만들었다. 같은 합성 캠페인과 컨테이너 이미지, 4개 파티션·4개 컨슈머(2 JVM), 공유 CPU 0–3, MySQL 2 CPU 한도, Mock 768MiB, 최대 5건·1ms 영수증 묶음을 사용했다. 컨슈머당 600건의 예열과 단독 실시간 API 50건의 기준 측정을 마친 뒤 발송 중 실시간 요청의 p95를 따로 계산했다.
- MySQL과 H2는 별도 Docker 볼륨을 사용했고 같은 Linux ext4 장치에 있었다. 지난 비교의 Java 클래스·의존성과 같은 파일을 사용했다. 이번 네 회차에는 공통으로 JFR 파일 동기화와 MySQL 파일 대기 계측을 켰다. 성능 차이는 이번 쌍 안에서 계산했다.
- 2,000번째 수락마다 관측 시각을 원본 영수증과 대조했다. 1만 건마다 JFR 파일 동기화, 끝난 JDBC 커밋, 두 컨테이너의 누적 I/O 대기 변화량을 집계했다. 파일 동기화는 JFR 종료 시각, 커밋은 워커 단조 시계를 수락 시계에 맞춘 종료 시각으로 구간을 나눴다. Linux 카운터에는 수락 경계와 실제 읽기 사이의 시간 차이가 있어 구간별 상한을 JSON에 남겼다.

### 실행 순서와 후반 지연

첫 번째 쌍의 연속 실행은 마지막 수락이 100.683초 늦었다. 이 중 54.982초가 뒤 3만 건에서 늘었다. 후반 H2 파일 동기화는 0.878→3.798ms, MySQL 선점은 1.659→6.558ms, 결과 커밋은 1.629→10.530ms였다. 같은 구간의 Mock I/O 대기는 3.45→9.11%, MySQL은 7.10→19.79%였다. 가장 오래 걸린 1만 건은 이 회차의 70,001~80,000번째 수락으로 35.311초가 걸렸다.

두 번째 쌍은 연속 실행의 마지막 수락이 15.295초 빨랐다. 앞 7만 건이 119.124→98.490초로 줄면서 뒤 3만 건의 증가분 5.340초를 상쇄했다. 이 쌍에서도 후반 H2 파일 동기화는 1.327→1.505ms, 선점·결과 커밋은 2.430→2.735ms와 2.476→2.721ms로 늘었다. 같은 구간의 Mock·MySQL I/O 대기도 각각 0.42, 1.00%p 늘었다.

각 회차 안에서 앞 7만 건 평균과 뒤 3만 건 평균을 비교하면, 네 번 모두 실제 H2 파일 동기화·두 종류의 JDBC 커밋·두 컨테이너의 I/O 대기가 함께 상승했다. 후반을 1만 건씩 나누면 다섯 지표가 모두 앞 구간 평균을 넘은 횟수는 회차별 3·3·1·3개였다. 첫 실행과 연속 실행 중 어느 쪽이 빠른지는 쌍마다 달랐다. 다음 비교에서는 H2와 MySQL을 독립된 실제 저장 장치에 두고 같은 예약·예열·계측 조건을 유지해, 공유 장치의 경합이 이 후반 지연에 기여하는지 검증한다.

가장 빠른 회차의 처리량은 705.42건/초였다. 120초까지 86,505건을 수락했고 남은 13,495건에 21.759초가 걸렸다. 10만 건을 120초 안에 모두 수락하려면 평균 833.33건/초가 필요하다. 이번에 측정한 규모는 회차당 10만 건이다.

### 수락 시각과 실시간 API

| 회차 | 첫 수락(초) | 95% 수락(초) | 마지막 수락(초) | 120초 수락(건) | 실시간 표본(건) | API p95(ms) | 목표 동시 충족 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1쌍 첫 실행 | 0.234 | 133.413 | 141.759 | 86,505 | 683 | 12.95 | 미충족 |
| 1쌍 연속 | 0.263 | 224.884 | 242.442 | 63,733 | 1103 | 31.26 | 미충족 |
| 2쌍 첫 실행 | 0.228 | 162.837 | 173.696 | 70,261 | 832 | 16.13 | 미충족 |
| 2쌍 연속 | 0.274 | 149.981 | 158.401 | 76,777 | 760 | 15.43 | 미충족 |

### 앞 7만 건과 뒤 3만 건

H2 파일 동기화는 Mock JVM의 영수증 파일에서 끝난 JFR `jdk.FileForce` 호출당 시간이다. 선점·결과는 같은 구간에 끝난 두 워커의 MySQL JDBC 커밋당 평균이다. I/O 대기는 해당 컨테이너에서 하나 이상의 작업이 I/O를 기다렸던 시간 비율(Linux PSI `some`)이다. H2와 JDBC는 실제 호출 수, PSI는 실제 관측 시간으로 가중했다.

| 회차·구간 | 1만 건당(초) | H2 동기화(ms/회) | MySQL 선점(ms/회) | MySQL 결과(ms/회) | Mock I/O 대기(%) | MySQL I/O 대기(%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1쌍 첫 실행 · 앞 7만 | 13.755 | 0.708 | 1.267 | 1.279 | 1.50 | 5.34 |
| 1쌍 첫 실행 · 뒤 3만 | 15.158 | 0.878 | 1.659 | 1.629 | 3.45 | 7.10 |
| 1쌍 연속 · 앞 7만 | 20.284 | 1.715 | 2.610 | 2.643 | 4.80 | 9.05 |
| 1쌍 연속 · 뒤 3만 | 33.486 | 3.798 | 6.558 | 10.530 | 9.11 | 19.79 |
| 2쌍 첫 실행 · 앞 7만 | 17.018 | 1.163 | 1.901 | 1.993 | 3.52 | 7.20 |
| 2쌍 첫 실행 · 뒤 3만 | 18.191 | 1.327 | 2.430 | 2.476 | 5.69 | 8.70 |
| 2쌍 연속 · 앞 7만 | 14.070 | 0.788 | 1.302 | 1.366 | 2.04 | 5.40 |
| 2쌍 연속 · 뒤 3만 | 19.970 | 1.505 | 2.735 | 2.721 | 6.11 | 9.70 |

### 1만 건 구간별 원장 동기화와 커밋

<details><summary>1쌍 첫 실행</summary>

| 누적 수락(만 건) | 직전 1만 건(초) | 실제 H2 동기화(회) | H2 동기화(ms/회) | 선점 커밋(ms/회) | 결과 커밋(ms/회) | Mock I/O 대기(%) | MySQL I/O 대기(%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16.072 | 5,055 | 0.823 | 1.453 | 1.456 | 1.03 | 5.39 |
| 2 | 13.542 | 4,796 | 0.699 | 1.197 | 1.205 | 0.85 | 4.89 |
| 3 | 13.519 | 4,864 | 0.710 | 1.235 | 1.252 | 0.94 | 5.43 |
| 4 | 12.816 | 4,616 | 0.631 | 1.092 | 1.128 | 1.24 | 4.73 |
| 5 | 12.482 | 4,681 | 0.588 | 1.102 | 1.132 | 1.56 | 4.65 |
| 6 | 13.232 | 4,731 | 0.675 | 1.208 | 1.227 | 2.04 | 5.32 |
| 7 | 14.623 | 5,036 | 0.812 | 1.579 | 1.554 | 2.83 | 6.73 |
| 8 | 14.614 | 4,990 | 0.855 | 1.730 | 1.594 | 3.10 | 7.00 |
| 9 | 14.096 | 4,841 | 0.798 | 1.517 | 1.514 | 3.11 | 6.84 |
| 10 | 16.765 | 4,937 | 0.980 | 1.730 | 1.778 | 4.03 | 7.40 |

</details>

<details><summary>1쌍 연속</summary>

| 누적 수락(만 건) | 직전 1만 건(초) | 실제 H2 동기화(회) | H2 동기화(ms/회) | 선점 커밋(ms/회) | 결과 커밋(ms/회) | Mock I/O 대기(%) | MySQL I/O 대기(%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 18.325 | 5,278 | 0.934 | 1.701 | 1.696 | 1.09 | 5.79 |
| 2 | 15.033 | 4,954 | 0.761 | 1.326 | 1.375 | 0.88 | 5.20 |
| 3 | 13.284 | 4,886 | 0.670 | 1.130 | 1.135 | 0.85 | 4.92 |
| 4 | 13.260 | 4,641 | 0.685 | 1.223 | 1.248 | 1.47 | 5.05 |
| 5 | 17.997 | 5,190 | 1.343 | 2.170 | 2.156 | 3.66 | 7.83 |
| 6 | 30.358 | 5,896 | 3.173 | 4.995 | 4.886 | 7.92 | 12.42 |
| 7 | 33.729 | 5,835 | 3.782 | 5.729 | 5.991 | 9.23 | 13.36 |
| 8 | 35.311 | 5,698 | 4.101 | 6.610 | 8.918 | 9.08 | 17.23 |
| 9 | 33.454 | 5,281 | 3.922 | 6.862 | 11.214 | 7.81 | 21.12 |
| 10 | 31.692 | 5,268 | 3.346 | 6.201 | 11.443 | 10.52 | 21.22 |

</details>

<details><summary>2쌍 첫 실행</summary>

| 누적 수락(만 건) | 직전 1만 건(초) | 실제 H2 동기화(회) | H2 동기화(ms/회) | 선점 커밋(ms/회) | 결과 커밋(ms/회) | Mock I/O 대기(%) | MySQL I/O 대기(%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17.767 | 5,234 | 0.934 | 1.599 | 1.667 | 1.04 | 5.67 |
| 2 | 15.461 | 4,978 | 0.812 | 1.462 | 1.646 | 0.97 | 5.10 |
| 3 | 13.456 | 4,906 | 0.698 | 1.147 | 1.258 | 0.86 | 4.75 |
| 4 | 13.024 | 4,759 | 0.623 | 1.120 | 1.149 | 1.34 | 4.25 |
| 5 | 22.801 | 5,408 | 2.268 | 3.367 | 3.492 | 6.60 | 10.87 |
| 6 | 15.296 | 4,975 | 0.872 | 1.683 | 1.616 | 2.89 | 6.73 |
| 7 | 21.319 | 5,051 | 1.810 | 2.932 | 3.123 | 7.60 | 9.73 |
| 8 | 16.571 | 4,948 | 1.124 | 2.084 | 2.134 | 5.17 | 8.06 |
| 9 | 17.102 | 5,070 | 1.123 | 2.176 | 2.133 | 4.69 | 7.91 |
| 10 | 20.898 | 5,065 | 1.728 | 3.029 | 3.163 | 6.93 | 9.85 |

</details>

<details><summary>2쌍 연속</summary>

| 누적 수락(만 건) | 직전 1만 건(초) | 실제 H2 동기화(회) | H2 동기화(ms/회) | 선점 커밋(ms/회) | 결과 커밋(ms/회) | Mock I/O 대기(%) | MySQL I/O 대기(%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16.139 | 4,969 | 0.829 | 1.430 | 1.443 | 1.00 | 5.17 |
| 2 | 12.875 | 4,662 | 0.639 | 1.102 | 1.139 | 0.70 | 4.19 |
| 3 | 12.399 | 4,662 | 0.616 | 1.006 | 1.083 | 0.78 | 4.37 |
| 4 | 13.727 | 4,705 | 0.708 | 1.132 | 1.223 | 1.24 | 4.95 |
| 5 | 12.834 | 4,637 | 0.634 | 1.056 | 1.098 | 1.63 | 4.45 |
| 6 | 12.520 | 4,500 | 0.598 | 1.043 | 1.096 | 1.68 | 4.31 |
| 7 | 17.995 | 4,946 | 1.442 | 2.348 | 2.477 | 5.97 | 8.95 |
| 8 | 27.871 | 5,255 | 2.534 | 4.318 | 4.305 | 9.09 | 11.67 |
| 9 | 16.382 | 4,973 | 0.994 | 2.043 | 2.049 | 3.23 | 8.14 |
| 10 | 15.658 | 4,899 | 0.920 | 1.840 | 1.803 | 3.85 | 7.81 |

</details>

### 정합성

| 회차 | 캠페인 고유 수락 | MySQL·H2 영수증 일치 | 추가 시도 | 기존 영수증 재응답 | 누락·추가 저장 | Kafka 최종 lag·DLQ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1쌍 첫 실행 | 100,000 | 103,133 | 0 | 0 | 0 · 0 | 0 · 0 |
| 1쌍 연속 | 100,000 | 103,553 | 0 | 0 | 0 · 0 | 0 · 0 |
| 2쌍 첫 실행 | 100,000 | 103,282 | 0 | 0 | 0 · 0 | 0 · 0 |
| 2쌍 연속 | 100,000 | 103,210 | 0 | 0 | 0 · 0 | 0 · 0 |

전체 413,178건에는 매회 캠페인 고유 수락 100,000건, 예열 2,400건, 실시간 기준 요청 50건과 발송 중 실시간 요청 합계 3,378건이 포함된다. HTTP 요청 413,178건, MySQL 발송 기록, H2 영수증이 일치했다. 추가 시도와 기존 영수증 재응답은 0건이었다. Outbox 이벤트 7,674개를 대조했고 회차별 19개 토픽 파티션의 종료·커밋 오프셋이 일치했다.

네 회차 모두 H2 파일 한 개에서 JFR 데이터 손실은 0바이트였다. 실제 영수증 시각을 파일 관측점과 51개씩 대조했다. 이 실험의 관측기에서 Linux 카운터를 읽은 직후 MySQL 커서를 조회하므로, 수락 시각부터 커서 조회 종료까지를 Linux 읽기 지연의 상한으로 사용했다. 수락 경계 204개 중 Linux를 읽은 44개 경계에서 이 상한의 최댓값은 140.958ms였다. 두 쌍의 휴지기는 각각 120.004초와 120.001초였고 종료 시 VM Writeback은 모두 0KiB였다. 첫 회차 정리 완료와 연속 실행 명령 사이 간격은 0.033초와 0.020초였다.

네 개의 부하 JUnit과 Python 테스트 90개를 새로 실행했다. 개별 HTTP 표본에서 API p95를, 영수증 원본·JFR 구간 합계·워커 트레이스에서 수락 시각, 마지막 3만 건 커밋, H2 동기화·Linux 대기 비율을 별도로 재계산했다. 집계 JSON을 두 번 생성해 바이트 단위 일치를 확인했고, 기존 단건 영수증 계측 원본으로 재생성한 이전 보고서도 기존 파일과 일치했다. 기본 Gradle 테스트는 `:test UP-TO-DATE`로 기존 57개 클래스·473건 결과를 재사용했다. 종료 후 실험 라벨의 컨테이너·볼륨·네트워크는 모두 0개였다.

### 재현

저장소 루트에서 이전 실험과 같은 빌드와 합성 캠페인 ID를 지정한다. 실행기는 각 쌍의 휴지기와 실제 시작·정리 시각을 `sessions.json`에 기록한다. [회차별 측정 JSON](experiments/s9-local-campaign-first-repeat-io-100k-2026-12-07.json)

```bash
runtime=build/reports/s9-local-campaign-slow-receipts-100k-20261207/runtime-final
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
out=build/reports/s9-campaign-first-repeat-io-rerun
prior=docs/experiments/s9-local-campaign-h2-storage-reverse-100k-2026-12-07.json
python3 -B scripts/run_campaign_first_repeat_io.py "$runtime" "$out" "$campaign_id"
python3 -B -m scripts.experiments.compare_campaign_first_repeat_io "$out" "$runtime" "$prior" "$out/verified.json"
```

## 단일 SSD에서 후반 쓰기와 실시간 API 커밋 대기 재분석

2026-12-08에 전날의 10만 건 네 회차를 재분석했다. 모두 로컬 4파티션·4컨슈머, HTTP Mock 768MiB, H2 전용 볼륨 조건이다. Mac의 물리 장치는 내장 SSD 한 개였다. 가상화 프로세스가 연 `Docker.raw` 파일이 있는 APFS 볼륨 `disk3s5`의 물리 저장소는 `disk0s2`였다. Linux에서 H2와 MySQL의 볼륨은 모두 `254:1`에 마운트됐고 두 컨테이너의 쓰기 바이트는 `254:0`에 집계됐다. 추가 부하 실행은 0회다. [직전 실험 조건과 수락 결과](#전용-볼륨에서-첫-실행과-연속-실행의-입출력-대기)

각 화살표는 같은 회차의 앞 7만 건 평균에서 뒤 3만 건 평균으로의 변화를 나타낸다. 쓰기량은 컨테이너의 누적 `wbytes` 차이를 캠페인 수락 1만 건당 MiB로 환산했다. 이 값에는 동시에 들어온 실시간 요청과 DB의 백그라운드 쓰기도 포함된다.

| 실행 | MySQL 쓰기 (MiB/1만 건) | Mock 쓰기 (MiB/1만 건) | 실시간 API p95 앞→뒤 (ms) | 마지막 Mock 수락 실측 (초) | 앞 7만 건 속도를 유지할 때 (초, 가정) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1쌍 첫 실행 | 427.6 → 633.1 | 161.0 → 202.9 | 12.95 → 13.06 | 141.759 | 137.549 |
| 1쌍 연속 | 563.9 → 923.4 | 173.5 → 218.9 | 18.79 → 210.00 | 242.442 | 202.835 |
| 2쌍 첫 실행 | 498.1 → 717.9 | 168.5 → 202.9 | 16.67 → 15.50 | 173.696 | 170.178 |
| 2쌍 연속 | 436.6 → 721.4 | 159.2 → 202.0 | 11.82 → 21.48 | 158.401 | 140.700 |

**120초 목표는 전반 처리량에도 달려 있다.** 목표 속도인 초당 833.33건이면 7만 번째 수락은 84초다. 실제 네 회차는 96.284~141.985초였다. 마지막 열은 이 실측 시간에 10/7을 곱한 값이다. 뒤 3만 건이 각 회차의 앞 7만 건과 같은 속도로 끝나도 네 번 모두 120초를 넘는다.

**무엇을 기다렸나.** 가장 오래 걸린 1쌍 연속 회차에서 워커의 선점·결과 커밋은 1만 건당 약 2천 회를 유지했다. 결과 커밋 횟수는 1.69% 늘었고 커밋 한 번에 걸린 시간은 약 네 배가 됐다. 같은 구간에 MySQL 로그와 H2 영수증의 파일 동기화 한 번도 더 오래 걸렸다.

| 1쌍 연속 실행의 작업 | 1만 건당 호출 횟수 앞→뒤 | 호출당 평균 시간 앞→뒤 (ms) |
| --- | ---: | ---: |
| 워커 MySQL 선점 커밋 | 2,000 → 2,000 | 2.610 → 6.558 |
| 워커 MySQL 결과 커밋 | 2,003 → 2,037 | 2.643 → 10.530 |
| MySQL 리두 로그 동기화 | 12,441 → 11,983 | 0.468 → 1.260 |
| MySQL 바이너리 로그 동기화 | 4,585 → 4,465 | 1.267 → 3.390 |
| MySQL 데이터 파일 동기화 | 673 → 1,221 | 0.900 → 4.835 |
| H2 영수증 파일 동기화 | 5,240 → 5,416 | 1.715 → 3.798 |

세 종류의 MySQL 파일에서 동기화를 기다린 스레드 시간을 합하면 캠페인 1만 건당 23.893초 증가했다. 각 파일의 호출당 시간 변화에 앞뒤 평균 횟수를 곱한 항이 22.996초, 횟수 변화에 앞뒤 평균 시간을 곱한 항이 0.897초였다. 합산한 스레드 시간은 병렬 작업끼리 겹칠 수 있다. 네 회차에서 MySQL의 회차 평균 CPU 사용량은 0.40~0.58코어였고 CPU 할당량 제한으로 중단된 기간은 0회였다. 이 자료만으로 물리 SSD의 포화도나 장치 분리의 성능 효과는 결정할 수 없다.

**실시간 요청 35건을 각각 확인했다.** 1쌍 연속 회차에서 전체 실시간 요청 1,103건의 p95는 31.26ms였다. 앞 7만 건에서는 675건 중 3건, 뒤 3만 건에서는 428건 중 35건(8.18%)이 50ms를 넘었다. 뒤의 35건 중 33건은 각 요청의 JDBC `commit()`에서 클라이언트 응답 시간의 절반 이상을 보냈고, 나머지 2건은 SQL 실행에서 절반 이상을 보냈다. 가장 느린 요청은 1,116.27ms 중 1,112.64ms가 커밋이었다. 8만~9만 번째와 9만~10만 번째 수락 사이에 들어온 요청의 p95는 각각 210.00ms와 276.09ms였다. 같은 구간의 파일 동기화는 여러 요청의 합계이므로 개별 커밋을 지연시킨 파일은 추가 계측이 필요하다.

API 표본은 서버가 요청을 받기 시작한 시각으로 캠페인 수락 구간에 배정했다. p95는 해당 요청의 클라이언트 응답 시간을 정렬한 95% 순위 값이다. 네 회차의 동시 실시간 요청 3,378건 중 3,377건이 캠페인 수락 마감 안에 들어왔다. 첫 회차에서 마감 직후에 들어온 한 건은 전체 p95에만 포함했다. 캠페인의 마지막 수락 120초는 0/4회, 회차 전체 실시간 API p95 50ms는 4/4회 충족했다.

**검증 범위.** 원본 보고서와 I/O 관측 파일의 SHA-256을 확인하고, 네 회차 40구간의 쓰기량과 API p95를 원본 카운터·개별 응답에서 독립적으로 재계산했다. 캠페인 400,000건에서 유실·중복 수락은 0건이었고 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 413,178쌍이 일치했다. 종료 시 Kafka lag와 DLQ는 모두 0이었다. 다음 단일 장치 계측에서는 실시간 JDBC 커밋의 시작·종료와 MySQL 리두 로그·바이너리 로그·데이터 파일 동기화 시각을 대조할 수 있다. [원 측정 자료](experiments/s9-local-campaign-first-repeat-io-100k-2026-12-07.json) · [구간별 재분석 자료](experiments/s9-local-campaign-shared-disk-analysis-2026-12-08.json) · [분석 스크립트](../scripts/experiments/analyze_campaign_shared_disk.py)

아래 명령은 로컬에 보존한 원본에서 집계 JSON만 다시 생성한다.

```bash
python3 -B -m scripts.experiments.analyze_campaign_shared_disk \
  build/reports/s9-local-campaign-first-repeat-io-100k-20261207 \
  docs/experiments/s9-local-campaign-first-repeat-io-100k-2026-12-07.json \
  build/reports/campaign-shared-disk-recheck.json
```

## 통과했던 허가 전 묶음 구성의 10만 건 반복 검증

2026-12-08에 로컬 Docker의 전체 발송 경로로 미리 준비한 합성 캠페인 10만 건을 두 번 보냈다. 12월 5일 마지막 수락 115.782초와 실시간 API p95 8.37ms를 기록했던 구성의 재현성을 확인했다. 기준은 예약 시각부터 마지막 고유 Mock 수락까지 120초 이내, 그동안 보낸 실시간 접수 API의 클라이언트 p95 50ms 이하다. [이전 통과 회차](experiments/s9-local-campaign-precheck-reverse-100k-2026-12-05.json) · [이번 측정 자료](experiments/s9-local-campaign-target-repeats-100k-2026-12-08.json)

- Docker CPU 0~3을 공유하고 MySQL은 2 vCPU로 제한했다. 균등 배정한 Kafka 4파티션을 두 워커 JVM이 컨슈머 2개씩 처리했다. HTTP Mock은 과거 통과 조건인 384MiB로 고정했다. 12월 7일의 디스크 위치 비교는 768MiB로 수행한 별도 실험이다.
- 캠페인 허가 전 DB 확인, 허가 후 선점, 성공 결과 커밋의 상한은 각각 5건이다. 캠페인 허가는 초당 1,000건, Mock의 설정 지연은 1ms였다. 두 회차는 같은 합성 대상을 쓰고 매번 새 DB와 토픽에서 시작했다. 컨슈머별로 600건을 예열하고 실시간 기준 요청 50건을 보냈다. 캠페인 중에는 앞선 API 응답을 받은 뒤 200ms를 두고 다음 요청을 보냈다.
- JVM 실행 옵션, 컨테이너 이미지와 CPU·메모리 제한, DB 내구성 설정을 이전 통과 회차 원본과 비교했다. 이번 두 회차는 12월 5일 타임아웃 기록을 추가한 재측정(138.289초, 13.67ms)과 같은 클래스·의존 JAR을 사용했다. 타임아웃을 주입하지 않았다. 실험 외 로컬 컨테이너 한 개도 가동 중이어서 과거 실행과 호스트 부하까지 같았는지는 확인할 수 없다. [동일 빌드의 이전 재측정](experiments/s9-local-campaign-precheck-repeat-100k-2026-12-05.json)

| 회차 | 첫 수락 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 발송 중 실시간 API p95 | 두 기준 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 0.210초 | 181.810초 | 190.919초 | 523.78 | 34.54ms (866건) | 시간 초과 |
| 2 | 0.263초 | 328.991초 | 360.165초 | 277.65 | 112.66ms (1,500건) | 양쪽 초과 |

두 회차 모두 95,000번째 수락 전에 이미 120초가 지났다. 마지막 5,000건은 각각 9.110초와 31.174초가 걸렸다. 100만 건 20분에 필요한 평균은 약 833.34건/초다. 이번에 더 빨랐던 회차를 기준으로도 처리량을 약 59.1% 높여야 한다. 실측 규모는 회차당 10만 건이다.

**느려진 구간.** 워커 타이머는 단계 한 번의 평균 경과 시간을 측정한다. 선점과 결과 저장에는 최대 5건이 들어가고 공급자 시간은 HTTP 호출 한 번 기준이다. 네 컨슈머가 동시에 일하므로 단계 평균을 더해 캠페인 경과 시간을 계산할 수 없다.

| 단계 평균 | 12월 5일 통과 회차 | 이번 1회 | 이번 2회 |
| --- | ---: | ---: | ---: |
| 허가 전 DB 확인 | 0.44ms | 0.82ms | 1.09ms |
| 허가 후 선점 | 3.00ms | 6.25ms | 9.89ms |
| 공급자 호출 | 2.59ms | 4.90ms | 10.14ms |
| 결과 저장·커밋 | 2.68ms | 5.82ms | 14.10ms |

실시간 API에서 50ms를 넘긴 요청은 첫 회차 28건 중 3건, 두 번째 126건 중 80건에서 JDBC 커밋이 해당 요청 응답 시간의 절반을 넘었다. 전체 실시간 요청에서 JDBC 커밋 자체의 p95는 10.98ms와 57.56ms였다. 같은 두 회차에서 Linux가 기록한 I/O 대기 시간 비율(`io.pressure some`)은 MySQL에서 9.94%에서 16.38%로, Mock에서 6.17%에서 10.16%로 높아졌다. 이 비율은 해당 컨테이너의 작업 중 하나 이상이 I/O 때문에 대기한 시간의 비중이다. [Linux PSI 문서](https://docs.kernel.org/accounting/psi.html)

다음 계측에서는 느린 JDBC 커밋의 시작·종료와 MySQL redo·binlog 동기화 이벤트를 같은 시간축에 맞춘다. 기존 768MiB 원본은 2,000건 구간별 합계를 보관한다. 예를 들어 가장 느렸던 API의 JDBC 커밋(1,112.64ms)이 포함된 98,001~100,000번째 수락 구간에는 redo 동기화 2,302회, binlog 동기화 900회가 들어 있다. 그중 어느 이벤트가 이 요청과 겹쳤는지는 개별 이벤트의 시작·종료 시각이 필요하다. [기존 구간 분석](#단일-ssd에서-후반-쓰기와-실시간-api-커밋-대기-재분석) · [MySQL 8.4 대기 이벤트 타이머](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-current-table.html)

**발송 정합성.** 두 회차 모두 캠페인 대상 100,000건에 고유 영수증 100,000건이 대응했다.

| 회차 | 예열·실시간 포함 MySQL↔H2 일치 | 추가 발송 시도 | 기존 영수증 재응답 | 추가 저장 | 최종 Kafka 지연 / DLQ |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 103,316 | 0 | 0 | 0 | 0 / 0 |
| 2 | 103,950 | 28 | 28 | 0 | 0 / 0 |

두 번째 회차의 추가 시도는 캠페인 27건과 실시간 1건이었다. 각각 첫 시도는 `HTTP_UNKNOWN_TIMEOUT`으로 기록됐고, 재시도는 기존 영수증으로 성공했다. DB·H2 전수 대조와 HTTP 관측을 합쳐 유실·중복 저장이 0건임을 확인했다. 회차별 19개 Kafka 파티션의 커밋 오프셋이 끝 오프셋과 일치했다. 실측한 수락 경계는 HTTP Mock의 영수증 저장까지다.

두 부하 테스트와 분석 테스트 93개를 새로 실행했다. 분석 결과를 두 번 생성해 바이트 단위로 대조했다. 기본 `./gradlew --offline --console=plain test`는 `:test UP-TO-DATE`였고 기존 XML에 57개 클래스·473건이 기록돼 있었다. 실험 라벨의 로컬 컨테이너·네트워크·볼륨은 종료 후 각각 0개였다.

### 재현

이전에 준비한 런타임과 합성 캠페인 ID 파일을 사용한다. 매회 새 출력 디렉터리에서 실행한다.

```bash
runtime=build/reports/s9-local-campaign-timeout-checkpoint-20261205/runtime
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
out=build/reports/s9-campaign-target-repeats-rerun
for slot in 01-grouped 02-grouped
do
  python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$out/$slot" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false \
    --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 \
    --mock-memory-boundaries-only --campaign-precheck-batch true --precheck-100k
done
python3 -B -m scripts.experiments.verify_campaign_target_repeats "$out" "$runtime" \
  docs/experiments/s9-local-campaign-precheck-reverse-100k-2026-12-05.json \
  docs/experiments/s9-local-campaign-precheck-repeat-100k-2026-12-05.json "$out/verified.json" \
  --passing-run build/reports/s9-local-campaign-precheck-reverse-100k-20261205/grouped
```

## 실시간 JDBC 커밋과 MySQL 파일 동기화 시각 대조

2026-12-08에 합성 캠페인 10만 건을 미리 준비하고, 실시간 API의 JDBC 커밋 동안 MySQL의 redo·binlog 파일 동기화가 실제로 겹치는지 측정했다. 두 회차 모두 로컬 Docker에서 4파티션·4컨슈머(워커 JVM 2개), Mock 384MiB, 허가 전 DB 확인 최대 5건과 초당 허가 1,000건을 사용했다. 캠페인 예약 시각부터 마지막 고유 Mock 수락까지 120초, 동시 실시간 접수 API p95 50ms가 기준이다. [이전 무계측 반복](experiments/s9-local-campaign-target-repeats-100k-2026-12-08.json) · [두 회차 측정 자료](experiments/s9-local-campaign-commit-file-overlap-100k-2026-12-08.json)

| 회차 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 | 성능 기준 | JUnit |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| 첫 계측 | 436.599초 | 460.930초 | 216.95 | 233.51ms (1,801건) | 양쪽 초과 | 10분 제한 실패 |
| 재실행 | 342.837초 | 365.775초 | 273.39 | 189.52ms (1,536건) | 양쪽 초과 | 통과 |

첫 계측은 JUnit 10분 제한으로 실패했다. 종료 처리 중 저장한 영수증·발송 이력·오프셋을 독립적으로 대조했다. 재실행에서는 JUnit 총 제한을 20분, Mock의 최종 스냅샷 요청 대기를 15분, Docker 실행기의 대기를 22분으로 설정했다. HTTP 응답 타임아웃, 재시도 정책, 실시간 요청 간격 및 성능 기준은 두 회차에서 같았다. 관찰용 SQL이 추가된 로컬 진단 회차이므로 이전 무계측 실행과의 시간 차이에는 계측 부하와 실행 간 편차가 함께 들어 있다.

### 느린 API 요청에서 관측한 동기화

아래 표에서는 클라이언트가 측정한 API 응답이 50ms를 넘은 요청 중 JDBC 커밋 비중이 50%를 초과한 요청을 골랐다. 표에서 ‘가능’은 시계 표식 오차 때문에 확정할 수 없는 건수다.

| 회차 | API 50ms 초과 | 그중 JDBC 커밋 비중 >50% | redo 또는 binlog 확정 / 가능 | 백그라운드 redo 확정 | 같은 API 연결의 binlog 확정 / 가능 / 관측 없음 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 첫 계측 | 225 | 111 | 108 / 3 | 107 | 39 / 12 / 60 |
| 재실행 | 118 | 106 | 106 / 0 | 106 | 40 / 8 / 58 |

첫 계측에서 가장 느린 JDBC 커밋은 예약 후 277.953초에 시작해 1,217.19ms 걸렸다. 백그라운드 redo 동기화 한 번과 확실히 겹친 시간은 최소 1,032.71ms였다. 같은 커밋에서 다른 스레드의 binlog 동기화와도 최소 92.11ms 겹쳤다.

재실행에서 가장 느린 JDBC 커밋은 예약 후 141.378초에 시작해 1,181.31ms 걸렸다. 백그라운드 redo 동기화 한 번과 확실히 겹친 시간은 최소 746.12ms였다. 같은 커밋에서 다른 스레드의 binlog 동기화와도 최소 797.94ms 겹쳤다.

재실행에서 JDBC 커밋 비중이 50%를 초과한 느린 요청 106건의 커밋 시간을 더하면 36.667초였다. 최소 35.983초 동안 하나 이상의 로그 파일 동기화가 진행 중이었고, 그중 같은 API 연결의 binlog 동기화와 겹친 시간의 하한은 2.975초였다. 이 값은 서로 겹치는 동기화 구간을 한 번만 합산한 것이다.

실시간 API가 50ms 이내였던 요청도 첫 계측은 1,576건 중 1,327건, 재실행은 1,418건 중 1,227건에서 하나 이상의 파일 동기화와 겹쳤다. 긴 커밋의 원인을 좁히려면 같은 시각에 동기화가 있었다는 사실에 더해 그 요청의 MySQL 세션이 무엇을 기다렸는지를 봐야 한다. MySQL은 여러 트랜잭션을 한 그룹으로 커밋할 수 있다. 다음은 느린 커밋에서 해당 API의 MySQL 세션이 어떤 대기 상태에 머물렀는지 확인해, 직접 파일 동기화에 쓴 시간과 다른 스레드가 작업을 끝내기를 기다린 시간을 구분하는 것이다. [MySQL 바이너리 로그와 그룹 커밋](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html#sysvar_binlog_order_commits)

### 두 시계의 대조 방법

- 실제 JDBC `commit()`을 잰 기존 타이머의 시작·종료 값과 MySQL 드라이버가 이미 알고 있는 물리 연결 번호를 기록했다. 실시간 요청 경로에 관찰용 SQL을 추가하지 않았다. 각 커밋의 소요 시간을 같은 요청의 API 타이머와 대조했고 커밋 구간이 서블릿 처리 시간 안에 드는지 확인했다.
- 별도 읽기 전용 연결에서 짧은 MySQL 대기 이벤트를 만들고 그 전후를 API와 같은 JVM의 단조 시계로 기록했다. 파일 이벤트의 시작·종료는 MySQL 대기 타이머 값이다. 두 시계의 순서만으로 어느 쪽 경계에서도 겹침이 확실한 이벤트, 오차 범위 안에서만 가능한 이벤트, 관측된 겹침이 없는 경우로 분류했다. 같은 시각에 여러 파일이 동기화되면 공통 구간은 한 번만 합산했다. [MySQL 8.4 대기 이벤트 시간 측정](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-current-table.html)
- 각 구간을 읽은 뒤 시작·끝 표식이 65,536행 순환 이력에 모두 남아 있는지 확인했다. 마지막 커밋까지 시작된 동기화 작업도 끝났는지 조회했다. 파일 동기화를 실행한 MySQL 스레드와 물리 연결을 매칭해 같은 API 연결에서 수행한 binlog 동기화와 백그라운드 redo 동기화를 구분했다. 두 종류가 한 커밋 안에서 함께 관측될 수 있다. [MySQL 대기 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-events-waits-history-long-table.html) · [MySQL 스레드와 연결 번호](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-threads-table.html)

첫 계측과 재실행의 시계 표식은 각각 13,384개와 12,918개, 이력 보존을 검증한 구간은 326개와 285개였다. 이 요청들의 커밋 시작 경계를 둘러싼 표식 간격의 p95는 130.34ms와 68.96ms였다. 이 간격을 반영해 확정·가능을 분리했다.

### 발송 기록과 영수증

| 회차 | 캠페인 고유 수락 | 예열·실시간 포함 MySQL↔H2 일치 | 추가 시도 | 기존 영수증 재응답 | 추가 저장 | Kafka 최종 지연 / DLQ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 첫 계측 종료 스냅샷 | 100,000 | 104,251 | 50 | 50 | 0 | 0 / 0 |
| 재실행 | 100,000 | 103,986 | 37 | 37 | 0 | 0 / 0 |

예열·실시간을 포함해 MySQL 발송 기록과 H2 영수증 208,237쌍이 일치했다. 두 회차의 추가 저장·최종 Kafka 지연·DLQ는 모두 0건이었다. 각 회차에서 19개 Kafka 파티션의 커밋 오프셋과 끝 오프셋을 대조했다. 수락 경계는 HTTP Mock이 영수증을 저장한 시점이다.

분석 테스트를 포함한 Python 테스트 99개를 새로 실행했다. 두 회차의 가장 느린 커밋 다섯 건씩은 모든 파일 이벤트를 다시 순회해 겹침과 중복을 제거한 시간을 따로 검산했다. 집계 JSON을 두 번 생성해 바이트 일치를 확인했다. 기본 `./gradlew --offline --console=plain test`는 `:test UP-TO-DATE`였으며 기존 XML 57개 클래스·473건을 재사용했다. 실험 라벨의 컨테이너·네트워크·볼륨은 모두 0개였다.

### 재현

이전에 준비한 타임아웃 기록용 실험 런타임에 테스트 계측만 덧붙인다. 아래 경로에서 Java 21과 로컬 Docker를 사용한다. 출력 경로는 새 디렉터리를 지정한다.

```bash
base=build/reports/s9-local-campaign-timeout-checkpoint-20261205/runtime
out=build/reports/s9-commit-file-overlap-rerun
src="$out/overlay/src/test/java/dev/jinhyeon/notificationlab/campaign/batch"
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
mkdir -p "$src" "$out/overlay/scripts/experiments"
cp -R "$base" "$out/runtime"
cp build/reports/s9-local-campaign-precheck-100k-20261205/src/DeliveryTiming.java "$src"
cp build/reports/s9-local-campaign-timeout-checkpoint-20261205/src/CampaignDeliveryPilotTest.java "$src"
cp scripts/experiments/IsolatedCampaignMock.java "$out/overlay/scripts/experiments/"
git apply --directory="$out/overlay" docs/experiments/s9-scheduled-campaign-commit-file-overlap.patch
javac --release 21 -proc:none -parameters -cp "$base/classes:$base/lib/*" -d "$out/runtime/classes" \
  "$src/DeliveryTiming.java" "$src/CampaignDeliveryPilotTest.java" \
  "$out/overlay/scripts/experiments/IsolatedCampaignMock.java" scripts/experiments/CampaignCommitSync.java
python3 -B scripts/run_shared_cpu_comparison.py "$out/runtime" "$out/measured" "$campaign_id" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
  --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
  --campaign-precheck-batch true --precheck-100k --commit-file-overlap
python3 -B -m scripts.experiments.summarize_campaign_commit_file_overlap "$out/measured" "$out/runtime" \
  docs/experiments/s9-local-campaign-target-repeats-100k-2026-12-08.json "$base" "$out/verified.json"
```

## 느린 실시간 API의 MySQL 커밋 대기

2026-12-08에 로컬에서 캠페인 10만 건을 보내며 동시에 들어온 실시간 접수 요청을 관측했다. 직전 실험은 파일 동기화가 커밋과 겹친 시각을 기록했다. 이번에는 실행 중인 MySQL 문장을 특정하고, 그 문장에 속한 완료 이벤트의 시간을 읽었다. [직전 파일 동기화 실험](#실시간-jdbc-커밋과-mysql-파일-동기화-시각-대조) · [이번 회차의 검증 자료](experiments/s9-local-campaign-commit-session-waits-100k-2026-12-08.json)

| 로컬 캠페인 10만 건 | 첫 고유 수락 | 95,000번째 수락 | 마지막 고유 수락 | 평균 수락/초 | 발송 중 실시간 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 직전 파일 동기화 계측 | 0.167초 | 342.837초 | 365.775초 | 273.39건 | 189.52ms |
| 세션별 대기 계측 추가 | 0.537초 | 480.133초 | 512.626초 | 195.07건 | 194.29ms |

이번 회차는 마지막 수락 목표 120초를 392.626초, API p95 목표 50ms를 144.29ms 초과했다. 발송 중 실시간 요청 2,012건 중 306건이 50ms를 넘었다. 그중 응답 시간의 절반을 초과해 JDBC 커밋을 기다린 요청은 127건이었다. **123건에서 같은 세션의 커밋 문장과 대기 이력을 확인했고, 4건은 실행 중 문장 관측을 놓쳤다.** 확인한 요청의 JDBC 커밋은 합계 35.887초로, 127건의 JDBC 커밋 시간 중 99.3%를 차지했다.

| 확인한 123건의 MySQL COMMIT | 시간 합계 | 문장 시간 35.823초 중 비중 | 해당 시간이 문장의 절반을 넘긴 요청 |
| --- | ---: | ---: | ---: |
| 그룹 커밋 완료 신호 대기 (`COND_done`) | 23.415초 | 65.36% | 65건 |
| 같은 세션이 수행한 binlog 파일 동기화 | 4.240초 | 11.84% | 21건 |
| binlog flush 단계 뮤텍스 획득 (`LOCK_log`) | 2.459초 | 6.86% | 9건 |
| binlog sync 단계 뮤텍스 획득 (`LOCK_sync`) | 1.124초 | 3.14% | 5건 |
| binlog commit 단계 뮤텍스 획득과 그 밖의 계측 대기 | 0.010초 | 0.03% | 0건 |
| 선택한 하위 대기로 설명되지 않은 문장 시간 | 4.584초 | 12.80% | 19건 |

71건에서 그룹 완료 신호를 기다렸고 다른 52건에서 직접 binlog를 동기화했다. 이번 표본에서 두 이벤트를 함께 기록한 문장과 API 세션이 직접 redo 파일을 동기화한 문장은 각각 0건이었다. JDBC 커밋이 가장 긴 세 건은 약 1초씩 그룹 완료 신호를 기다렸다. 이 결과는 해당 세션이 시간을 보낸 위치를 보여 준다. 그룹을 처리한 다른 스레드의 디스크 시간, OS 스케줄링 시간 및 그룹별 리더의 신원은 미측정이다.

표의 분모는 MySQL이 기록한 커밋 문장의 합계다. JDBC와 MySQL은 서로 다른 타이머와 경계에서 측정한다. 123건 중 5건에서는 MySQL 문장 시간이 JDBC보다 길었고 최대 차이는 1.146ms였다. MySQL의 대기·문장 타이머도 원래 해상도가 달라, 하위 대기의 합이 문장 시간을 소폭 초과한 양은 합계 8.974ms였다. 해당 문장의 미설명 시간은 0으로 표시했다. 계측용 이벤트와 관찰 SQL이 추가된 두 회차의 시간 차이에는 실행 간 편차도 포함된다. [MySQL 8.4 이벤트 타이머](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-timing.html)

### 발송 정합성과 다음 비교

캠페인 100,000건, 예열 2,400건, 실시간 2,062건(기준 50건 포함)의 MySQL 발송 기록과 H2 영수증 104,462쌍이 일치했다. 추가 시도 60회 중 타임아웃은 58회, I/O 오류는 2회였다. Mock은 기존 영수증을 58회 반환했다. 캠페인 누락과 추가 저장은 모두 0건이었다. Kafka 19개 관련 파티션의 최종 지연·이벤트 재발행으로 인한 중복 기록·DLQ는 모두 0건이었다. 이번 부하 JUnit 1개와 Python 분석·실행기 테스트 106개는 새로 통과했고, 기본 Gradle 테스트는 기존 57개 클래스·473건의 결과를 재사용했다.

다음 비교에서는 4개 Kafka 컨슈머를 유지한 채 캠페인 DB 쓰기 트랜잭션을 열기 전 동시 실행 상한을 JVM당 2개와 1개로 바꾼다. 캠페인 마지막 수락과 실시간 API p95를 함께 측정해 그룹 완료 대기 단축과 발송 처리량의 관계를 확인한다. 100만 건 20분 목표의 최종 검증에는 별도의 100만 건 실측이 필요하다.

### 재현 조건과 확인 방법

로컬 Docker의 내부 네트워크에서 MySQL 8.4.8, Kafka 4.0.2와 Java 21을 사용했다. 워커 JVM 2개에 캠페인 컨슈머를 2개씩 두고, 4파티션 균등 배정·초당 허가 1,000건·허가 전 DB 확인 최대 5건·Mock 384MiB를 사용했다. 실시간 API는 직전 응답을 받은 뒤 200ms 후 다음 요청을 보냈다. 지연을 주입하지 않았다.

1. API 스레드는 기존 JDBC 커밋의 연결 번호와 호출 순번을 메모리에 표시한다. 별도의 관측용 연결이 8ms 이상 열린 호출을 확인하면, 실제 커밋이 진행 중인 MySQL 스레드와 문장 이벤트 번호를 읽는다. 조회가 끝나기 전에 호출이 바뀐 표본은 제외한다.
2. JDBC 호출이 25ms 이상 걸렸으면 종료 후 같은 스레드·문장 번호의 완료 이력을 조회한다. SQL 본문이나 알림 식별자는 수집하지 않는다. 각 대기의 상위 이벤트가 그 문장에 연결되는지, 스레드별 보관 한도(문장·단계 각 32행, 대기 128행) 때문에 앞부분이 잘렸는지 검증한다. [MySQL 8.4 이벤트 이력](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-event-tables.html) · [이벤트의 상하 관계](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-statement-tables.html)
3. 시간은 완료 이벤트의 `TIMER_WAIT`를 사용하고 중첩된 이벤트는 가장 안쪽 대기만 합산한다. `waiting for handler commit`은 여러 대기를 포함하는 상위 단계여서 별도로 제시한다. `COND_done`은 이 버전에서 같은 그룹의 작업 완료 신호를 기다릴 때 쓰는 조건 변수다. `LOCK_log`·`LOCK_sync`·`LOCK_commit`은 각각 binlog의 flush·sync·commit 단계 진입에 쓰는 뮤텍스다. 파일의 `sync`와 뮤텍스 획득 시간은 각각 집계했다. [MySQL 8.4.8 그룹 커밋 소스](https://github.com/mysql/mysql-server/blob/mysql-8.4.8/sql/rpl_commit_stage_manager.cc#L315-L340) · [binlog 단계 전환](https://github.com/mysql/mysql-server/blob/mysql-8.4.8/sql/binlog.cc#L8328-L8463)

직전 파일 동기화 실험에서 검증한 런타임을 복사하고 이번 관측 클래스만 컴파일한다. 이전 절의 재현 절차로 기준 런타임과 기준 실행 자료를 준비할 수 있다. 실행마다 새 출력 경로를 사용한다.

```bash
base=build/reports/s9-local-campaign-commit-file-overlap-100k-20261208
out=build/reports/s9-commit-session-waits-rerun
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
ref=docs/experiments/s9-local-campaign-commit-file-overlap-100k-2026-12-08.json
mkdir -p "$out/overlay/scripts/experiments"
cp -R "$base/runtime" "$out/runtime"
cp scripts/experiments/CampaignCommitSync.java "$out/overlay/scripts/experiments/"
git apply --directory="$out/overlay" docs/experiments/s9-scheduled-campaign-commit-session-waits.patch
javac --release 21 -proc:none -parameters -cp "$base/runtime/classes:$base/runtime/lib/*" -d "$out/runtime/classes" \
  "$out/overlay/scripts/experiments/CampaignCommitSync.java" scripts/experiments/CampaignSessionWaits.java
python3 -B scripts/run_shared_cpu_comparison.py "$out/runtime" "$out/measured" "$campaign_id" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
  --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
  --campaign-precheck-batch true --precheck-100k --commit-file-overlap --commit-session-waits
python3 -B -m scripts.experiments.summarize_campaign_session_waits "$out/measured" "$out/runtime" \
  "$base/confirmed" "$base/runtime" "$ref" "$out/verified.json"
```

## 캠페인 워커당 DB 쓰기 동시성 2개와 1개 비교

2026-12-08에 두 캠페인 워커가 실시간 API와 같은 MySQL을 사용할 때, 워커가 동시에 시작할 수 있는 쓰기를 줄이면 실시간 요청의 커밋 대기가 줄어드는지 측정했다. 캠페인 워커는 JVM 두 개에 컨슈머를 두 개씩 두었다. 쓰기 상한이 JVM당 2개면 두 워커를 합쳐 최대 4개, JVM당 1개면 최대 2개다. 실시간 API와 Relay에는 이 상한을 적용하지 않았다. [직전 실시간 커밋 대기 실험](#느린-실시간-api의-mysql-커밋-대기) · [두 회차 검증 자료](experiments/s9-local-campaign-write-limit-100k-2026-12-08.json)

| 워커 JVM당 동시 쓰기 | 첫 수락 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 (표본) | 120초 / 50ms 충족 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 2개 | 0.572초 | 517.735초 | 541.309초 | 184.74건 | 102.68ms (2,230건) | 초과 / 초과 |
| 1개 | 0.240초 | 355.675초 | 373.128초 | 268.00건 | 194.40ms (1,551건) | 초과 / 초과 |

1개 조건의 마지막 수락은 2개 조건 대비 -168.181초, 평균 수락 속도는 +83.27건/초, 실시간 접수 API p95는 +91.72ms였다. 10만 건을 120초 안에 수락하려면 예약 시각부터 평균 833.33건/초 이상이 필요하다. 두 기준을 함께 충족한 회차는 0/2회였다.

### 워커가 쓰기 허가와 MySQL 커밋을 기다린 시간

| 상한 | 워커 | 관측 동시 쓰기 최대 | 쓰기 커밋 | 허가를 기다린 쓰기 | 누적 허가 대기 | 전체 쓰기 1회당 평균 대기 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2 | campaign-a | 2 | 20,907 | 118 | 7.542초 | 0.361ms |
| 2 | campaign-b | 2 | 20,887 | 101 | 9.407초 | 0.450ms |
| 1 | campaign-a | 1 | 20,460 | 5,110 | 61.116초 | 2.987ms |
| 1 | campaign-b | 1 | 20,445 | 5,299 | 69.680초 | 3.408ms |

워커 두 대에서 쓰기 허가를 기다린 비율은 각각 219/41,794건(0.52%)과 10,409/40,905건(25.45%)이었다. 스레드별 대기를 합산한 값은 16.948초와 130.795초였다. 이 합계에는 여러 스레드가 같은 시간에 기다린 구간도 들어간다. 허가 시간 초과와 트랜잭션 시작 실패는 두 회차 모두 0건이었다. 워커에서 측정한 DB 선점 1회 평균은 15.96→10.09ms, 결과 처리 1회 평균은 20.10→15.59ms, 공급자 호출 1회 평균은 14.83→10.62ms였다. 세 단계 모두 1개 회차에서 짧아졌다.

| 상한 | 실시간 API 50ms 초과 | 그중 JDBC 커밋 비중 >50% | 확인한 MySQL 문장 | 그룹 완료 대기 합계 | 확인한 문장 1건당 그룹 대기 | 문장 시간 중 그룹 대기 / 직접 binlog 동기화 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 228/2,230 (10.22%) | 126 | 120 | 16.373초 | 136.44ms | 50.19% / 11.80% |
| 1 | 118/1,551 (7.61%) | 94 | 93 | 17.633초 | 189.60ms | 49.92% / 7.42% |

50ms를 넘고 JDBC 커밋이 응답의 절반을 초과한 요청 중 같은 MySQL 문장을 확인한 건수는 각각 120/126건과 93/94건이었다. 확인한 커밋 문장당 평균 그룹 완료 대기는 136.44ms와 189.60ms였다. 여기서 그룹 완료 대기는 MySQL 세션이 같은 그룹의 커밋 완료 신호를 기다린 시간이다. 표의 비율은 이력을 확인한 커밋 문장 시간 합계를 분모로 썼다. 실시간 API p95는 캠페인 발송 중 보낸 전체 실시간 요청을 대상으로 계산했다. 전체 요청 중 50ms를 넘긴 비율은 10.22%에서 7.61%로 줄었지만, 95번째 백분위에 해당하는 요청은 102.68ms에서 194.40ms로 길어졌다. 두 설정을 한 방향으로 한 번씩 측정했기 때문에 시간 차이에는 실행 순서와 회차별 부하 편차가 함께 들어갈 수 있다.

상한 2개일 때 느린 커밋 6건에서는 실행 중인 문장을 포착하지 못했다. 상한 1개일 때 실시간 요청 752번은 JDBC 커밋 375.766ms, MySQL 커밋 문장 362.494ms, 하위 대기 합계 375.826ms로 기록됐다. 하위 대기가 문장보다 13.333ms 길어 기존 허용 오차(0.1ms와 문장 시간 1% 중 큰 값)를 초과했다. 이 요청은 실시간 API p95와 50ms 초과 건수에 포함하고 그룹 대기 시간 집계에서 제외했다. MySQL 8.4는 대기에 사이클 타이머, 문장에 별도 시간 타이머를 사용한다. 이 사례의 오차 원인은 별도로 확인하지 못했다. [MySQL 이벤트 타이머](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-timing.html)

### 수락·재시도 정합성과 예열 재실행

| 상한 | 캠페인 고유 수락 | 예열·실시간 포함 MySQL↔H2 영수증 일치 | 추가 발송 시도 | 기존 영수증 재응답 | 캠페인 누락 / 추가 저장 | Kafka 최종 지연 / DLQ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 100,000 | 104,680 | 22 | 22 | 0 / 0 | 0 / 0 |
| 1 | 100,000 | 104,001 | 44 | 44 | 0 / 0 | 0 / 0 |

캠페인 고유 수락은 합계 20만 건, 예열·실시간을 포함한 MySQL↔H2 영수증 일치는 208,681쌍이었다. 캠페인 수락 누락 0건, 추가 영수증 저장 0건, 두 회차 최종 Kafka 지연과 DLQ는 각각 0건이었다. 추가 시도는 MySQL 발송 시도 이력에서, 기존 영수증 재응답은 Mock의 멱등성 카운터에서 각각 읽었다. 고유 수락은 Mock에 저장된 수락을 뜻한다.

처음 시도한 상한 2개 회차는 사전 저장에 94.489초가 걸렸고 예약까지 38.995초가 남았다. 예열 2,400건 완료를 기다리다 60초 제한에 걸려 발송 비교에서 제외했다. 당시 실시간 API 측정은 0건이었고 예열 완료 건수는 저장되지 않았다. 본 측정 두 회차의 예약 전 준비 시간을 140초에서 240초로 늘렸다. 예열과 기준 요청 50건은 예약보다 각각 118.1초, 119.7초 먼저 끝났다. 두 회차 모두 캠페인 수락 시간은 예약 시각부터 계산했다.

본 부하 JUnit 2개, 실제 JDBC 트랜잭션을 사용하는 상한·롤백·읽기 검증 3개, Python 테스트 111개를 새로 실행해 통과했다. 직전 세션 대기 요약을 다시 생성해 원본 JSON과 바이트 단위로 일치함을 확인했다. 기본 Gradle 테스트는 기존 57개 클래스의 473건을 재사용했다. 실험용 Docker 컨테이너·네트워크·볼륨 잔여는 각각 0개였다. 다음에는 같은 조건에서 1개→2개로 순서를 바꿔 마지막 수락, 실시간 API p95와 느린 커밋의 그룹 대기 차이가 반복되는지 확인한다.

### 재현과 검증 경계

측정 조건은 로컬 Docker의 4파티션·4컨슈머(워커 JVM 2개), Mock 384MiB, 사전 준비된 합성 캠페인 100,000건, 균등 파티션 배정, 허가 전 확인·선점·결과 최대 5건, 캠페인 초당 허가 1,000건이다. 실시간 API는 직전 응답이 돌아온 뒤 200ms 후 다음 요청을 보냈다. MySQL 내구성은 두 회차 모두 `sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`이다. 각 회차에 빈 실험 DB·Kafka·Mock을 사용했다.

- 측정용 리스너를 캠페인 워커 두 JVM의 JDBC 트랜잭션 매니저에만 등록했다. 각 JVM은 쓰기 트랜잭션을 시작하기 전에 허가를 받고, 커밋·롤백 완료 또는 시작 실패 시 반환한다. 기존 트랜잭션에 참여하는 개별 결과 갱신은 바깥의 묶음 쓰기 허가를 공유한다. 읽기 전용 사전 확인, 공급자 HTTP 호출, 실시간 API 및 Relay는 기존 경로로 실행했다. [Spring Framework 6.2.19 트랜잭션 시작 순서](https://github.com/spring-projects/spring-framework/blob/v6.2.19/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L490-L505) · [커밋 후 완료 통지](https://github.com/spring-projects/spring-framework/blob/v6.2.19/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L778-L793)
- 워커별로 예열 종료 시점과 발송 종료 시점의 차이를 계산했다. 허가를 얻은 횟수와 실제 완료된 쓰기 수를 맞추고, 묶음 선점·결과 건수는 앱의 기존 커밋 카운터와 각각 대조했다. 쓰기 1·2개가 동시에 진행된 횟수로 측정 구간의 실제 상한도 확인했다. 허가 대기 시간은 스레드별 누적값이다.
- MySQL 그룹 커밋 대기는 실시간 API가 50ms를 초과하고 JDBC 커밋이 응답 시간의 절반을 넘긴 요청에서 집계했다. 실행 중 동일 세션의 문장 번호를 확인한 뒤 완료된 하위 대기만 사용했다. 요청 수와 이력을 확인한 요청 수를 함께 기록했다. [세션과 MySQL 대기 이력을 연결하는 방법](#느린-실시간-api의-mysql-커밋-대기)

직전 세션 대기 실험에서 검증한 런타임 및 파일 동기화 실험에서 컴파일한 파일럿 소스를 사용한다. `out`에는 새 출력 디렉터리를 지정한다.

```bash
base=build/reports/s9-local-campaign-commit-session-waits-100k-20261208
pilot=build/reports/s9-local-campaign-commit-file-overlap-100k-20261208/src/CampaignDeliveryPilotTest.java
out=build/reports/s9-campaign-write-limit-rerun
src="$out/overlay/src/test/java/dev/jinhyeon/notificationlab/campaign/batch"
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
ref=docs/experiments/s9-local-campaign-commit-session-waits-100k-2026-12-08.json
mkdir -p "$src" "$out/checks"
cp -R "$base/runtime" "$out/runtime"
cp "$pilot" "$src/"
git apply --directory="$out/overlay" docs/experiments/s9-scheduled-campaign-write-limit.patch
javac --release 21 -parameters -proc:none -cp "$base/runtime/classes:$base/runtime/lib/*" -d "$out/runtime/classes" \
  "$src/CampaignDeliveryPilotTest.java" scripts/experiments/CampaignWriteLimit.java
javac --release 21 -parameters -proc:none -cp "$out/runtime/classes:$out/runtime/lib/*" -d "$out/checks" \
  scripts/experiments/CampaignWriteLimitCheck.java
java -cp "$out/checks:$out/runtime/classes:$out/runtime/lib/*" org.junit.runner.JUnitCore \
  dev.jinhyeon.notificationlab.campaign.batch.CampaignWriteLimitCheck
run_limit() {
  python3 -B scripts/run_shared_cpu_comparison.py "$out/runtime" "$out/$1" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --commit-file-overlap --commit-session-waits \
    --campaign-write-limit "$2" --schedule-lead-seconds 240
}
run_limit 01-limit-2 2
run_limit 02-limit-1 1
python3 -B -m scripts.experiments.compare_campaign_write_limits "$out" "$out/runtime" \
  "$base/measured" "$base/runtime" "$ref" "$out/verified.json"
```

## 캠페인 워커당 DB 쓰기 동시성 역순 비교

2026-12-08에 로컬 Docker에서 워커 JVM당 DB 쓰기 상한을 1개→2개 순서로 바꿔 합성 캠페인 10만 건씩 보냈다. 앞선 2개→1개와 같은 런타임으로 4파티션·4컨슈머(2개 JVM), Mock 384MiB, 균등 파티션 배정, 캠페인 초당 허가 1,000건을 적용했다. 허가 전 확인·선점·결과 묶음은 각각 최대 5건이다. 공유 MySQL 8.4.8의 `sync_binlog`와 `innodb_flush_log_at_trx_commit`은 모두 1이었다. 예열 2,400건과 실시간 기준 요청 50건은 예약 시각보다 각각 164.4초와 167.7초 먼저 끝났다. [정순 실험 기록](#캠페인-워커당-db-쓰기-동시성-2개와-1개-비교) · [역순 검증 자료](experiments/s9-local-campaign-write-limit-reverse-100k-2026-12-08.json)

### 예약 후 Mock 수락과 실시간 API p95

| 실행 순서 | 워커 JVM당 동시 쓰기 | 첫 수락 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 (표본) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 직전 | 2개 | 0.572초 | 517.735초 | 541.309초 | 184.74건 | 102.68ms (2,230건) |
| 직전 | 1개 | 0.240초 | 355.675초 | 373.128초 | 268.00건 | 194.40ms (1,551건) |
| 이번 | 1개 | 0.250초 | 225.667초 | 242.198초 | 412.89건 | 51.60ms (1,077건) |
| 이번 | 2개 | 0.263초 | 354.046초 | 371.054초 | 269.50건 | 131.77ms (1,576건) |

워커 JVM당 쓰기 상한 1개는 2개보다 마지막 수락이 정순 168.181초, 역순 128.856초 빨랐다. 역순에서 평균 수락 속도는 269.50건/초에서 412.89건/초로 늘었다. 가장 빠른 회차도 마지막 수락 목표를 122.198초 초과했다. 네 회차 모두 마지막 수락 120초와 실시간 API p95 50ms를 넘었다.

1개 조건의 전체 API p95는 2개 대비 정순에서 91.72ms 늘었고 역순에서는 80.17ms 줄었다. 요청 시작 시각으로 같은 구간을 잘라 보니, 예약 후 첫 120초의 p95는 상한 1개가 정순 64.32ms(507건), 역순 41.18ms(545건), 상한 2개가 정순 83.46ms(499건), 역순 66.82ms(518건)였다. 이어지는 120~240초에는 상한 1개가 정순 298.91ms·역순 82.63ms, 상한 2개가 정순 140.17ms·역순 255.19ms였다. 각 구간은 원본 요청 타이머의 `startAfterMillis - drainStartAfterMillis`로 나눠 p95를 다시 계산했다. 전체 p95 차이의 방향은 반복되지 않았다. 실시간 요청은 직전 응답을 받은 뒤 200ms 후 보냈으므로 발송 시간과 회차별 지연에 따라 표본 수가 달라진다.

### 쓰기 상한과 실시간 MySQL 대기

| 쓰기 상한 | 관측된 워커별 최고 동시 실행 | 쓰기 커밋 | 허가 대기 건수 | 스레드별 대기 합계 |
| ---: | --- | ---: | ---: | ---: |
| 1개 | A 1개, B 1개 | 40,338 | 9,930 (24.62%) | 55.068초 |
| 2개 | A 2개, B 2개 | 41,116 | 70 (0.17%) | 6.773초 |

역순 상한 1개와 2개에서 각 워커의 실제 최대 동시 쓰기가 설정한 값까지 도달했다. 허가를 기다린 시간은 스레드별 합계다. 두 회차 모두 허가 시간 초과와 트랜잭션 시작 실패는 없었다. 역순에서 상한 2개와 1개의 워커 평균 선점 시간은 8.76ms와 7.77ms, 결과 처리 시간은 13.41ms와 8.74ms, 공급자 호출 시간은 11.08ms와 6.30ms였다.

| 실행 순서 | 쓰기 상한 | 실시간 API 50ms 초과 | 그중 JDBC 커밋 비중 >50% | 같은 MySQL 문장 확인 | 문장당 평균 그룹 대기 | 문장 시간 중 그룹 대기 / 직접 binlog 동기화 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 직전 | 2개 | 228/2,230 (10.22%) | 126 | 120 | 136.44ms | 50.19% / 11.80% |
| 직전 | 1개 | 118/1,551 (7.61%) | 94 | 93 | 189.60ms | 49.92% / 7.42% |
| 이번 | 1개 | 55/1,077 (5.11%) | 24 | 24 | 140.26ms | 42.11% / 8.44% |
| 이번 | 2개 | 124/1,576 (7.87%) | 106 | 106 | 199.94ms | 70.02% / 10.60% |

표는 실시간 API가 50ms를 넘고 JDBC 커밋이 응답 시간의 절반을 초과한 요청에서 같은 MySQL 문장을 확인한 결과다. 문장당 평균에는 확인된 문장 전체를 사용했다. 상한 1개의 그룹 완료 대기는 상한 2개 대비 정순에서 53.17ms 늘었고 역순에서 59.67ms 줄었다. 역순에서는 대상 커밋 24건과 106건 전부의 대기를 확인했다. 캠페인 마지막 수락은 두 비교에서 같은 방향이었고, 전체 실시간 API p95와 해당 MySQL 대기는 회차별 방향이 달랐다. 각 상한의 관찰은 두 회차다. 쓰기 1개는 후속 처리량 비교의 기준 후보로 두고 실시간 API p95를 함께 검증한다. [MySQL 문장과 하위 대기 연결 방법](#느린-실시간-api의-mysql-커밋-대기)

### 발송 정합성과 테스트

| 쓰기 상한 | 고유 캠페인 수락 | 예열·실시간 포함 MySQL↔H2 영수증 일치 | 추가 시도 / 기존 영수증 반환 | 캠페인 누락 / 추가 영수증 저장 | Kafka 최종 지연 / DLQ |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1개 | 100,000 | 103,527 | 9 / 9 | 0 / 0 | 0 / 0 |
| 2개 | 100,000 | 104,026 | 31 / 31 | 0 / 0 | 0 / 0 |

역순의 캠페인 고유 수락 20만 건을 확인했다. MySQL 발송 기록과 H2 영수증 207,553쌍을 대조했다. 두 회차의 응답 타임아웃 40회 뒤 추가 호출은 기존 영수증을 돌려받았다. Outbox와 Kafka 이벤트 4,841건의 연결을 검증했다. Kafka 재전달 이벤트와 최종 소비 지연, DLQ는 모두 0건이었다.

두 부하 JUnit과 JDBC 쓰기 상한·롤백 검증 3개, Python 테스트 113개를 새로 통과했다. 정순 요약을 재생성해 기존 JSON과 바이트 단위로 대조했다. 기본 Gradle 테스트는 기존 57개 클래스의 473건을 재사용했다. 실험용 Docker 컨테이너·네트워크·볼륨의 잔여는 각각 0개였다.

### 재현

직전 실험에서 검증한 클래스와 라이브러리 묶음을 다시 사용한다. 로컬 Docker 이미지 ID와 CPU·메모리 설정, 실행 인자, MySQL 내구성, 예열 완료 시각을 원본과 대조한다. 각 명령은 합성 캠페인과 빈 DB·Kafka·Mock으로 새 회차를 실행한다. 실행마다 새로운 출력 경로를 지정한다.

```bash
forward=build/reports/s9-local-campaign-write-limit-100k-20261208
sessions=build/reports/s9-local-campaign-commit-session-waits-100k-20261208
out=build/reports/s9-local-campaign-write-limit-reverse-rerun
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
reference=docs/experiments/s9-local-campaign-commit-session-waits-100k-2026-12-08.json
forward_report=docs/experiments/s9-local-campaign-write-limit-100k-2026-12-08.json

run_limit() {
  python3 -B scripts/run_shared_cpu_comparison.py "$forward/runtime" "$out/$1" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --commit-file-overlap --commit-session-waits \
    --schedule-lead-seconds 240 --campaign-write-limit "$2"
}
run_limit 01-limit-1 1 && run_limit 02-limit-2 2 &&
  python3 -B -m scripts.experiments.compare_campaign_write_limits "$out" "$forward/runtime" \
    "$sessions/measured" "$sessions/runtime" "$reference" "$out/verified.json" --reverse-of "$forward_report"
```

## MySQL 상세 추적을 끈 10만 건과 켠 10만 건 비교

2026-12-08에 로컬 Docker에서 같은 합성 캠페인 10만 건씩을 추적 끔→켬 순서로 발송했다. 두 회차 모두 4파티션·4컨슈머(워커 JVM 2개), 워커 JVM당 동시 DB 쓰기 상한 1개, Mock 384MiB, 캠페인 허가 초당 1,000건, 허가 전 확인·선점·결과 저장은 각각 최대 5건으로 실행했다. MySQL 8.4.8의 `sync_binlog`와 `innodb_flush_log_at_trx_commit`은 모두 1이다. 예열 2,400건과 실시간 기준 요청 50건은 예약 167.9초·168.5초 전에 각각 끝났다. [실행 파일과 설정을 대조한 기준 회차](#캠페인-워커당-db-쓰기-동시성-역순-비교) · [이번 측정 자료](experiments/s9-local-campaign-trace-overhead-100k-2026-12-08.json)

추적을 켠 회차에는 실시간 API JDBC 커밋을 MySQL 파일 동기화 및 같은 세션의 완료 대기 이력과 연결하는 두 옵션을 함께 적용했다. MySQL 계측 설정과 관찰 쿼리가 함께 바뀐다. 두 회차 모두 클라이언트 API 지연, 워커 단계 타이머, Mock 수락·영수증 및 Kafka 오프셋을 기록했다. 준비 시간은 240초, JUnit 대기는 20분, Docker 연결 대기는 22분, Mock 체크포인트 대기는 15분으로 맞췄다. 수락 시간은 예약 시각부터 계산했다. [상세 추적의 MySQL 대기 연결 방법](#느린-실시간-api의-mysql-커밋-대기)

### 예약 후 수락과 실시간 API

| 상세 추적 | 첫 수락 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 (표본) | 120초 / 50ms |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 끔 | 0.294초 | 167.577초 | 176.324초 | 567.14건 | 22.52ms (830건) | 초과 / 충족 |
| 켬 | 0.255초 | 351.743초 | 375.946초 | 266.00건 | 124.78ms (1,584건) | 초과 / 초과 |

추적을 켠 회차에서 마지막 수락은 199.622초 길었고, 평균 처리량은 초당 301.14건 낮았으며, 실시간 API p95는 102.26ms 길었다. 예약 후 처음 120초에 시작한 실시간 요청만 집계해도 p95는 22.11ms와 53.90ms였다. 원본의 `startAfterMillis - drainStartAfterMillis`로 구간을 분리하고 응답 시간을 다시 정렬했다. 같은 순서에서 회차당 한 번 측정했기 때문에 관측 차이에는 실행 순서와 호스트 부하 변동이 포함될 수 있다.

상세 추적을 끈 회차의 95,000번째 수락도 167.577초였다. 마지막 수락을 120초로 줄이려면 평균 수락이 567.14건/초에서 약 833.33건/초로 올라야 한다. 두 회차 모두 수락 목표를 초과했고, API p95 기준은 추적을 끈 회차가 충족했다.

### 워커의 DB 처리와 HTTP 호출

| 상세 추적 | 워커 선점 평균 | 공급자 호출 평균 | 결과 저장 평균 | 평균 HTTP 동시 요청 추정 | Mock 관측 최대 동시 요청 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 끔 | 6.06ms | 4.42ms | 5.45ms | 2.50개 | 4개 |
| 켬 | 9.83ms | 10.83ms | 15.07ms | 2.88개 | 4개 |

평균 동시 호출 추정치는 캠페인 워커의 공급자 호출 누적 시간을 예약 이후 마지막 수락까지의 시간으로 나눴다. Mock의 최대값은 서버가 관찰한 수치다. CPU·입출력 관측 구간에서 작업 일부가 입출력을 기다린 시간 비율(PSI some)은 MySQL 9.27→18.29%, Mock 5.82→11.03%였다. 추적을 켠 회차의 50ms 초과 API 116건 중 88건은 JDBC 커밋이 응답 시간의 절반을 넘었다. 이 중 87건의 MySQL 커밋 문장을 확인했고, 그 문장 시간 합계의 38.25%는 그룹 커밋 완료 대기로 집계됐다.

상세 추적을 끈 후속 실험에서 [캠페인 HTTP 동시 요청 4개와 6개](#캠페인-http-동시-요청-4개와-6개-비교)를 비교했다.

### 발송 정합성과 테스트

| 상세 추적 | 캠페인 고유 수락 | 예열·실시간 포함 영수증 일치 | 추가 시도 / 기존 영수증 반환 | 누락 / 중복 저장 | Kafka 최종 지연 / DLQ |
| --- | ---: | ---: | ---: | ---: | ---: |
| 끔 | 100,000 | 103,280 | 0 / 0 | 0 / 0 | 0 / 0 |
| 켬 | 100,000 | 104,034 | 39 / 39 | 0 / 0 | 0 / 0 |

캠페인 20만 건을 고유 수락했고 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 207,314쌍을 확인했다. 두 회차에서 요청·재시도·DLQ 토픽의 19개 파티션을 각각 대조했다. 추적을 켠 회차의 타임아웃 후 39회 추가 호출에는 기존 영수증이 반환됐다. 부하 JUnit 2개, JDBC 쓰기 상한·롤백 검증 3개, Python 테스트 116개가 새로 통과했다. 기본 Gradle 테스트는 기존 57개 클래스의 473건을 재사용했다. 실험용 Docker 컨테이너·네트워크·볼륨의 잔여는 각각 0개였다.

### 재현

직전 쓰기 동시성 실험의 런타임을 복사한다. Mock의 체크포인트 대기 제한만 별도 옵션으로 받아, 추적을 켜고 끈 두 회차에 같은 제한을 적용한다. 이전 런타임에서 변경된 바이너리는 Mock 체크포인트를 기다리는 테스트 클래스 하나다.

```bash
base=build/reports/s9-local-campaign-write-limit-100k-20261208/runtime
prior=build/reports/s9-local-campaign-write-limit-reverse-100k-20261208/01-limit-1
mock=build/reports/s9-local-campaign-commit-file-overlap-100k-20261208/src/IsolatedCampaignMock.java
out=build/reports/s9-local-campaign-trace-overhead-rerun
source_path="$out/overlay/scripts/experiments"
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
ref=docs/experiments/s9-local-campaign-write-limit-reverse-100k-2026-12-08.json

mkdir -p "$source_path"
cp -R "$base" "$out/runtime"
cp "$mock" "$source_path/"
git apply --directory="$out/overlay" docs/experiments/s9-scheduled-campaign-mock-checkpoint-timeout.patch
javac --release 21 -parameters -proc:none -cp "$base/classes:$base/lib/*" \
  -d "$out/runtime/classes" "$source_path/IsolatedCampaignMock.java"

run_trace() {
  name="$1"
  shift
  python3 -B scripts/run_shared_cpu_comparison.py "$out/runtime" "$out/$name" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --campaign-write-limit 1 \
    --schedule-lead-seconds 240 --extended-timeouts "$@"
}
run_trace 01-tracing-off &&
  run_trace 02-tracing-on --commit-file-overlap --commit-session-waits &&
  python3 -B -m scripts.experiments.compare_campaign_trace_overhead "$out" "$out/runtime" \
    "$prior" "$base" "$ref" "$out/verified.json"
```

## 캠페인 HTTP 동시 요청 4개와 6개 비교

2026-12-08에 로컬 Docker에서 같은 합성 캠페인을 각 10만 건씩 준비한 뒤 동시 요청 상한 4개→6개 순서로 발송했다. `campaign-flexible`, Kafka 요청 4파티션·4컨슈머(워커 JVM 2개 × 각 2컨슈머), CPU 4개 공유, MySQL CPU 상한 2개, Mock 384MiB, JVM당 동시 DB 쓰기 1개, 캠페인 허가 초당 1,000건을 고정했다. 허가 전 확인·선점·결과 커밋은 각각 최대 5건이며 MySQL 상세 커밋 추적을 껐다. 예약 전에는 워커별 예열 합계 2,400건과 실시간 API 기준 요청 50건을 완료했다. 수락 시간은 예약 시각부터 고유 대상의 HTTP 202 응답 완료까지다. 실시간 API p95는 캠페인 발송 중 요청을 정렬해 95번째 백분위 순위의 응답 시간으로 집계했다. [상세 추적을 끈 기준 회차](#mysql-상세-추적을-끈-10만-건과-켠-10만-건-비교) · [측정 자료](experiments/s9-local-campaign-http-concurrency-100k-2026-12-08.json)

두 회차는 같은 실험용 바이너리를 사용했다. 워커 JVM마다 HTTP 스레드 풀 2개 또는 3개를 두 컨슈머가 공유하며 대기열은 JVM당 10건으로 제한한다. DB 선점이 끝난 작업만 큐에 넣고, HTTP 호출을 시작하기 직전에 리스너 처리 기한과 선점 유효 시간을 확인한다. 리스너는 제출한 응답을 모두 회수하고 성공 결과나 재시도를 저장한 뒤 반환한다. Mock은 자체 단조 시계로 캠페인 요청의 진입·처리 완료가 겹친 최대 개수를 계산한다. 예열과 실시간 요청은 이 동시성 집계에서 제외한다. [Java 21 스레드 풀](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/concurrent/ThreadPoolExecutor.html) · [Spring Kafka 3.3.16 오프셋 커밋](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/message-listener-container.html#committing-offsets)

### 예약 후 수락과 실시간 API

| HTTP 상한 합계 | 첫 수락 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 (표본) | 120초 / 50ms |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 4개 | 0.214초 | 150.045초 | 159.826초 | 625.68건 | 21.31ms (754건) | 초과 / 충족 |
| 6개 | 0.330초 | 329.838초 | 353.175초 | 283.15건 | 169.83ms (1,477건) | 초과 / 초과 |

동시 요청 상한 6개 회차에서 마지막 수락이 193.348초, 실시간 API p95가 148.52ms 길었다. 예약 후 처음 120초에 시작한 실시간 요청으로 범위를 맞춰도 p95는 22.56ms(564건)와 101.91ms(518건)였다. 4개 회차에서 120초까지 39.826초를 더 줄여야 한다. 10만 건을 120초에 수락하려면 초당 평균 833.33건이 필요하며, 4개 회차 평균은 초당 625.68건이다. 순서를 고정해 회차당 한 번 관측했으므로 차이에 로컬 호스트와 저장소의 회차별 변동이 포함될 수 있다.

### HTTP 동시성과 워커·저장소 대기

| HTTP 상한 합계 | JVM당 실제 HTTP 최대 | 캠페인 서블릿 최대 | 평균 호출 동시성 추정 | 워커 선점 평균 | 워커 HTTP 호출 평균 | 워커 결과 저장 평균 | MySQL / Mock I/O 대기 비율 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4개 | 2개 / 2개 | 4개 | 3.70개 | 5.42ms | 5.91ms | 5.18ms | 10.87% / 6.43% |
| 6개 | 3개 / 3개 | 12개 | 5.52개 | 9.07ms | 19.47ms | 12.36ms | 18.88% / 10.67% |

JVM별 호출 최대값은 워커가 전송을 시작할 때 집계했다. 워커 호출 시간 합계를 마지막 수락까지의 시간으로 나눈 값을 평균 동시성의 추정치로 사용했다. Mock의 캠페인 서블릿 최대값은 서버 필터 안에서 처리 시간이 겹친 요청 수이며 클라이언트가 타임아웃을 보고한 뒤 남은 서버 처리도 포함할 수 있다. Mock 엔드포인트가 영수증 저장 뒤 별도로 세는 활성 처리 최대값은 4개와 5개였고 Mock 429 및 `MOCK_BUSY`는 두 회차 모두 0건이었다.

회차별 워커 JVM당 실제 동시 DB 쓰기 최대값은 모두 1개였다. 100,000건 처리 동안 MySQL과 Mock 두 컨테이너에서 일부 작업이 I/O를 기다린 시간 비율(PSI `some`)이 높았고, 선점·HTTP·결과 저장 시간이 함께 길었다. 6개까지 늘린 회차의 저하를 하나의 병목으로 돌리기에는 측정 반복이 필요하다. [6개→4개 역순 반복](#캠페인-http-동시-요청-6개와-4개-역순-비교)에서 MySQL·Mock 저장소 대기와 실시간 API 지연을 같은 기준으로 대조했다.

### 정합성과 검증

| HTTP 상한 합계 | 캠페인 고유 수락 | 예열·실시간 포함 DB·H2 영수증 일치 | 타임아웃 재시도 캠페인 / 실시간 | 기존 영수증 반환 | 캠페인 누락 / 추가 수락 | Kafka 최종 지연 / DLQ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4개 | 100,000 | 103,204 | 0 / 0 | 0 | 0 / 0 | 0 / 0 |
| 6개 | 100,000 | 103,927 | 83 / 6 | 89 | 0 / 0 | 0 / 0 |

두 회차에서 MySQL 발송 결과와 H2 영수증 총 207,131쌍, 각 회차의 요청·재시도·DLQ 토픽 19개 파티션의 최종 오프셋을 대조했다. 6개 회차에서 `HTTP_UNKNOWN_TIMEOUT` 뒤 재시도한 89건은 기존 영수증을 반환했다. 부하 JUnit 2개와 Java 정합성 검증 5개가 새로 통과했다. Java 검증에는 앞선 호출이 아직 끝나지 않았을 때 리스너가 기다리는 조건, 재시도 저장 실패가 리스너 밖으로 전달되는 조건, 다른 호출의 결과도 계속 처리하는 조건이 포함된다. Python 테스트 118개가 새로 통과했고 `./gradlew --offline --console=plain test`는 기존 57개 클래스 473건의 결과를 재사용했다. 종료 뒤 실험용 Docker 컨테이너·네트워크·볼륨은 각각 0개였다.

### 재현

상세 추적을 끈 10만 건 회차의 런타임, 직전 단계에서 보관한 워커와 부하 테스트 소스, 동일한 합성 캠페인 ID를 사용한다. 새 경로에 런타임을 복사해 두 소스에 실험 패치를 적용하고, 캠페인 HTTP 호출 및 Mock 계측 클래스를 함께 컴파일한다. 비교기는 직전 기준의 JAR·리소스 및 실행 옵션, 이번 두 회차의 바이너리·수락·영수증 증거를 대조한다.

```bash
base=build/reports/s9-local-campaign-trace-overhead-100k-20261208
worker=build/reports/s9-local-campaign-precheck-20261205/patch-proof/src/main/java/dev/jinhyeon/notificationlab/worker
pilot=build/reports/s9-local-campaign-write-limit-100k-20261208/overlay/src/test/java/dev/jinhyeon/notificationlab/campaign/batch
out=build/reports/s9-local-campaign-http-concurrency-rerun
src_worker="$out/overlay/src/main/java/dev/jinhyeon/notificationlab/worker"
src_pilot="$out/overlay/src/test/java/dev/jinhyeon/notificationlab/campaign/batch"
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
ref=docs/experiments/s9-local-campaign-trace-overhead-100k-2026-12-08.json

mkdir -p "$src_worker" "$src_pilot" "$out/checks"
cp -R "$base/runtime" "$out/runtime"
cp "$worker/NotificationWorker.java" "$src_worker/"
cp "$pilot/CampaignDeliveryPilotTest.java" "$src_pilot/"
git apply --directory="$out/overlay" docs/experiments/s9-scheduled-campaign-http-concurrency.patch
javac --release 21 -parameters -proc:none -cp "$base/runtime/classes:$base/runtime/lib/*" \
  -d "$out/runtime/classes" "$src_worker/NotificationWorker.java" "$src_pilot/CampaignDeliveryPilotTest.java" \
  scripts/experiments/CampaignHttpCalls.java scripts/experiments/CampaignMockHttpWindows.java
javac --release 21 -parameters -proc:none -cp "$out/runtime/classes:$out/runtime/lib/*" -d "$out/checks" \
  scripts/experiments/CampaignHttpCallsCheck.java scripts/experiments/CampaignMockHttpWindowsCheck.java
java -cp "$out/checks:$out/runtime/classes:$out/runtime/lib/*" org.junit.runner.JUnitCore \
  dev.jinhyeon.notificationlab.worker.CampaignHttpCallsCheck \
  dev.jinhyeon.notificationlab.campaign.batch.CampaignMockHttpWindowsCheck

run_http() {
  python3 -B scripts/run_shared_cpu_comparison.py "$out/runtime" "$out/$1" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --campaign-write-limit 1 \
    --schedule-lead-seconds 240 --extended-timeouts --campaign-http-limit "$2"
}
run_http 01-http-4 2 &&
  run_http 02-http-6 3 &&
  python3 -B -m scripts.experiments.compare_campaign_http_concurrency "$out" "$out/runtime" \
    "$base/01-tracing-off" "$base/runtime" "$ref" "$out/verified.json"
```

## 캠페인 HTTP 동시 요청 6개와 4개 역순 비교

2026-12-08에 정순 실험의 런타임과 합성 대상을 재사용해 로컬 Docker에서 6개→4개 순서로 10만 건씩 발송했다. 두 쌍 모두 `campaign-flexible`, 요청 4파티션·4컨슈머(2 JVM), 워커 JVM당 DB 쓰기 1개, Mock 384MiB, CPU 4개 공유, MySQL CPU 2개 상한, 캠페인 초당 1,000건 허가, MySQL 상세 추적 끔을 적용했다. 준비 시간 240초, 예열 2,400건, 예열 뒤 기준 API 요청 50건을 고정했다. 회차마다 새 컨테이너와 데이터 저장소를 사용했다. [정순 기록](#캠페인-http-동시-요청-4개와-6개-비교) · [역순 측정 자료](experiments/s9-local-campaign-http-concurrency-reverse-100k-2026-12-08.json)

수락 시간은 예약 이후 HTTP Mock의 고유 대상 202 처리 완료까지다. 발송 중 실시간 API p95의 공통 구간은 예약 후 첫 120초 안에 시작한 요청으로 집계했다. 실시간 부하 발생기는 응답을 받은 뒤 200ms 후에 다음 요청을 보냈으므로 회차별 전체 소요 시간과 응답 지연에 따라 표본 수가 달라진다.

### 예약 후 수락과 실시간 API

| 순서 | HTTP 상한 | 첫 수락 | 95,000번째 수락 | 마지막 수락 | 평균 수락/초 | 전체 API p95 (표본) | 첫 120초 API p95 (표본) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 4개 | 0.214초 | 150.045초 | 159.826초 | 625.68건 | 21.31ms (754건) | 22.56ms (564건) |
| 정순 2 | 6개 | 0.330초 | 329.838초 | 353.175초 | 283.15건 | 169.83ms (1,477건) | 101.91ms (518건) |
| 역순 1 | 6개 | 0.812초 | 271.453초 | 288.551초 | 346.56건 | 61.72ms (1,275건) | 37.33ms (554건) |
| 역순 2 | 4개 | 0.175초 | 215.696초 | 231.415초 | 432.12건 | 30.26ms (1,038건) | 15.58ms (569건) |

4개 조건은 정순에서 193.348초, 역순에서 57.136초 더 빨랐다. 전체 실시간 API p95는 각각 148.52ms, 31.45ms 낮았고, 처음 120초로 비교해도 두 순서 모두 더 낮았다. 4개 조건에서 전체 p95 50ms를 두 번 충족했고, 6개 조건은 두 번 모두 넘겼다. 마지막 수락 120초와 두 목표 동시 충족은 각각 0/4회다. 가장 빠른 159.826초도 목표보다 39.826초 길다. 10만 건 120초와 100만 건 20분에 필요한 평균은 모두 833.33건/초이며, 네 회차 최고는 625.68건/초였다.

### 워커와 저장소 관측

| 순서·상한 | 워커 선점 평균 | 워커 HTTP 평균 | 워커 결과 저장 평균 | MySQL / Mock I/O 대기 비율 |
| --- | ---: | ---: | ---: | ---: |
| 정순·4개 | 5.42ms | 5.91ms | 5.18ms | 10.87% / 6.43% |
| 정순·6개 | 9.07ms | 19.47ms | 12.36ms | 18.88% / 10.67% |
| 역순·6개 | 7.35ms | 16.10ms | 8.78ms | 16.51% / 10.55% |
| 역순·4개 | 6.03ms | 8.91ms | 7.01ms | 16.34% / 10.63% |

두 순서에서 각 워커 JVM의 HTTP 호출 최대는 설정한 2개와 3개에 도달했고 DB 쓰기 최대는 1개였다. 역순에서 평균 HTTP 동시성 추정치는 6개 조건 5.58개, 4개 조건 3.85개였다. 캠페인 서블릿에서 겹쳐 처리한 최대는 11개와 8개였고 Mock 엔드포인트의 별도 활성 카운터 최대는 5개와 4개였다. 서블릿 수에는 클라이언트 타임아웃 뒤 서버에 남은 처리도 포함될 수 있다. Mock의 요청 제한(429)과 `MOCK_BUSY`는 두 회차 모두 0건이었다.

역순에서는 MySQL·Mock의 I/O 대기 비율 차이가 작았지만, 6개 조건의 평균 HTTP 호출이 7.19ms 길었다. 이 비율은 각 컨테이너에서 하나 이상의 작업이 I/O 때문에 멈춘 시간 비중(PSI `some`)이다. 같은 4개 상한에서도 정순 159.826초, 역순 231.415초로 71.589초 차이가 났고 두 저장소의 I/O 대기 비율이 함께 상승했다. 관측은 조건당 두 번이므로 4개를 실험 기준으로 유지하고, 회차별 지연에 어떤 쓰기 구간이 영향을 주는지 계속 대조한다. [Linux PSI 문서](https://docs.kernel.org/accounting/psi.html)

### 정합성과 테스트

| 역순 HTTP 상한 | 캠페인 고유 수락 | 예열·실시간 포함 DB·H2 영수증 일치 | 타임아웃 재시도 캠페인 / 실시간 | 기존 영수증 반환 | 누락 / 추가 수락 | Kafka 최종 지연 / DLQ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 6개 | 100,000 | 103,725 | 38 / 1 | 39 | 0 / 0 | 0 / 0 |
| 4개 | 100,000 | 103,488 | 14 / 1 | 15 | 0 / 0 | 0 / 0 |

역순 두 회차에서 MySQL 발송 기록과 H2 영수증 207,213쌍, Outbox와 Kafka 이벤트 4,515건, 회차별 19개 파티션의 최종 오프셋을 대조했다. 재시도 54건은 기존 영수증을 반환했다. 부하 JUnit 2개, Java 정합성 검증 5개, Python 테스트 118개가 새로 통과했다. 정순 데이터를 원본에서 다시 집계해 이전 JSON과 바이트 단위로 일치하는 것을 확인했다. `./gradlew --offline --console=plain test`는 기존 57개 클래스 473건의 결과를 재사용했다. 실험용 Docker 컨테이너·네트워크·볼륨 잔여는 각각 0개였다.

### 재현

정순에서 사용한 런타임과 합성 캠페인 ID를 재사용하고 새 출력 경로에서 시작한다. 각 회차가 새 Docker 컨테이너와 데이터 저장소를 사용한다. 비교기는 이미지 ID, CPU·메모리, MySQL 내구성·계측 설정, 워커 실행 인자를 기존 원본과 대조한다.

```bash
forward=build/reports/s9-local-campaign-http-concurrency-100k-20261208
base=build/reports/s9-local-campaign-trace-overhead-100k-20261208
out=build/reports/s9-local-campaign-http-concurrency-reverse-rerun
campaign_id=build/reports/s9-local-campaign-receipt-reverse-100k-20261207/synthetic-id.txt
ref=docs/experiments/s9-local-campaign-trace-overhead-100k-2026-12-08.json
forward_report=docs/experiments/s9-local-campaign-http-concurrency-100k-2026-12-08.json

run_http() {
  python3 -B scripts/run_shared_cpu_comparison.py "$forward/runtime" "$out/$1" "$campaign_id" \
    --compare unforced-retry --request-partitions 4 --guarded-result-update false --http-cpu-window \
    --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
    --campaign-precheck-batch true --precheck-100k --campaign-write-limit 1 \
    --schedule-lead-seconds 240 --extended-timeouts --campaign-http-limit "$2"
}
run_http 01-http-6 3 && run_http 02-http-4 2 &&
  python3 -B -m scripts.experiments.compare_campaign_http_concurrency "$out" "$forward/runtime" \
    "$base/01-tracing-off" "$base/runtime" "$ref" "$out/verified.json" --reverse-of "$forward_report"
```

## 서울 EC2 공유 EBS와 H2 전용 EBS 10만 건 비교

2026-12-09 KST에 서울 `m7i-flex.large` 한 대(2 vCPU, Linux x86_64)에서 공유 EBS → H2 전용 EBS 순서로 한 번씩 시행했다. Kafka 캠페인 요청 4파티션, 워커 JVM 두 개에 각각 컨슈머 두 개와 동시 HTTP 호출 상한 두 개, DB 쓰기 상한 한 개를 적용했다. `campaign-flexible`, 순번 균등 파티션 배정, 캠페인 허가 1,000건/초, Mock 384MiB, MySQL 상세 추적 끔과 동일 런타임을 사용했다. 240초의 예약 준비 시간 동안 합성 대상 10만 건을 저장하고 예열 2,400건과 실시간 기준 요청 50건을 마쳤다. 캠페인 발송 시간은 예약 시각부터 고유 Mock 수락까지다. 실시간 API p95는 발송 중 동시 요청의 클라이언트 지연으로 계산했다.

공유 회차의 MySQL과 H2는 동일한 20GiB gp3 루트 볼륨을 사용했다. 전용 회차에서 H2 영수증만 별도 암호화 10GiB gp3로 옮겼다. 두 볼륨은 각각 3,000 IOPS와 125 MiB/s로 구성했고 두 H2 경로 모두 ext4 위의 Docker bind mount를 사용했다. 컨테이너의 마운트 장치 번호와 호스트의 NVMe 볼륨 일련번호를 대조했다. 루트 볼륨의 지표에는 같은 장치에 쓰는 Kafka와 운영체제 작업도 포함된다. [EC2의 EBS 성능 범위](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html#m7i)

호스트에서 각 장치의 Linux `/sys/block/*/stat`을 초당 한 번 읽고 발송 구간을 양쪽에서 감싼 표본을 선택했다. 평균 쓰기 대기는 누적 쓰기 시간 증가분을 완료 쓰기 수 증가분으로 나눴다. 공유 420개, 전용 416개 표본을 사용했다. [Linux 블록 I/O 통계](https://docs.kernel.org/admin-guide/iostats.html)

### 발송과 실시간 API

| EBS 배치 | 첫 수락 | 95% 수락 | 마지막 수락 | 수락/초 | 실시간 API p95와 표본 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 루트 공유 | 0.140초 | 397.887초 | 418.096초 | 239.18 | 27.04ms · 1,937건 |
| H2 전용 | 0.137초 | 393.099초 | 414.441초 | 241.29 | 26.91ms · 1,923건 |

두 회차 모두 실시간 API p95 50ms를 충족했다. 마지막 수락 120초 충족은 0/2회였다. 전용의 마지막 수락이 3.655초(0.87%) 빨랐다. 같은 인스턴스를 사용했으며 정순으로 각 한 번씩 실행했으므로 순서와 회차 편차가 관측 차이에 섞일 수 있다.

### EBS 쓰기 대기

| EBS 배치 | 장치 | 완료 쓰기 | 쓰기 IOPS | 평균 쓰기 대기 | 평균 I/O 큐 깊이 |
| --- | --- | ---: | ---: | ---: | ---: |
| 공유 | 루트(MySQL·Kafka·H2 등) | 920,137 | 2,195.10 | 0.990ms | 2.270 |
| 전용 | 루트(MySQL·Kafka 등) | 615,800 | 1,483.13 | 0.994ms | 1.474 |
| 전용 | H2 전용 | 349,987 | 842.93 | 0.961ms | 0.901 |

루트 장치의 쓰기 수와 평균 큐 깊이는 줄었다. 루트 평균 쓰기 대기는 0.990→0.994ms였고, 전용 H2 장치는 0.961ms였다. 장치 평균은 파일 동기화 호출이나 MySQL 트랜잭션 한 건의 지연과 서로 다른 측정값이다.

### 정합성 및 원격 정리

두 회차에서 캠페인 100,000건씩의 성공 결과와 Mock 고유 수락을 일치시켰다. 예열·실시간까지 포함한 MySQL 성공 시도와 H2 영수증이 104,387쌍·104,373쌍 일치했다. 유실, 중복 수락, 추가 발송 시도, 멱등 재응답은 각각 0건이다. 회차별 Kafka 19개 파티션의 대조를 통과했으며 미처리와 DLQ도 0건이다. EC2에서 두 회차의 JUnit 및 이벤트 대조를 완료했다. [측정 자료](experiments/s9-seoul-campaign-ebs-100k-2026-12-09.json)

EC2가 출력한 집계 결과를 SSH로 확인한 뒤 원시 묶음도 EC2에서 만들고 체크섬을 확인했다. 다운로드 연결이 끊겨 원시 묶음과 임시 작업 폴더는 기존 EC2 루트에 남았다. 로컬에는 확인한 집계와 원격 체크섬을 기록했다.

임시 SSH 인바운드 두 규칙을 제거했고 최초 규칙 두 개만 남았다. 임시 gp3 분리·삭제 후 루트 볼륨만 연결된 상태를 확인했다. EC2 상태는 `stopped`이며 인스턴스 내부 종료로 기록됐다. 2222번 리스너는 이번 부팅에서 시작한 임시 systemd 서비스였다.

CloudTrail의 시작은 03:31:33 KST이고 예정된 게스트 종료는 05:26:32 KST였다. CloudWatch 1분 상태 지표가 06:24 KST까지 남아 시작부터 마지막 표본까지 2시간 52분 27초였다. 승인한 2시간을 초과했다. 정확한 중지 시각, 자동 종료 지연 원인, 실제 청구액은 미확인이다.

## 로컬 최신 캠페인 구성의 공유 CPU 2개와 4개 비교

2026-12-09 KST에 Mac Docker Desktop의 같은 ARM64 Linux VM에서 공유 CPU를 2개→4개→4개→2개로 바꿨다. `--cpuset-cpus`를 `0-1` 또는 `0-3`으로 적용하고 컨테이너와 JVM의 실효 CPU를 대조했다. Docker VM에는 논리 CPU 10개가 있었다. MySQL CPU 상한 2코어, Kafka·Redis 각각 1코어, JVM이 인식하는 논리 CPU 4개를 고정했다. [Docker CPU 제약](https://docs.docker.com/engine/containers/resource_constraints/)

서울 EBS 비교와 SHA-256이 같은 Java 21 런타임을 사용했다. `campaign-flexible`, Kafka 요청 4파티션·순번 균등 배정, 두 워커 JVM에 각각 컨슈머 2개, 캠페인 허가 1,000건/초, JVM당 HTTP 호출 상한 2개와 DB 쓰기 상한 1개를 적용했다. 허가 전 DB 확인과 성공 결과 저장은 최대 5건 묶음으로 실행했고 MySQL 상세 추적은 껐다. HTTP Mock은 384MiB에서 1ms 정상 응답 지연과 파일 기반 H2 영수증을 사용했다. 회차마다 같은 Docker VM의 ext4에 새 MySQL 볼륨과 H2 볼륨을 만들었고 두 저장 경로의 Linux 장치 번호가 일치했다.

같은 합성 대상 10,000건을 예약 전에 준비하고 별도 2,400건(컨슈머당 600건)으로 예열했다. 실시간 기준 요청 50건을 마친 후 캠페인 예약 시각부터 첫 수락, 9,500번째 수락, 마지막 고유 Mock 수락을 측정했다. 실시간 API 요청은 직전 응답 후 200ms 쉬고 다음 요청을 보냈다. p95에는 발송 중 요청을 포함했다. CPU 대기는 역할별 cgroup에 실행 가능한 태스크가 하나 이상 CPU를 기다린 시간의 비율이다. MySQL JDBC 커밋 시간은 선점 및 결과 저장 작업 전체와 별도로 집계했다. [Linux PSI 지표](https://docs.kernel.org/accounting/psi.html)

회차별 실행은 `scripts/run_shared_cpu_comparison.py`의 `--compare unforced-retry`를 사용했다. 동일한 `runtime`과 합성 캠페인 UUID 파일을 준비하고 CPU 목록 및 출력 디렉터리만 바꿨다.

```sh
python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$run_dir" "$synthetic_id_file" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
  --campaign-precheck-batch true --campaign-write-limit 1 --campaign-http-limit 2 \
  --schedule-lead-seconds 130 --extended-timeouts --receipt-storage volume --campaign-cpus "$cpu_list"
```

각 회차의 원시 보고서·워커 트레이스·정합성 체크포인트는 로컬 `build/reports/s9-local-campaign-shared-cpu-10k-20261209` 아래에 보관했다.

### 캠페인 수락과 실시간 API

| 순서 | 공유 CPU | 첫 수락 | 95% 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 | 두 기준 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 2 | 0.335초 | 32.785초 | 33.714초 | 296.61건 | 163.94ms (132건) | 미달 |
| 2 | 4 | 0.292초 | 27.587초 | 28.272초 | 353.71건 | 68.32ms (121건) | 미달 |
| 3 | 4 | 0.522초 | 35.655초 | 37.593초 | 266.01건 | 84.58ms (159건) | 미달 |
| 4 | 2 | 0.730초 | 45.837초 | 49.538초 | 201.86건 | 111.26ms (202건) | 미달 |

4 CPU의 마지막 수락은 정순에서 5.442초 빨랐다. 역순에서는 11.946초 빨랐다. 두 회차씩 발송 시간을 합산한 평균 수락 속도는 240.23→303.65건/초였다. 조건별 실시간 표본을 합친 p95는 158.89→68.32ms였다. 마지막 수락 12초는 0/4회, 실시간 API p95 50ms는 0/4회, 두 기준은 0/4회 충족했다.

### 역할별 CPU 대기와 Worker 단계별 시간

| 공유 CPU | 앱 CPU 대기 | 워커 A / B CPU 대기 | MySQL CPU 대기 | Mock CPU 대기 | HTTP 왕복 | MySQL 선점 | MySQL 결과 저장 | JDBC 선점 / 결과 커밋 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 16.43% | 18.38% / 18.74% | 25.91% | 26.70% | 13.87ms | 13.94ms | 16.23ms | 5.95ms / 6.40ms |
| 4 | 5.31% | 5.93% / 6.28% | 13.03% | 7.98% | 11.22ms | 12.89ms | 13.32ms | 5.49ms / 5.13ms |

CPU 대기는 두 회차의 표본 구간 길이로 가중했다. Worker 단계와 JDBC 커밋은 각각 호출 수로 가중한 평균이다.

4 CPU 두 회차의 마지막 수락 차이는 9.320초였다. 앱 CPU 대기는 5.47→5.19%였고 Worker HTTP 왕복은 9.14→13.30ms, Mock H2 영수증 잠금 대기는 3.89→7.07ms, MySQL JDBC 결과 커밋은 4.09→6.18ms였다. 같은 CPU 배정에서도 Mock 잠금과 DB 저장 지연이 함께 달라졌다.

### 정합성과 실험 종료

캠페인 40,000건의 고유 수락과 DB 완료를 대조했다. 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 50,414쌍, Outbox와 Kafka 이벤트 1,311건이 일치했다. 유실·중복 수락과 최종 Kafka 지연·DLQ는 0건이었다. 마지막 2 CPU 회차에서 캠페인 HTTP 타임아웃 후 추가 호출 1회가 기존 영수증을 반환했다. 멱등 재응답은 1회, Kafka 반복 이벤트는 0건이었다. 각 회차의 Kafka 19개 파티션을 대조했다. 부하 JUnit 4개와 정합성 검사 4회, Python 테스트 126개를 새로 완료했다. Gradle 기본 테스트는 UP-TO-DATE였고 실험 자원은 정리됐다. [측정 자료](experiments/s9-local-campaign-shared-cpu-10k-2026-12-09.json)

## 예약 캠페인의 대상 사전 로딩 비교

듀오링고의 공개 사례는 대상 목록을 미리 준비하고 발송 워커가 시작 신호 전에 데이터를 읽는 방식이었다. Notification-Lab에서는 Spring Batch가 이미 저장하는 청크 소속과 대상·발송 작업 ID를 사전 로딩한다. 수신 내용과 토큰, 발송 상태는 캐시에 보관하지 않는다. [듀오링고 엔지니어 공개 발표](https://www.infoq.com/presentations/duolingo-high-scale-notification/)

`app.worker.campaign-preload-enabled=true`인 캠페인 워커는 2초마다 3분 이내에 시작할 준비 완료 캠페인을 찾는다. 워커당 캠페인 2개, 캠페인당 앞 2만 대상까지 보관한다. 캐시에서 찾으면 이 워커 JVM은 해당 청크를 한 번 사용한다. 새로 온 워커, 캐시 만료, 준비 지연과 캐시 범위 밖 청크는 기존 DB 조회를 사용한다. 처리 가능 상태와 세대 및 소유권을 기존 선점 트랜잭션에서 확인하고 기존 성공 기록·재시도·Kafka 커밋 흐름으로 완료한다.

### 검증 조건

로컬 Docker Desktop의 같은 ARM64 Linux VM에서 4 CPU, Kafka 캠페인 4파티션·4컨슈머, HTTP 동시 요청 합계 4, 워커 JVM당 DB 쓰기 상한 1, 캠페인 허가 1,000건/초, Mock 384MiB와 MySQL·H2 공통 VM 디스크로 고정했다. 같은 합성 대상 1만 건을 예약 전 준비하고, 동일 런타임과 컨테이너 이미지에서 사전 로딩 옵션만 바꿨다. H2 영수증을 기록한 고유 Mock 수락 시각과 발송 중 실시간 API p95를 비교했다. 예약 전 준비와 발송 중의 청크 조회 횟수는 워커 지표의 전후 차이로 집계했다.

비교에는 이전 CPU 실험 런타임을 사용했다. 직전 HTTP 동시성 실험에 사용한 Worker·부하 테스트 소스를 다시 컴파일해 기존 아카이브의 8개 클래스와 바이트 단위로 일치함을 확인한 뒤, 사전 로딩 코드·마이그레이션·실험 계측을 두 회차 모두에 적용했다. 계측에는 [워커 지표 추가 패치](experiments/s9-scheduled-campaign-target-preload-observation.patch)를 사용했다.

두 회차는 같은 인자로 실행했고 사전 로딩 회차만 `--campaign-preload`를 추가했다.

```sh
python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$output" "$synthetic_id_file" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
  --campaign-precheck-batch true --campaign-write-limit 1 --campaign-http-limit 2 \
  --schedule-lead-seconds 130 --extended-timeouts --receipt-storage volume --campaign-cpus 0-3
```

### 조회 수와 수락 시각

| 대상 경로 | 발송 중 DB 조회 | 캐시 적중 | 95% 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 기존 DB 조회 | 100회 | 0회 | 19.469초 | 20.260초 | 493.58건 | 25.36ms (93건) |
| 사전 로딩 | 0회 | 100회 | 23.394초 | 24.101초 | 414.93건 | 41.26ms (105건) |

사전 로딩 자체는 예열 직후 스냅샷까지 14회, 이후 예약 대기와 발송·대조를 포함해 132회의 DB 조회를 발생시켰다. 같은 100청크를 두 워커가 모두 적재해 합계 200청크였다. 발송 경로의 청크 대상 조회는 100→0회였다. 마지막 수락은 사전 로딩 회차가 3.841초 길었다. 실시간 API p95는 두 회차 모두 50ms를 충족했고 1만 건 12초 충족은 0/2회였다. 각 조건을 한 번씩 실행해 관측 차이에 회차별 편차가 포함될 수 있다.

### 유실·중복과 워커 교체

두 회차에서 캠페인 20,000건이 고유 수락됐다. 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증은 25,098쌍이 일치했다. 유실·중복 수락과 최종 Kafka 미처리·DLQ는 0건이었고 기존 영수증 재응답은 0회였다. 회차별 Kafka 19개 파티션을 대조했고 실험용 컨테이너·네트워크·볼륨을 정리했다.

워커의 첫 완료를 DB에 커밋한 직후, Kafka 오프셋 확정 전에 프로세스를 강제 종료했다. 재시작한 워커는 기존 DB 조회 경로로 같은 레코드를 이어받았다. 최초 발송 기록은 보존됐고 남은 4건이 수락됐다. 총 Mock 요청과 고유 수락은 5건씩, 누락·중복 요청은 0건, 최종 커밋 오프셋은 1이었다. 장애 실험은 MySQL·Kafka·Redis와 별도 H2 파일을 사용하는 HTTP Mock에서 실행했다.

부하 JUnit 2개와 이벤트 대조 2회, 정합성 회귀와 Python 테스트 126개를 새로 실행했다. [측정 자료](experiments/s9-local-campaign-target-preload-10k-2026-12-09.json)

## 예약 캠페인 사전 로딩 역순 비교

같은 로컬 Docker ARM64 런타임과 이미지, 합성 대상, 4 CPU, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 워커 JVM당 DB 쓰기 상한 1개, Mock 384MiB, MySQL·H2 공통 VM 디스크를 고정했다. 예열 2,400건과 예약 리드 타임 130초를 유지했다. 이전 명령의 인자는 그대로 두고 사전 로딩 옵션을 켠 회차부터 1만 건씩 순차 실행했다. 수락 시간은 예약 시각부터 H2에 기록된 Mock 고유 수락까지이며, 실시간 API p95는 발송과 겹친 요청의 클라이언트 표본이다.

| 회차 | 대상 경로 | 발송 중 청크 대상 DB 조회 | 캐시 적중 | 95% 수락 | 마지막 수락 | 평균 수락/초 | 실시간 API p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 기존 DB 조회 | 100회 | 0회 | 19.469초 | 20.260초 | 493.58건 | 25.36ms (93건) |
| 정순 2 | 사전 로딩 | 0회 | 100회 | 23.394초 | 24.101초 | 414.93건 | 41.26ms (105건) |
| 역순 1 | 사전 로딩 | 0회 | 100회 | 36.544초 | 38.243초 | 261.48건 | 75.95ms (158건) |
| 역순 2 | 기존 DB 조회 | 100회 | 0회 | 73.262초 | 75.872초 | 131.80건 | 252.65ms (254건) |

사전 로딩의 마지막 수락은 정순에서 3.841초 느렸고 역순에서 37.628초 빨랐다. 기존 DB 조회의 청크 대상 조회는 두 회차 모두 100회였고 마지막 수락은 역순에서 55.612초 늘었다. 네 회차 중 마지막 수락 12초 충족은 0회, 실시간 API p95 50ms 충족은 정순 2회였다. 청크 대상 조회 감소는 두 순서 모두에서 재현됐다. 각 순서에서 조건당 한 번씩 측정해 일관된 수락 시간 개선 여부는 미확인이다.

### 사전 로딩 조회 146회의 구성

`CampaignTargetPreloader`의 단일 조회 카운터는 예약 캠페인을 찾는 쿼리와 대상 목록을 읽는 쿼리에서 각각 증가한다. 워커는 2초 간격으로 180초 안에 시작할 준비 완료 캠페인을 확인한다. 워커당 캐시 한도는 캠페인 2개다. 실험에서는 1개만 적재해 탐색이 계속됐고 반환 행이 없는 실행도 카운터에 포함됐다. 각 워커는 해당 캠페인의 대상 목록을 한 번 읽어 100청크씩 적재했다. 이후 적재된 청크 수와 적재 실패는 늘지 않았다. 이 워커별 카운터와 SQL 경로를 대조해 조회를 구분했다.

| 사전 로딩 회차 | 예약 캠페인 탐색 | 대상 목록 적재 | 사전 로딩 전체 조회 | 예열 직후까지 / 그 이후 |
| --- | ---: | ---: | ---: | ---: |
| 정순 | 144회 | 2회 | 146회 | 14회 / 132회 |
| 역순 | 156회 | 2회 | 158회 | 16회 / 142회 |

예열 직후부터 최종 대조까지의 집계에는 기준 API 요청, 예약 대기, 발송, 대조가 포함된다. 발송 중 청크 대상 DB 조회와 사전 로딩 조회는 별도 지표다. 작업 선점과 결과 저장은 두 방식에서 모두 MySQL을 사용했다.

### 유실·중복과 재시도

역순 두 회차에서 캠페인별 10,000건을 고유 수락했다. 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 25,312쌍이 일치했다. 기존 DB 조회 회차는 응답 타임아웃 후 측정 캠페인 4건과 예열 2건을 재시도했고 여섯 호출 모두 기존 영수증을 반환했다. 두 회차의 캠페인 유실·중복 수락, 최종 Kafka 지연·DLQ는 0건이다. 회차별 Kafka 19개 파티션의 끝과 커밋 오프셋을 대조했다.

부하 JUnit 2개와 이벤트 대조 2회, Python 테스트 126개를 새로 실행해 통과했다. 정순 자료를 다시 생성해 기존 기록과 일치함을 확인했다. 실험용 Docker 컨테이너·네트워크·볼륨의 잔여는 각각 0개였다. 기본 Gradle 전체 검증은 이번 회차 미실행으로 기록했다. [정순 측정 자료](experiments/s9-local-campaign-target-preload-10k-2026-12-09.json) · [역순 측정 자료](experiments/s9-local-campaign-target-preload-reverse-10k-2026-12-09.json)

## 예약 캠페인 사전 로딩 탐색 간격 비교

사전 로딩을 켠 캠페인 워커에서 `app.worker.campaign-preload-discovery-delay-ms`로 예약 탐색 간격을 설정한다. 기본값 10,000ms는 이전 탐색 종료 후 다음 탐색까지의 간격이다. 2,000ms를 지정하면 이전의 탐색 간격을 사용한다. 예약 직전에 준비가 끝나 캐시가 비어 있으면 발송 워커는 기존 DB 경로로 대상을 조회한다.

### 비교 조건과 실행

이전 역순 실험과 같은 로컬 Docker ARM64, CPU 4개, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 워커 JVM당 DB 쓰기 상한 1개, Mock 384MiB, MySQL·H2 공통 VM 디스크를 사용했다. 동일한 합성 대상과 예열 2,400건, 예약 리드 타임 130초를 유지했다. 이전 실험의 런타임에서 `CampaignTargetPreloader.class` 하나만 새 클래스 파일로 바꿨다. 두 회차는 같은 런타임에서 2,000→10,000ms 순으로 각 1만 건을 실행했다.

```sh
python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$case_output" "$synthetic_id_file" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
  --campaign-precheck-batch true --campaign-write-limit 1 --campaign-http-limit 2 \
  --schedule-lead-seconds 130 --extended-timeouts --receipt-storage volume --campaign-cpus 0-3 \
  --campaign-preload --campaign-preload-discovery-delay-ms "$delay_ms"
```

### DB 조회와 지연

| 탐색 간격 | 예약 탐색 | 대상 적재 | 사전 로딩 조회 합계 | 발송 중 청크 대상 조회 | 캐시 적중 | 첫 수락 | 95% 수락 | 마지막 수락 | 실시간 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 기존 2초 | 166회 | 2회 | 168회 | 0회 | 100회 | 0.446초 | 56.119초 | 57.642초 | 124.55ms (213건) |
| 변경 10초 | 32회 | 2회 | 34회 | 0회 | 100회 | 1.008초 | 44.100초 | 47.506초 | 131.41ms (189건) |

예약 탐색은 80.7%, 사전 로딩 조회 합계는 79.8% 줄었다. 두 워커의 시작부터 최종 정합성 대조까지 계수했다. 각 워커가 대상 목록을 한 번씩 읽어 100청크씩 적재했으므로 합계에서 적재 2회를 뺀 값이 예약 탐색 횟수다. 예열 직후부터 기준 API 요청, 예약 대기, 발송과 대조를 거치는 구간의 사전 로딩 조회는 140→26회였다. 조회 수의 범위는 사전 로딩과 청크 대상이며 선점·결과 저장 트랜잭션은 포함하지 않는다.

10초 회차의 마지막 Mock 수락은 10.136초 빨랐고 실시간 API p95는 6.86ms 높았다. 평균은 초당 173.49→210.50건이었다. 두 회차 모두 마지막 수락 12초·실시간 API p95 50ms를 넘겼다. 조건당 1회 결과이므로 시간 차이에는 회차별 편차가 포함될 수 있다.

### 유실·중복과 회귀 검증

회차마다 캠페인 10,000건이 고유 수락됐다. 예열과 실시간을 포함해 MySQL 발송 기록과 H2 영수증 25,302쌍이 일치했다. 유실·중복 수락, 추가 시도, 기존 영수증 재응답, Kafka 최종 지연과 DLQ는 두 회차 모두 0건이었다. 회차별 Kafka 19개 파티션을 대조했고 실험용 Docker 자원 잔여는 0개였다.

부하 JUnit 2개, 이벤트 대조 2회, Python 테스트 126개가 새로 통과했다. 분리한 소스에서 `./gradlew --offline --no-daemon --console=plain test`를 새로 실행해 444개가 통과했고 1개가 실패했다. 건너뛴 테스트는 0개였다. 실패한 `CampaignBatchTest.killingWorkerBeforeFiveSuccessesCommitRecoversEveryOriginalMockReceipt`에서는 교체 워커의 Flyway 초기화가 MySQL 통신 오류로 종료됐다. 같은 테스트의 변경 전·후 단독 재실행은 모두 통과했다. 10초 설정에서 사전 로딩 워커 강제 종료 후 새 워커가 DB로 대상을 조회해 5건을 중복 수락 없이 완료하는 테스트도 통과했다. [측정 자료](experiments/s9-local-campaign-preload-discovery-delay-10k-2026-12-09.json)

## 예약 캠페인 사전 로딩 탐색 간격 역순 비교

정순과 같은 로컬 Docker ARM64 런타임과 이미지, 합성 대상, CPU 4개, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 워커 JVM당 DB 쓰기 상한 1개, Mock 384MiB, MySQL·H2 공통 VM 디스크를 사용했다. 예열 2,400건과 예약 리드 타임 130초를 유지했다. [정순과 같은 실행 명령](#비교-조건과-실행)에서 `--campaign-preload-discovery-delay-ms`를 10,000→2,000ms 순으로 지정해 각각 1만 건을 발송했다. 정순과 역순의 런타임 클래스·의존성 해시 및 실행 설정이 일치했다.

### DB 조회와 지연

| 회차 | 탐색 간격 | 예약 탐색 | 대상 적재 | 사전 로딩 조회 합계 | 발송 중 청크 대상 조회 | 캐시 적중 | 마지막 Mock 수락 | 실시간 API p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 2초 | 166회 | 2회 | 168회 | 0회 | 100회 | 57.642초 | 124.55ms (213건) |
| 정순 2 | 10초 | 32회 | 2회 | 34회 | 0회 | 100회 | 47.506초 | 131.41ms (189건) |
| 역순 1 | 10초 | 28회 | 2회 | 30회 | 0회 | 100회 | 21.243초 | 35.90ms (95건) |
| 역순 2 | 2초 | 152회 | 2회 | 154회 | 0회 | 100회 | 33.322초 | 49.89ms (152건) |

역순의 두 워커를 합산하면 10초에서 예약 탐색이 81.6%, 사전 로딩 조회 합계가 80.5% 적었다. 사전 로딩 조회는 시작부터 최종 정합성 대조까지 집계했다. 각 워커가 대상 목록을 한 번씩 읽었고 청크 적중은 두 회차 모두 100회였다. 마지막 수락은 10초에서 정순 10.136초, 역순 12.079초 빨랐다. 역순의 평균 수락은 10초 초당 470.74건, 2초 초당 300.10건이었다.

실시간 API p95 차이(10초 − 2초)는 정순 +6.86ms에서 역순 −13.99ms로 바뀌었다. 같은 10초 설정도 정순 131.41ms에서 역순 35.90ms로 내려갔고, 2초도 같은 두 실행에서 124.55ms에서 49.89ms로 내려갔다. 조건당 한 번씩 실행한 두 쌍의 관측에서 탐색 간격이 p95에 미치는 방향은 확인되지 않았다. 마지막 수락 12초 기준은 0/4회, 실시간 API p95 50ms 기준은 역순 2/2회와 정순 0/2회에서 충족했다.

### 유실·중복

역순 두 회차에서 캠페인 20,000건을 고유 수락했다. 예열과 실시간을 포함한 MySQL 발송 기록과 H2 영수증 25,147쌍이 일치했다. 유실·중복 수락, 추가 시도, 기존 영수증 재응답, Kafka 최종 지연과 DLQ는 모두 0건이었다. 회차별 Kafka 19개 파티션의 끝과 커밋 오프셋을 대조했다. 정순·역순 캠페인 40,000건의 유실·중복 수락도 0건이다.

부하 JUnit 2개, 이벤트 대조 2회, Python 테스트 126개를 새로 실행해 통과했다. 정순 증거를 새 검증기로 재생성해 기존 값과 일치함을 확인했고 역순 결과는 재생성한 파일과 바이트 단위로 일치했다. 실험용 Docker 자원 잔여는 0개였다. 같은 런타임의 역순 부하와 분석 도구를 검증한 이번 회차에서 기본 Gradle 전체 검증은 미실행이다. [정순 측정 자료](experiments/s9-local-campaign-preload-discovery-delay-10k-2026-12-09.json) · [역순 측정 자료](experiments/s9-local-campaign-preload-discovery-delay-reverse-10k-2026-12-09.json)

## 예약 캠페인 10만 건의 사전 로딩 10초 검증

직전 1만 건 역순과 같은 로컬 Docker ARM64, 런타임 클래스·의존성과 이미지, 합성 대상 생성 기준, CPU 4개, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 워커 JVM당 DB 쓰기 상한 1개, Mock 384MiB, MySQL·H2 공통 VM 디스크를 사용했다. 예열 2,400건, 예약 리드 타임 130초와 사전 로딩 탐색 간격 10초를 유지했다. [이전 실행 명령](#비교-조건과-실행)에 `--precheck-100k`를 추가하고 `--campaign-preload-discovery-delay-ms 10000`을 지정해 10만 건을 한 번 실행했다.

### 수락 시간과 실시간 API

| 지표 | 실측 | 목표 | 충족 |
| --- | ---: | ---: | --- |
| 마지막 Mock 수락 | 372.981초 | 120초 이내 | 미달 |
| 발송 중 실시간 API p95 | 215.04ms (1,559건) | 50ms 이하 | 미달 |

예약부터 첫 고유 Mock 수락은 0.401초, 95,000번째는 357.293초였다. 평균 초당 268.11건을 수락했다. 마지막 수락은 120초를 252.981초 넘겼다. 실시간 API p95는 전체 동시 발송 구간의 클라이언트 요청에 대해 집계했다. 두 기준 동시 충족은 0/1회였다.

### 사전 로딩과 청크 조회

| 집계 항목 | 횟수 |
| --- | ---: |
| 예약 캠페인 탐색 | 94회 |
| 대상 목록 일괄 적재 | 2회 |
| 사전 로딩 DB 조회 합계 | 96회 |
| 발송 중 청크 대상 DB 조회 | 935회 |
| 발송 중 청크 캐시 적중 | 65회 |

사전 로딩은 캠페인당 앞 20,000대상, 즉 200청크를 미리 적재하며 예약 시각 120초 뒤에 만료된다. 두 워커가 각각 같은 200청크를 한 번 읽었다. 사전 로딩 조회는 워커 시작부터 최종 대조까지의 합계다. 측정 캠페인의 1,000청크 처리에서 워커 A는 31회 적중과 469회 DB 조회, 워커 B는 34회 적중과 466회 DB 조회를 기록했다.

### 유실·중복

캠페인 100,000건 모두 고유 수락됐고 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 104,009쌍이 일치했다. 캠페인 49건과 실시간 1건이 HTTP 응답 타임아웃 뒤 재시도했고 50건 모두 기존 영수증을 반환했다. 누락·중복 수락과 최종 Kafka 지연·DLQ는 0건이다. Kafka 19개 파티션의 끝과 커밋 오프셋을 대조했다.

부하 JUnit 1개, 이벤트 대조 1회, Python 테스트 126개를 새로 실행해 통과했다. 측정 JSON은 재생성한 자료와 바이트 단위로 일치했다. 실험용 Docker 자원 잔여는 0개다. 동일 애플리케이션 런타임을 사용한 이번 회차에서 기본 Gradle 전체 검증은 미실행이다. [측정 자료](experiments/s9-local-campaign-preload-discovery-delay-100k-2026-12-09.json)

## 예약 캠페인 10만 건의 사전 로딩 켜기와 끄기 비교

[직전 10초 설정](#예약-캠페인-10만-건의-사전-로딩-10초-검증)과 같은 합성 대상 생성 기준, 로컬 Docker ARM64 런타임과 이미지, CPU 4개, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 워커 JVM당 DB 쓰기 상한 1개, Mock 384MiB, MySQL·H2 공통 VM 디스크를 사용했다. 예열은 2,400건, 예약 리드 타임은 130초다. 같은 실행 명령에서 `--campaign-preload`와 `--campaign-preload-discovery-delay-ms 10000`을 빼고 `--precheck-100k`를 유지해 10만 건을 한 번 더 실행했다. 런타임 해시와 사전 로딩 옵션을 제거한 나머지 실행 설정이 일치했다.

### DB 조회와 지연

| 지표 | 사전 로딩 켬 · 10초 | 사전 로딩 끔 |
| --- | ---: | ---: |
| 사전 로딩 DB 조회 | 96회 (탐색 94회·적재 2회) | 0회 |
| 발송 중 청크 대상 DB 조회 | 935회 | 1,000회 |
| 위 두 조회 합계 | 1,031회 | 1,000회 |
| 발송 중 청크 캐시 적중 | 65회 | 0회 |
| 마지막 Mock 수락 | 372.981초 | 341.858초 |
| 평균 Mock 수락/초 | 268.11건 | 292.52건 |
| 발송 중 실시간 API p95 | 215.04ms (1,559건) | 216.97ms (1,438건) |
| 캠페인 유실 / 중복 수락 | 0 / 0건 | 0 / 0건 |

끈 회차의 마지막 수락은 31.122초 빨랐고, 실시간 API p95는 약 2ms 높았다. 수락 시간은 예약 시각부터, API p95는 발송 구간 전체의 클라이언트 표본으로 집계했다. 두 회차 모두 마지막 수락 120초·실시간 API p95 50ms 목표를 넘겼다. 조건당 한 번씩 실행한 순차 비교여서 회차별 편차가 시간 차이에 포함될 수 있다.

### 캐시 적중 65회 분석

사전 로딩의 범위는 앞 20,000개 대상, 즉 200청크다. 두 워커는 각각 같은 200청크를 적재했고 발송 전 적재 실패는 0건이었다. 전체 1,000청크 중 800청크는 범위 밖이었으며, 범위에 속하는 200청크 중 65개가 적중하고 135개가 DB 조회를 사용했다. 10초는 예약 캠페인 탐색 주기이며 캐시의 만료 시각은 예약 시각에서 120초 뒤다. [사전 로딩 코드](../src/main/java/dev/jinhyeon/notificationlab/worker/CampaignTargetPreloader.java#L28-L58)

예약 캠페인의 Outbox 이벤트는 같은 발행 가능 시각을 공유한다. Relay는 발행 가능 시각과 이벤트 ID 순으로 선점하므로, 대상 순번이 앞선 캐시 범위도 발행 순서 전반에 섞인다. 이전 회차에서 예약 후 118.489초와 120.613초의 DB 완료는 각각 32,570건·33,408건이었다. 같은 합성 캠페인으로 이벤트 ID 순서를 재구성하니 이 완료량에 해당하는 처음 325~334청크에는 캐시 대상이 64~66개 있었다. 실측 65회와 일치하는 범위다. 이 계산은 완료량과 발행 순서를 이용한 근사이며, 4개 컨슈머의 개별 처리 시각은 수집하지 않았다. [Outbox 생성 코드](../src/main/java/dev/jinhyeon/notificationlab/campaign/batch/CampaignTargetWriter.java#L79-L90) · [Outbox 선점 코드](../src/main/java/dev/jinhyeon/notificationlab/outbox/OutboxStore.java#L57-L64)

### 유실·중복과 검증

두 회차는 캠페인 100,000건씩 고유 수락했고 최종 Kafka 지연과 DLQ는 모두 0건이었다. 끈 회차에서 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 103,888쌍이 일치했다. 타임아웃 후 재시도는 10초 설정의 50건과 끈 회차의 43건이었다. 끈 회차의 캠페인 42건과 실시간 1건을 포함해 재시도는 모두 기존 영수증을 반환했다.

새 부하 JUnit 1개, 이벤트 대조 1회, Python 테스트 126개가 통과했다. 비교 JSON은 재생성 파일과 바이트 단위로 일치했고, 실험용 Docker 자원 잔여는 0개였다. 이번 회차는 같은 애플리케이션 런타임에서 실험과 비교 도구를 검증했으며 기본 Gradle 전체 검증은 미실행이다. [10초 측정 자료](experiments/s9-local-campaign-preload-discovery-delay-100k-2026-12-09.json) · [비교와 캐시 분석 자료](experiments/s9-local-campaign-preload-enabled-disabled-100k-2026-12-09.json)

## Outbox 발행 순서로 사전 로딩한 예약 캠페인 10만 건

준비된 예약 캠페인의 `PENDING` 청크 이벤트를 Relay 선점 기준과 같은 `available_at, event_id` 순서로 최대 200개 선택한 뒤 `campaign_target`을 결합한다. 안쪽 조회에 `LIMIT`을 적용해 대상 행을 읽기 전에 이벤트 집합을 정한다. 청크별 연속 순번과 이벤트 ID 검증을 유지하고 마지막 부분 청크도 허용한다. 캐시 보존 시간은 예약 이후 120초다. 캐시 미적중은 발송 시 기존 청크 조회와 DB 선점을 거친다. [사전 로딩 코드](../src/main/java/dev/jinhyeon/notificationlab/worker/CampaignTargetPreloader.java#L87-L127) · [MySQL 8.4 파생 테이블 문서](https://dev.mysql.com/doc/refman/8.4/en/derived-table-optimization.html)

### 비교 조건

직전 대상 순번 기반의 사전 로딩 10초 실행과 같은 로컬 Docker ARM64, 이미지, 합성 대상 생성 기준과 ID, CPU 4개, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 워커 JVM당 DB 쓰기 상한 1개, Mock 384MiB, MySQL·H2 공통 VM 디스크를 사용했다. 예열 2,400건과 예약 리드 타임 130초를 유지했다. 기존 실험 런타임에서 `CampaignTargetPreloader`를 다시 컴파일해 본체와 내부 클래스 파일만 교체하고 같은 명령으로 10만 건을 한 번 실행했다. [직전 10만 건 실행 조건](#예약-캠페인-10만-건의-사전-로딩-10초-검증)

### 캐시 적중과 DB 조회

| 지표 | 기존 대상 순번 | 변경 Outbox 발행 순서 |
| --- | ---: | ---: |
| 발송 중 청크 캐시 적중 | 65회 | 200회 |
| 발송 중 청크 대상 DB 조회 | 935회 | 831회 |
| 사전 로딩 DB 조회 | 96회 (탐색 94회·적재 2회) | 68회 (탐색 66회·적재 2회) |
| 사전 로딩·발송 중 청크 대상 DB 조회 합계 | 1,031회 | 899회 |

원본 청크는 1,000개였고 변경 회차의 청크 해석은 캐시와 DB를 합쳐 1,031회였다. 두 워커에서 Redis 허가 제한이 합계 31회 관측됐고, 제한 뒤 미완료 청크를 다시 처리하는 경로에서도 대상 조회를 수행한다. 사전 로딩 집계는 워커 시작부터 최종 대조까지여서 발송 시간에 따라 주기 탐색 횟수가 달라진다. [워커의 허가 제한 처리](../src/main/java/dev/jinhyeon/notificationlab/worker/WorkerQuota.java#L66-L76)

### 마지막 수락과 실시간 API

| 지표 | 목표 | 기존 대상 순번 | 변경 Outbox 발행 순서 | 변경 회차 판정 |
| --- | ---: | ---: | ---: | --- |
| 마지막 Mock 수락 | 120초 이내 | 372.981초 | 241.216초 | 미달 |
| 발송 중 실시간 API p95 | 50ms 이하 | 215.04ms (1,559건) | 35.27ms (1,070건) | 충족 |

변경 회차는 평균 초당 414.57건으로 마지막 수락이 131.765초 빨랐다. 마지막 수락은 120초 목표를 121.216초 초과했다. API p95는 동시 발송 구간 전체의 요청으로 집계했다. 조건별 한 번의 관측이므로 지연 차이에는 회차별 편차가 포함될 수 있다.

### 유실·중복과 검증

변경 회차의 캠페인 고유 Mock 수락은 100,000건이었다. 예열과 실시간을 포함한 MySQL 발송 기록과 H2 영수증 103,520쌍을 대조했다. HTTP 응답 타임아웃 뒤 캠페인 22건과 실시간 1건이 재시도했고 23건 모두 기존 영수증이 반환됐다. 캠페인 유실·중복 수락, Kafka 최종 지연과 DLQ는 모두 0건이었다. Kafka 19개 파티션 및 Outbox 이벤트를 대조했고 실험용 Docker 자원 잔여는 0개다.

변경 전 MySQL 테스트에서 먼저 발행될 마지막 부분 청크가 캐시에 없음을 재현했다. 변경 후 Outbox 상위 200개와 부분 청크를 검증하는 테스트, 워커 강제 종료 후 기존 DB 경로로 5건을 중복 수락 없이 처리하는 테스트가 통과했다. 부하 JUnit 1개와 이벤트 대조 1회, Python 테스트 126개도 새로 통과했다. 기본 Gradle 전체 검증은 이번 회차 미실행이다. [측정 자료](experiments/s9-local-campaign-outbox-preload-100k-2026-12-09.json)

## Outbox 사전 로딩 10만 건 역순 비교

로컬 Docker ARM64에서 Outbox 발행 순서를 먼저 실행하고, 이어 기존 대상 순번으로 각각 합성 캠페인 100,000건을 보냈다. 직전 정순과 같은 이미지와 런타임을 재사용했다. 4 CPU, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 워커 JVM당 DB 쓰기 상한 1개, Mock 384MiB, MySQL·H2 공통 VM 디스크, 예열 2,400건과 예약 리드 타임 130초를 유지했다. 두 방식 모두 청크 사전 로딩 상한 200개, 탐색 간격 10초, 예약 후 캐시 보존 시간 120초를 사용했다. 런타임 해시와 시작 순서를 대조했다. [정순 조건과 실행 근거](#outbox-발행-순서로-사전-로딩한-예약-캠페인-10만-건)

각 회차에서 해당 런타임과 새 결과 디렉터리, 같은 합성 캠페인 ID 파일을 다음 명령에 지정했다.

```bash
python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$destination" "$synthetic_id_file" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
  --campaign-precheck-batch true --campaign-write-limit 1 --schedule-lead-seconds 130 --extended-timeouts \
  --campaign-http-limit 2 --campaign-cpus 0-3 --receipt-storage volume \
  --campaign-preload --campaign-preload-discovery-delay-ms 10000 --precheck-100k
```

### 캐시 적중과 DB 조회

| 실행 순서 | 사전 로딩 방식 | 캐시 적중 | 발송 중 청크 조회 | 사전 로딩 조회 (탐색·적재) | 합계 |
| --- | --- | ---: | ---: | ---: | ---: |
| 정순 1 | 기존 대상 순번 | 65 | 935 | 96 (94·2) | 1,031 |
| 정순 2 | Outbox 발행 순서 | 200 | 831 | 68 (66·2) | 899 |
| 역순 1 | Outbox 발행 순서 | 200 | 800 | 57 (55·2) | 857 |
| 역순 2 | 기존 대상 순번 | 72 | 928 | 102 (100·2) | 1,030 |

Outbox 순서는 캐시 적중이 정순 135회·역순 128회 늘었고, 발송 중 청크 대상 조회는 각각 104회·128회 줄었다. 사전 로딩 쿼리까지 합치면 132회·173회 감소했다. 사전 로딩의 주기 탐색 횟수는 워커가 시작해서 최종 대조에 이르기까지의 길이에 영향을 받는다. 역순에서는 두 회차 모두 고유 청크 1,000개가 캐시 또는 DB에서 총 1,000회 해석됐다. 정순 Outbox에서는 청크 해석 1,031회와 Redis 허가 제한 31회가 함께 관측됐다.

### 마지막 Mock 수락과 실시간 API

| 실행 순서 | 사전 로딩 방식 | 마지막 Mock 수락 (120초 이내) | 실시간 API p95 (50ms 이하) |
| --- | --- | ---: | ---: |
| 정순 1 | 기존 대상 순번 | 372.981초 · 미달 | 215.04ms (1,559건) · 미달 |
| 정순 2 | Outbox 발행 순서 | 241.216초 · 미달 | 35.27ms (1,070건) · 충족 |
| 역순 1 | Outbox 발행 순서 | 178.468초 · 미달 | 26.04ms (828건) · 충족 |
| 역순 2 | 기존 대상 순번 | 404.367초 · 미달 | 173.91ms (1,672건) · 미달 |

Outbox 순서는 마지막 수락을 정순 131.765초·역순 225.899초 줄였고, API p95를 각각 179.77ms·147.87ms 줄였다. 시간 지표의 개선 방향은 두 순서에서 같았고 폭은 회차마다 달랐다. 역순 Outbox의 평균은 초당 560.33건이고 마지막 수락은 목표보다 58.468초 늦었다. 마지막 수락은 예약 시각부터 집계했으며, API p95는 발송과 겹친 실시간 요청에서 계산했다. 두 목표 동시 충족은 네 회차 중 0회였다.

### 유실·중복과 검증

역순 두 회차 모두 캠페인 고유 Mock 수락은 100,000건이고 유실·중복 수락은 0건이었다. 예열·실시간을 포함해 MySQL 발송 기록과 H2 영수증 207,400쌍, Outbox와 Kafka 이벤트 4,704건을 대조했다. 각 회차에서 Kafka 19개 파티션의 최종 소비 지연과 DLQ는 0건이었다. Outbox 회차의 HTTP 타임아웃 재시도는 0건이었다. 기존 순번 회차의 타임아웃 후 재시도는 캠페인 52건·실시간 4건이었고 56건 모두 기존 영수증을 반환했다.

새 부하 JUnit 2개와 이벤트 대조 2회, Python 테스트 126개가 통과했다. 원본에서 다시 만든 역순 비교 JSON이 바이트 단위로 일치했고 기존 기준 회차와 정순 비교도 재검증했다. 기존 대상 순번 자리에 Outbox 런타임을 지정하자 검증기가 결과 파일을 만들기 전에 실행을 중단했다. Docker 실험 컨테이너·네트워크·볼륨은 모두 정리됐다. 이번에는 Java 런타임을 재사용해 비교 검증기와 문서를 갱신했으며 기본 Gradle 전체 테스트는 실행하지 않았다. [정순 측정 자료](experiments/s9-local-campaign-outbox-preload-100k-2026-12-09.json) · [역순 측정 자료](experiments/s9-local-campaign-outbox-preload-reverse-100k-2026-12-09.json)

## Outbox 사전 로딩을 고정한 Mock 메모리 10만 건 교차 비교

예약 캠페인에서 Outbox 발행 순서의 사전 로딩을 고정한 채 Mock의 메모리 한도를 384→768→768→384MiB로 바꿔 합성 대상 100,000건씩 보냈다. 직전 10만 건 비교의 바이너리와 이미지, 합성 캠페인 ID를 재사용했다. Kafka 4파티션·4컨슈머, 워커 JVM 2개, HTTP 동시 요청 합계 4개와 JVM당 DB 쓰기 상한 1개를 유지했다. CPU 4개 공유, 준비 리드 타임 130초, 예열 2,400건, 사전 로딩 탐색 10초, MySQL·H2 공통 VM 디스크를 적용했다. [직전 Outbox 실험](#outbox-사전-로딩-10만-건-역순-비교)

회차마다 새 저장소와 토픽에서 실행했다. cgroup에서 Mock의 실제 RAM 한도와 두 조건의 스왑 한도 384MiB를 읽었다. Mock JVM의 `-Xmx128m` 옵션과 전체 실험 조정 프로세스 RAM 상한 768MiB는 같았다. 메모리 계측은 발송의 시작·종료 경계에서만 했다.

```bash
python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$destination" "$synthetic_id_file" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib "$mock_mib" --mock-memory-boundaries-only \
  --campaign-precheck-batch true --campaign-write-limit 1 --schedule-lead-seconds 130 --extended-timeouts \
  --campaign-http-limit 2 --campaign-cpus 0-3 --receipt-storage volume \
  --campaign-preload --campaign-preload-discovery-delay-ms 10000 --precheck-100k
```

### 마지막 수락과 실시간 API

| 회차 | Mock RAM | 마지막 Mock 수락 | 평균 수락/초 | 실시간 API p95 (표본) | 120초 / 50ms |
| --- | ---: | ---: | ---: | ---: | --- |
| 정순 1 | 384MiB | 166.478초 | 600.68건 | 22.38ms (783건) | 미달 / 충족 |
| 정순 2 | 768MiB | 380.344초 | 262.92건 | 200.93ms (1,557건) | 미달 / 미달 |
| 역순 1 | 768MiB | 400.088초 | 249.95건 | 236.94ms (1,620건) | 미달 / 미달 |
| 역순 2 | 384MiB | 498.222초 | 200.71건 | 264.97ms (1,917건) | 미달 / 미달 |

마지막 수락은 예약 시각부터 마지막 고유 Mock 수락까지다. API p95는 캠페인과 겹친 실시간 접수 요청으로 계산했다. 768MiB의 마지막 수락은 인접 대조 회차보다 정순에서 213.866초 길었고 역순에서 98.135초 짧았다. API p95 비교도 정순 +178.55ms·역순 −28.02ms로 방향이 갈렸다. 같은 384MiB 두 회차의 마지막 수락 차이는 331.744초였다. 두 목표 동시 충족은 0/4회였고, 120초에 가장 가까운 회차도 46.478초 초과했다.

### 메모리와 발송 경로의 대기

| 회차 | 상한 도달 이벤트 | 페이지 스캔 | 워커 HTTP 평균 | DB 선점 평균 | 결과 저장 평균 | Mock / MySQL I/O 대기 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 정순 1 · 384MiB | 19,251회 | 973,867개 | 6.05ms | 5.76ms | 5.41ms | 6.82% / 10.44% |
| 정순 2 · 768MiB | 6,058회 | 387,856개 | 14.37ms | 10.17ms | 14.19ms | 10.13% / 19.69% |
| 역순 1 · 768MiB | 3,752회 | 241,694개 | 15.26ms | 9.89ms | 15.23ms | 8.88% / 21.12% |
| 역순 2 · 384MiB | 18,458회 | 920,852개 | 18.90ms | 12.12ms | 20.13ms | 12.40% / 20.06% |

768MiB에서 상한 도달과 스캔이 두 비교 모두 줄었다. 캐시 적중은 네 회차 모두 200회였다. 정순의 768MiB에서는 페이지 스캔 감소와 HTTP·DB 처리 지연 증가가 함께 관측됐다. 역순에서는 768MiB에서 같은 단계가 빨랐고 MySQL I/O 대기는 384MiB보다 높았다. I/O 대기는 발송 중 각 컨테이너에서 하나 이상의 작업이 I/O 때문에 대기한 시간의 비중(PSI `some`)이다. 단계 평균과 실행별 대기만으로 회차 편차의 원인을 특정하기는 어렵다. [Linux cgroup 지표](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory) · [Linux PSI 지표](https://docs.kernel.org/accounting/psi.html)

### 유실·중복과 검증

캠페인 400,000건에서 유실·중복 수락은 0건이다. 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 415,677쌍, Outbox와 Kafka 이벤트 10,465건이 일치했다. 응답 타임아웃 뒤 캠페인 267건·실시간 25건을 재시도했고 292건 모두 기존 영수증을 받았다. Kafka의 중복 이벤트, 회차별 19개 파티션의 최종 지연, DLQ는 0건이었다.

부하 JUnit 4개와 이벤트 대조 4회, Python 테스트 126개가 통과했다. 역순 Outbox 기준과 새 메모리 비교 자료를 재생성해 바이트 단위로 대조했다. 기존 대상 순번 바이너리를 비교에 넘기는 입력은 검증기가 거부했다. 실험용 Docker 컨테이너·네트워크·볼륨은 모두 정리됐다. Java 런타임을 재사용했으며 기본 Gradle 전체 테스트는 실행하지 않았다. [측정 자료](experiments/s9-local-campaign-outbox-mock-memory-100k-2026-12-09.json)

## Outbox 사전 로딩의 캠페인 결과 커밋 5건과 10건 비교

`campaign-flexible`의 캠페인 HTTP Mock 경로에서 `app.worker.campaign-completion-batch-size`를 설정할 수 있게 했다. 기본 상한은 5건이고 비교 후보는 10건이다. 성공 결과는 같은 Kafka 레코드의 버퍼에 추가되고, 설정한 크기나 첫 성공 이후 100ms 타이머에 도달하면 한 트랜잭션으로 저장한다. 리스너가 끝나거나 처리를 양보할 때도 남은 결과를 저장한다. 결과 저장 또는 재시도 인계를 마친 리스너가 반환한 뒤 Kafka `RECORD` 오프셋을 커밋한다. [묶음 설정과 적용 경로](S7_CAMPAIGN_BATCH.md#http-mock-수락-결과를-최대-5건씩-커밋하기) · [Spring Kafka 3.3.16 오프셋 커밋](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/message-listener-container.html#committing-offsets)

로컬 Docker ARM64에서 최대 5건→10건 순서로 준비된 합성 캠페인 100,000건씩 보냈다. Outbox 발행 순서로 상위 200청크를 사전 로딩하고 탐색 간격은 10초로 유지했다. 공유 CPU 4개, Kafka 4파티션·4컨슈머, HTTP 동시 요청 4개, 선점 최대 5건, JVM당 DB 쓰기 상한 1개와 Mock 384MiB를 고정했다. 각 회차에 새 토픽과 저장소를 쓰고 예열 2,400건, 예약 리드 타임 240초를 적용했다. MySQL·H2는 같은 VM 디스크를 사용했다. [직전 비교 조건](#outbox-사전-로딩을-고정한-mock-메모리-10만-건-교차-비교)

첫 5건 시도는 직전 실험의 130초 준비 시간을 사용했다. 예약 시각 36초 전까지 대상 준비가 걸렸고, 준비 이후 예열 완료 대기에서 타임아웃으로 중단됐다. 해당 원본을 보관하고 두 비교 회차에 공통으로 240초를 적용했다. 발송 시간은 예약 시각부터 집계한다.

직전 Outbox 런타임에서 결과 묶음 클래스·설정·부하 테스트를 컴파일해 교체했다. 변경 전에는 같은 클래스 파일 10개가 이전 실험 바이너리와 바이트 단위로 일치했다. 두 회차 모두 교체 후 같은 런타임을 사용했다. [결과 상한 계측 패치](experiments/s9-scheduled-campaign-result-batch-size.patch) · [워커 트랜잭션 계측 패치](experiments/s9-scheduled-campaign-worker-window.patch)

```bash
python3 -B scripts/run_shared_cpu_comparison.py "$runtime" "$destination" "$synthetic_id_file" \
  --compare unforced-retry --request-partitions 4 --guarded-result-update false \
  --http-cpu-window --isolated-roles --isolated-mock-memory-mib 384 --mock-memory-boundaries-only \
  --campaign-precheck-batch true --campaign-write-limit 1 --schedule-lead-seconds 240 --extended-timeouts \
  --campaign-http-limit 2 --campaign-cpus 0-3 --receipt-storage volume \
  --campaign-preload --campaign-preload-discovery-delay-ms 10000 --precheck-100k \
  --campaign-completion-batch-size "$result_size"
```

결과 크기별 카운터와 MySQL 트랜잭션 종료 후 `STATUS_COMMITTED` 카운터를 대조했다. 결과 커밋 집계에는 성공 묶음과 워커의 개별 결과 저장이 포함된다. 선점 커밋은 따로 집계했다. MySQL 내구성 설정은 기존 `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`을 사용했다. [MySQL 8.4 트랜잭션 문서](https://dev.mysql.com/doc/refman/8.4/en/optimizing-innodb-transaction-management.html)

### 실제 커밋 수와 성능 목표

| 지표 | 최대 5건 | 최대 10건 |
| --- | ---: | ---: |
| 선점 커밋 | 20,012회 | 20,126회 |
| 결과 커밋 | 20,068회 | 13,608회 |
| 결과 중 개별 커밋 | 0회 | 126회 |
| 전체 쓰기 커밋 | 40,080회 | 33,734회 |
| 결과 묶음 평균 크기 | 4.98건 | 7.41건 |
| 설정한 상한까지 찬 커밋 | 19,925회 | 6,020회 |
| 마지막 Mock 수락 (120초 이내) | 176.119초 · 미달 | 432.077초 · 미달 |
| 발송 중 실시간 API p95 (50ms 이하) | 30.35ms (823건) · 충족 | 146.24ms (1,761건) · 미달 |
| 평균 고유 Mock 수락/초 | 567.80건 | 231.44건 |

최대 10건에서 결과 커밋은 6,460회(32.19%), 선점을 포함한 쓰기 커밋은 6,346회(15.83%) 줄었다. 6~10건 묶음은 8,865회였다. 10건 회차의 마지막 수락은 255.958초 길었고 API p95는 115.88ms 높았다. 두 목표 동시 충족은 0/2회였다.

단계 평균은 허가 후 선점 6.00→12.22ms, 공급자 HTTP 호출 6.42→15.83ms, 결과 저장 5.66→25.49ms였다. 결과 저장 평균은 묶음 하나 또는 개별 결과 한 건의 저장 경과 시간이다. 같은 구간에서 MySQL I/O 대기 비율(PSI `some`)은 10.09→16.71%, Mock은 6.73→10.06%였다. 이전 384MiB 반복에서 마지막 수락은 166.478초와 498.222초로 갈렸다. 이번에는 각 조건을 한 번 관측해 묶음 크기가 만든 지연과 회차 편차를 분리하기 어렵다. [이전 반복 결과](#outbox-사전-로딩을-고정한-mock-메모리-10만-건-교차-비교)

### 유실·중복과 강제 종료 복구

완주한 두 회차의 고유 Mock 수락은 각각 100,000건이며 유실·중복 수락은 0건이다. 예열·실시간을 포함해 MySQL 발송 기록과 H2 영수증 207,484쌍, Outbox와 Kafka 이벤트 4,797건이 일치했다. 10건 회차의 타임아웃 재시도는 캠페인 63건·실시간 알림 2건이며, 모두 기존 영수증을 반환했다. Kafka 중복 이벤트, 회차별 19개 파티션의 최종 소비 지연, DLQ는 0건이었다.

별도 MySQL·Kafka 복구 테스트에서 5건·10건 묶음의 마지막 결과를 쓰고 트랜잭션을 커밋하기 직전 원래 워커를 강제 종료했다. 이 테스트의 원래 워커는 묶음을 채우도록 테스트 전용 2초 타이머를 썼다. 종료 경계에서 다른 연결로 본 DB 완료와 Kafka 커밋 오프셋은 두 조건 모두 0이었다. 재시작한 워커에서 첫 수락 ID 전부가 H2와 MySQL에서 일치했고 최종 오프셋은 1이었다. 10건 회차의 HTTP 요청 20회는 고유 수락 10회와 기존 영수증 재응답 10회였다. [복구 테스트](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/CampaignBatchTest.java)

집중 Gradle 테스트 13개, 부하 JUnit 2개, 이벤트 대조 2회, Python 테스트 126개를 새로 통과했다. 최초 예열 중단 시도는 부하 성공 수에 포함하지 않았다. 이전 메모리 결과와 이번 비교 자료의 재생성 파일이 각각 바이트 단위로 일치했다. 실험용 Docker 자원 잔여는 0개다. 이번 Gradle 실행은 결과 저장·오프셋 복구에 관련된 테스트만 대상으로 했다. [측정 자료](experiments/s9-local-campaign-result-batch-size-100k-2026-12-10.json)

## 캠페인 결과 커밋 10건과 5건 역순 비교

앞선 정순 비교의 로컬 Docker 런타임·이미지·합성 캠페인 ID를 재사용해 최대 10건→최대 5건 순서로 각각 100,000건을 발송했다. Outbox 사전 로딩 200청크·탐색 10초, 공유 CPU 4개, Kafka 4파티션·4컨슈머, HTTP 동시 요청 합계 4개, DB 선점 상한 5건, JVM당 DB 쓰기 상한 1개, Mock과 스왑 한도 각각 384MiB, 예약 준비 시간 240초를 유지했다. 각 회차에서 새 토픽과 저장소를 사용하고 예열 2,400건을 발송했다. 실행 명령의 `--campaign-completion-batch-size`만 10과 5로 바꿨다. [정순의 실행 조건과 명령](#outbox-사전-로딩의-캠페인-결과-커밋-5건과-10건-비교)

역순 비교기는 정순 원본을 다시 집계하고 보관한 JSON과 일치하는지 확인한다. 이어 실행 순서, 이미지와 런타임 해시, 실행 옵션, 실제 커밋 카운터, MySQL 발송 기록과 H2 영수증, Outbox와 Kafka 오프셋을 대조한다. 마지막 수락은 예약 시각부터 마지막 고유 Mock 수락까지이며, API p95는 발송 중 실시간 API 클라이언트 응답 시간으로 계산한다.

### 결과 커밋과 수락 시간

| 실행 순서 | 결과 상한 | 선점 커밋 | 결과 커밋 | 전체 쓰기 커밋 | 마지막 Mock 수락 | 실시간 API p95 (표본) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 5건 | 20,012회 | 20,068회 | 40,080회 | 176.119초 | 30.35ms (823건) |
| 정순 2 | 10건 | 20,126회 | 13,608회 | 33,734회 | 432.077초 | 146.24ms (1,761건) |
| 역순 1 | 10건 | 20,023회 | 10,237회 | 30,260회 | 156.227초 | 26.17ms (736건) |
| 역순 2 | 5건 | 20,050회 | 20,102회 | 40,152회 | 182.679초 | 24.85ms (854건) |

10건 상한에서 결과 커밋은 정순 6,460회(32.19%), 역순 9,865회(49.07%) 감소했다. 전체 쓰기 커밋은 각각 15.83%·24.64% 감소했다. 역순 10건에서는 결과 묶음 평균이 9.77건이었고 10건이 모두 찬 커밋은 9,696회였다. 정순 10건의 묶음 평균은 7.41건이었다.

역순과 정순의 마지막 수락 차이에는 회차 편차가 있었다. 10건은 정순에서 255.958초 늦고 역순에서는 26.452초 빨랐다. 같은 10건 상한에서도 마지막 수락이 432.077초에서 156.227초로 달라졌고 워커 HTTP 호출 평균은 15.83→5.55ms였다. 역순의 10건·5건에서 MySQL I/O 대기 비율은 9.22%·9.99%, Mock은 5.99%·7.85%였다. 역순에선 더 큰 묶음의 결과 저장 시간이 평균 7.81ms로 5건의 5.47ms보다 길었다. 커밋 횟수와 저장 한 번당 시간은 각각 집계했다.

### 120초와 50ms 목표

마지막 수락 120초 이내는 0/4회였다. 실시간 API p95 50ms 이하는 역순 2/2회, 정순 1/2회였다. 전체 발송 중 API p95는 10건이 정순에서 115.88ms, 역순에서 1.32ms 높았다. 처음 120초 안에 시작한 요청만 대조하면 정순 5건·10건은 23.51·47.76ms, 역순 10건·5건은 26.77·26.94ms였다. 이 공통 구간 수치는 전체 발송 구간의 목표 판정과 별도다. 가장 빠른 역순 10건은 평균 초당 640.09건으로 마지막 수락이 목표를 36.227초 넘겼다.

### 유실·중복과 검증

역순 두 회차에서 고유 캠페인 Mock 수락이 각각 100,000건이었다. 유실, 중복 수락, 추가 호출·멱등 재응답은 각각 0건이었다. 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 206,490쌍, Outbox와 Kafka 이벤트 3,738건이 일치했다. 회차별 19개 Kafka 파티션에서 중복 이벤트·최종 소비 지연·DLQ는 0건이었다. 정순까지 합한 캠페인 400,000건 중 유실·중복 수락은 0건이었다.

부하 JUnit 2개, 이벤트 대조 2회, Python 테스트 126개가 새로 통과했다. 정순과 역순 결과 JSON을 각각 원본에서 재생성해 바이트 단위로 대조했다. 사용한 실험용 Docker 컨테이너·네트워크·볼륨은 모두 정리됐다. 이번 작업은 비교 검증기와 기록을 갱신했으며 기본 Gradle 전체 테스트는 실행하지 않았다. [정순 자료](experiments/s9-local-campaign-result-batch-size-100k-2026-12-10.json) · [역순 자료](experiments/s9-local-campaign-result-batch-size-reverse-100k-2026-12-10.json)

## 캠페인 선점 커밋 5건과 10건 비교

예약 캠페인 대상을 미리 준비한 뒤 로컬 Docker에서 10만 건씩 보냈다. 직전 역순 실험에서 가장 빠른 회차는 결과 저장에 10,237회, 발송 전 선점에 20,023회를 커밋했다. 이번에는 MySQL에서 발송을 시작할 수 있도록 작업을 선점하는 트랜잭션의 상한만 5건에서 10건으로 늘렸다. InnoDB는 관련 쓰기를 적절한 단위로 묶어 트랜잭션 오버헤드를 줄일 수 있다. [MySQL 8.4 트랜잭션 최적화](https://dev.mysql.com/doc/refman/8.4/en/optimizing-innodb-transaction-management.html)

4파티션·4컨슈머, 두 워커 JVM에서 각 HTTP 동시 호출 2개와 대기열 10개, 결과 커밋 상한 10건, MySQL 동시 쓰기 JVM당 1개를 고정했다. Outbox 발행 순서 사전 로딩과 예약 탐색 10초, Mock 384MiB 및 H2 전용 Docker 볼륨, MySQL과 H2의 공유 저장장치, 캠페인 Redis 한도 초당 1,000건도 같았다. 예약 시각을 기준으로 시간을 쟀으며, 대상 사전 생성·예열에 쓰는 240초는 포함하지 않았다.

10건 선점을 커밋한 워커는 최대 5건씩 HTTP에 제출하고 완료를 기다린 뒤 다음 묶음을 낸다. 두 묶음은 최초 선점 시각을 공유하고, 선점 lease 30초의 절반이 지나면 추가 HTTP 제출을 보류한다. 이 조건으로 기존 동시 실행 수와 대기열을 유지했다. 결과 저장 전의 비정상 종료 경계는 DB 시도 기록, Kafka 오프셋 및 H2 영수증을 함께 확인했다. [Java 21 스레드 풀과 유한 대기열](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/concurrent/ThreadPoolExecutor.html) · [Spring Kafka 3.3 오류 처리](https://docs.spring.io/spring-kafka/reference/3.3/kafka/annotation-error-handling.html)

### 재현

직전 캠페인 결과 커밋 실험의 런타임과 동일한 소스 사본에 [선점 상한 실험 패치](experiments/s9-scheduled-campaign-claim-batch-size.patch)를 적용한다. 변경된 `WorkerStore`, `NotificationWorker`, `CampaignHttpCalls`, `CampaignDeliveryPilotTest`를 Java 21로 다시 컴파일한다. 이전 클래스 18개는 바이트 또는 명령을 대조했고 최종 런타임에서 클래스 파일 11개가 바뀌었다. 의존 JAR 121개의 해시와 나머지 바이너리를 보존했다. 두 회차는 새 런타임 하나를 공유하므로 선점 상한만 달랐다.

기존 10만 건 실행 조건에 `--campaign-completion-batch-size 10`을 고정하고 `--campaign-claim-batch-size 5`, `--campaign-claim-batch-size 10`을 한 회차씩 전달한다. 실험 루트 아래에 각각 `01-claim-5`, `02-claim-10`과 종료 기록을 보관한다. 복구 검증은 [별도 테스트 패치](experiments/s9-scheduled-campaign-claim-batch-recovery.patch)를 적용한 테스트를 같은 런타임에 올리고 Java 21에서 `-Dcampaign.delivery.claimBatchSize=10`과 `CampaignClaimRecoveryMain`으로 실행한다. 검증기는 두 부하 회차와 복구 출력의 수치와 원본 해시를 모은다. [검증기](../scripts/experiments/compare_campaign_claim_batch_sizes.py)

### 수락 시간과 DB 계측

| 선점 상한 | 선점 커밋 | 결과 커밋 | 첫 수락 | 95% 수락 | 마지막 수락 | 평균 수락률 | 실시간 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5건 | 20,076회 | 13,426회 | 0.543초 | 398.903초 | 415.300초 | 240.79건/초 | 135.79ms (1,741건) |
| 10건 | 10,478회 | 11,910회 | 0.284초 | 236.301초 | 261.746초 | 382.05건/초 | 26.20ms (1,201건) |

선점 커밋 9,598회(47.81%)와 전체 워커 쓰기 커밋 11,114회(33.17%)를 줄였다. 10건 회차는 최대 크기인 10건짜리 묶음으로 9,405회 선점했다. 선점 허가 후 DB 호출 평균은 11.33→11.34ms였고 호출 횟수는 20,038→10,471회였다. 워커의 HTTP 호출 평균은 15.31→8.80ms, 결과 저장은 커밋당 평균 24.21→12.18ms였다. 발송 구간의 I/O 대기 비율은 MySQL 16.79→10.94%, Mock 10.20→9.00%였다. 마지막 수락은 153.553초 빨라졌고, 선점 커밋 감소와 HTTP·I/O 지연 감소가 함께 관측됐다. 조건별 한 회차에서 측정했으므로 수락 시간 차이 중 선점 상한의 기여만 따로 추정하기는 어렵다.

10건 회차는 실시간 API p95 50ms를 충족했다. 첫 혼합 부하 요청 시작 후 120초 안에 시작한 API 요청의 p95도 75.62→20.66ms였다. 120초 수락 목표는 두 회차 모두 미달했고, 10건 회차는 141.746초를 초과했다. 같은 계열의 직전 최선 156.227초는 목표를 36.227초 넘겼다. 이 수치는 합성 알림 10만 건의 HTTP Mock 수락을 기준으로 한다.

### 유실·중복

고유 캠페인 수락은 각 100,000건이었다. 유실·중복 수락은 두 회차 모두 0건이다. MySQL 발송 기록과 H2 영수증은 예열·실시간을 포함해 207,842쌍이 일치했다. 재시도 48건은 기존 Mock 영수증을 돌려받았다. Outbox와 Kafka 이벤트는 5,138건에서 일치했고 회차별로 19개 Kafka 파티션의 최종 소비 지연과 DLQ가 0이었다. [측정 자료](experiments/s9-local-campaign-claim-batch-size-100k-2026-12-10.json)

### 워커 강제 종료와 복구

12건을 한 Kafka 레코드로 준비했다. 별도 워커에서 선점 10건이 MySQL에 커밋된 직후, HTTP 호출 0건과 Kafka 커밋 오프셋 0을 확인하고 프로세스를 강제 종료했다. 대체 워커는 기존 lease가 살아 있는 동안 레코드와 오프셋을 유지했다. lease 만료 후 첫 시도 10개를 `UNKNOWN`으로 남겼고, 해당 10건은 두 번째 시도에서 수락됐다. 최종 Mock 요청·고유 수락·일치 영수증은 각각 12건이고 중복 요청·수락은 0건이었다. Kafka 오프셋은 처리 완료 후 1이 됐다.

### 실행 검증

부하 JUnit 2개, 강제 종료 복구 JUnit 1개, HTTP 동시성·실패 전파 JUnit 4개, Python 테스트 126개가 통과했다. 첫 복구 실행에서 청크 크기 인자를 중복 전달해 앱 기동이 실패했다. 테스트 설정을 바로잡은 뒤 같은 실험 바이너리로 새로 실행했다. 이전 결과 커밋 역순 보고서와 새 선점 보고서를 각각 원본에서 재생성해 바이트 단위로 대조했다. 부하 두 회차가 생성한 Docker 컨테이너·네트워크·볼륨과 복구 테스트 컨테이너를 정리했다. 이번 변경은 실험 런타임 패치와 검증 도구에 적용했고 검증 범위는 위 테스트다.

같은 설정에서 10건을 먼저 실행하는 역순 결과가 있으면, 회차 편차와 선점 상한의 영향을 대조할 수 있다.

## 캠페인 선점 커밋 10건과 5건 역순 비교

선점 상한 5건→10건 정순에 이어 10건→5건 역순으로 100,000건씩 측정했다. 두 비교는 동일한 Java 21 런타임, 설정, 합성 캠페인과 4파티션·4컨슈머를 사용했다. 결과 커밋 상한 10건, HTTP 동시 호출 4개, 워커 JVM당 DB 동시 쓰기 1개, Mock 384MiB·H2 Docker 볼륨과 Outbox 발행 순서 사전 로딩을 고정했다. 240초 예약 리드타임을 두고 예약 시각부터 Mock 수락을 쟀다. 실시간 API p95는 발송 중 전체 혼합 요청에서 계산했다. [정순 기록](#캠페인-선점-커밋-5건과-10건-비교)

정순과 동일한 명령에서 `--campaign-claim-batch-size 10`, `--campaign-claim-batch-size 5`를 차례로 적용해 `03-claim-10`, `04-claim-5`에 저장했다. 검증기의 `--reverse-of`에 정순 보고서를 전달하면 정순을 원본에서 재구성해 일치하는지 확인하고, 역순 두 회차의 실행 옵션, 런타임과 종료 기록을 함께 검증한다. [비교 검증기](../scripts/experiments/compare_campaign_claim_batch_sizes.py)

### 선점 커밋과 수락 시간

| 회차 | 선점 상한 | 선점 커밋 | 95% 수락 | 마지막 수락 | 평균 수락률 | 실시간 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 5건 | 20,076회 | 398.903초 | 415.300초 | 240.79건/초 | 135.79ms (1,741건) |
| 정순 2 | 10건 | 10,478회 | 236.301초 | 261.746초 | 382.05건/초 | 26.20ms (1,201건) |
| 역순 1 | 10건 | 10,339회 | 224.071초 | 235.344초 | 424.91건/초 | 29.48ms (1,086건) |
| 역순 2 | 5건 | 20,066회 | 282.259초 | 308.088초 | 324.58건/초 | 71.05ms (1,322건) |

선점 상한 10건에서 마지막 수락이 두 실행 순서 모두 빨랐다. 상한 10건의 선점 커밋 감소율은 정순 47.81%와 역순 48.48%다. 10건의 마지막 수락은 정순에서 153.553초, 역순에서 72.744초 빨랐다. 역순에서 10건·5건의 선점 허가 후 DB 호출 평균은 11.46ms·8.86ms였고, 호출 수는 10,339·20,033회였다. HTTP 호출 평균은 8.00ms·11.20ms, 결과 저장 평균은 10.80ms·18.58ms였다. 발송 중 MySQL I/O 대기 비율은 8.66%·15.05%, Mock은 7.92%·9.74%였다. 회차별 HTTP와 I/O 지연도 함께 달라졌으며 상한별 관측은 두 번이다.

### 120초와 50ms

역순 10건의 마지막 수락 120초 기준은 미달, 실시간 API p95 50ms 기준은 충족이었다. 5건은 두 기준 모두 미달이었다. 두 목표 동시 충족은 역순 0/2회와 전체 0/4회다. 첫 혼합 요청부터 120초 안에 시작한 API 요청의 p95는 역순 10건·5건에서 28.79ms·30.37ms였다.

### 유실·중복과 검증

캠페인 20만 건에서 유실 0건·중복 수락 0건을 기록했다. MySQL 발송 기록과 H2 영수증은 예열·실시간을 포함해 207,308쌍이 일치했다. 추가 시도 38건과 Mock 멱등 재응답 38건을 집계했다. Kafka 이벤트 4,594건을 읽었고 Outbox와 고유 이벤트 4,594건을 대조했다. 두 회차에 각각 Kafka 파티션 19개를 검증했고 최종 소비 지연과 DLQ는 모두 0건이었다. 정순까지 합친 40만 건에서 유실은 0건, 중복 수락은 0건이다.

부하 JUnit 2개, 이벤트 대조 2회와 Python 테스트 126개가 새로 통과했다. 정순과 역순 보고서를 원본에서 재생성해 각각 바이트 단위로 검증했다. 사용한 실험용 Docker 컨테이너·네트워크·볼륨은 모두 정리했다. 이번 실행 범위는 로컬 합성 캠페인과 HTTP Mock이다. [정순 측정 자료](experiments/s9-local-campaign-claim-batch-size-100k-2026-12-10.json) · [역순 측정 자료](experiments/s9-local-campaign-claim-batch-size-reverse-100k-2026-12-10.json)

## 캠페인 단건 HTTP와 최대 5건 묶음 10만 건 비교

선점 커밋 역순 비교에 사용한 Java 21 런타임과 동일한 의존 JAR 위에 HTTP Mock 송신·수락 변경과 실험용 워커·계측 패치를 적용했다. 새 런타임 한 개로 두 회차를 실행했다. 캠페인 Kafka 4파티션·4컨슈머, 워커 JVM 2개와 JVM당 HTTP 동시 호출 2개, 선점·결과 커밋 상한 각각 10건, JVM당 DB 동시 쓰기 1개를 고정했다. 합성 대상, Outbox 발행 순서 사전 로딩, Mock 384MiB, H2 영수증 저장 볼륨, MySQL 내구성 설정, 예약 리드타임 240초와 실시간 혼합 요청 조건도 같았다.

캠페인 워커는 이미 MySQL 선점이 커밋된 발송 대상 최대 5건을 HTTP Mock의 `/pushes/batch`로 보낸다. 각 항목은 알림 UUID와 같은 멱등 키를 가지며, 실시간 요청과 개별 재시도는 단건 경로를 사용한다. Mock은 영수증의 고유 키와 본문 지문을 확인한다. 새 영수증은 H2에 다중 행으로 쓰고 `CHECKPOINT SYNC`를 마친 뒤 결과를 반환한다. 응답의 상태와 영수증 ID는 항목마다 개별로 처리한다. 해당 Kafka 레코드의 결과 저장이 끝난 뒤 오프셋을 커밋한다. [실험 워커와 계측 패치](experiments/s9-scheduled-campaign-http-batch.patch)

HTTP 호출 수는 본 캠페인 요청만 Mock에서 실제로 관측한 수다. 한 묶음 응답에 포함한 알림 수와 HTTP 요청 수를 각각 집계한다. 예열과 실시간 HTTP 요청은 이 호출 수에서 제외한다. 최종 수락 시간은 예약 시각부터 마지막 고유 Mock 수락까지, 실시간 API p95는 발송 중 전체 혼합 요청으로 계산한다.

### 재현

선점 상한 10건을 사용한 직전 로컬 실행과 같은 옵션을 사용한다. 이번 코드를 반영한 `HttpPushProvider`, `NotificationService`, `MockPushEndpoint`, `MockAcceptanceStore`, `HttpMockProperties`와 패치를 적용한 `NotificationWorker`, `CampaignDeliveryPilotTest`를 같은 Java 21 클래스 경로로 컴파일한다. `--campaign-claim-batch-size 10`과 `--campaign-completion-batch-size 10`을 고정하고 `--campaign-http-batch-size 1`, `--campaign-http-batch-size 5`를 적용한다. 실험 종료 기록과 원본은 `01-http-batch-1`, `02-http-batch-5`에 대응한다. [검증기](../scripts/experiments/compare_campaign_http_batches.py)

### HTTP 요청 수와 목표

| 캠페인 HTTP 상한 | 고유 수락 | 실제 HTTP 요청 | 95% 수락 | 마지막 수락 | 평균 수락률 | 실시간 API p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 단건 | 100,000건 | 100,034회 | 280.272초 | 306.837초 | 325.91건/초 | 47.70ms (1,341건) |
| 최대 5건 | 100,000건 | 21,948회 | 153.391초 | 161.235초 | 620.21건/초 | 12.06ms (779건) |

묶음 회차는 요청당 평균 4.56건을 보냈다. 크기 1·2·3·4·5건의 묶음은 각각 983·928·1,002·1,020·18,015회였다. 기존 단건 경로의 HTTP 요청은 묶음 회차에서 0회였다. 워커가 시작한 HTTP 호출 수와 Mock이 관측한 수가 회차별로 일치했다. 캠페인 워커 두 JVM은 각자 동시 호출 상한이 2개였고 두 회차 모두 관측 최대 2개였다. Mock의 캠페인 서블릿 처리 구간에서 관측한 겹침 최대는 단건 8건, 묶음 4건이었다. 호출자가 타임아웃된 뒤 서버에 남은 처리는 이 서버 측 표본에 포함될 수 있다.

HTTP 호출이 78,086회(78.06%) 줄었다. 마지막 수락 시간은 145.602초(47.45%) 짧아졌고, 5건의 평균 수락률은 단건의 1.90배였다. 실시간 API p95 50ms 기준은 둘 다 충족했다. 마지막 수락 120초 기준은 둘 다 미달했고, 묶음은 41.235초 초과했다. 각 조건 한 회차 관측이다.

워커가 관측한 HTTP 요청 1회당 평균은 10.83→3.07ms였다. 선점과 결과 저장 커밋 합계는 22,486→24,303회였다. 워커의 선점 호출 평균은 13.15→6.45ms, 결과 저장 평균은 16.60→4.30ms였다. 발송 구간 MySQL I/O 대기 비율은 13.82→3.45%, Mock은 9.44→0.83%였다. 묶음 경로의 HTTP 요청 수 감소와 저장 지연 감소가 함께 관측됐다.

### 유실·중복과 검증

각 회차에서 캠페인 100,000건의 MySQL 완료 상태와 고유 Mock 영수증을 대조했다. 유실·중복 수락은 각 0건이었다. 예열과 실시간을 포함한 MySQL 발송 기록과 H2 영수증 207,020쌍을 맞췄다. 단건 회차의 추가 시도 40건은 모두 기존 영수증으로 응답했고 묶음 회차의 추가 시도는 0건이었다. Outbox의 고유 이벤트와 Kafka 4,308건이 일치했다. 회차당 19개 파티션의 최종 지연과 DLQ는 모두 0건이었다.

HTTP Mock의 5건 응답을 타임아웃으로 놓친 뒤 H2에 저장된 영수증 5개를 읽고 Mock을 재시작했다. 묶음 재요청의 항목별 영수증과 그중 한 건을 단건으로 재요청했을 때 받은 영수증이 원본과 일치했다. 항목별 키 충돌, 최대 5건 상한, 잘못된 키와 중복 키 검증을 포함한 Gradle HTTP 테스트 32개와 Python 도구 테스트 126개가 통과했다. 부하 JUnit 2개와 이벤트 대조 2회가 통과했고, 두 회차가 생성한 Docker 컨테이너·네트워크·볼륨을 정리했다. 원본으로부터 보고서를 다시 생성해 바이트 단위로 대조했다. [측정 자료](experiments/s9-local-campaign-http-batch-100k-2026-12-10.json)

## 캠페인 HTTP 최대 5건 묶음과 단건 10만 건 역순 비교

직전 단건→최대 5건 묶음 비교의 런타임과 합성 캠페인을 재사용해 최대 5건→단건 순서로 각각 100,000건을 보냈다. Kafka 4파티션·4컨슈머, 워커 JVM당 동시 HTTP 호출 2개, 선점·결과 커밋 상한 각각 10건, JVM당 DB 동시 쓰기 1개, Mock 384MiB, H2 볼륨과 Outbox 사전 로딩을 고정했다. 예약 시각부터 마지막 고유 HTTP Mock 수락까지 측정했고, 실시간 API p95는 캠페인 발송 중 전체 혼합 요청으로 계산했다. HTTP 요청 수에는 Mock에서 관측한 본 캠페인 호출을 포함한다. 예열과 실시간 API의 별도 공급자 호출은 별도로 집계했다. [정순 기록](#캠페인-단건-http와-최대-5건-묶음-10만-건-비교)

정순과 같은 실행 명령에서 `--campaign-http-batch-size 5`와 `--campaign-http-batch-size 1`을 차례로 적용했다. 역순 원본 경로는 `03-http-batch-5`, `04-http-batch-1`이다. 검증기의 `--reverse-of`에 정순 보고서를 주면 정순 원본을 다시 집계해 일치 여부를 확인하고 역순 두 회차와 대조한다. [비교 검증기](../scripts/experiments/compare_campaign_http_batches.py)

### 실제 HTTP 요청과 수락 시간

| 회차 | HTTP 상한 | 실제 HTTP 요청 | 95% 수락 | 마지막 수락 | 평균 수락률 | 실시간 API p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 정순 1 | 단건 | 100,034회 | 280.272초 | 306.837초 | 325.91건/초 | 47.70ms (1,341건) |
| 정순 2 | 최대 5건 | 21,948회 | 153.391초 | 161.235초 | 620.21건/초 | 12.06ms (779건) |
| 역순 1 | 최대 5건 | 20,393회 | 267.231초 | 282.846초 | 353.55건/초 | 166.37ms (1,101건) |
| 역순 2 | 단건 | 100,003회 | 215.992초 | 231.066초 | 432.78건/초 | 22.56ms (1,089건) |

묶음의 HTTP 호출 감소율은 정순 78.06%, 역순 79.61%였다. 마지막 수락은 정순에서 묶음이 145.602초 빨랐다. 역순에서는 묶음이 51.780초 늦었다. 역순 묶음의 실제 HTTP 요청당 알림은 평균 4.90건이었다. 크기 1·2·3·4·5건의 묶음은 각각 164, 191, 166, 184, 19,633회였다. 별도 단건 경로로 보낸 본 캠페인 요청은 55회였다. 워커의 HTTP 호출 시도는 역순 묶음 20,404회와 단건 100,003회였다. 표는 Mock 응답 계측에서 관측한 요청을 보여 준다. 워커 JVM당 HTTP 호출 상한 2개를 확인했다.

묶음 모드의 정순과 역순에서 HTTP 호출당 평균은 3.07→17.49ms, MySQL I/O 대기 비율은 3.45→17.63%, Mock I/O 대기 비율은 0.83→6.50%였다. 회차마다 HTTP 지연과 저장소 대기도 함께 달라졌다.

### 120초와 실시간 API p95 50ms 목표

마지막 수락 120초 기준은 두 회차 모두 미달이었다. 실시간 API p95 50ms 기준은 단건 회차가 충족했다. 두 목표 동시 충족은 역순 0/2회와 전체 0/4회다. 첫 혼합 요청부터 120초 안에 시작한 요청의 p95는 묶음 152.93ms와 단건 20.90ms였다.

### 유실·중복과 검증

역순 캠페인 20만 건을 MySQL 완료 상태와 H2 영수증으로 대조했다. 유실은 0건, 중복 수락은 0건이었다. 예열·실시간까지 포함한 영수증 207,090쌍이 일치했다. 두 회차의 추가 시도는 65건이었고 기존 영수증을 65번 반환했다. Kafka 4,403건 중 Outbox와 일치한 고유 이벤트는 4,403건이었다. 최종 소비 지연과 DLQ는 두 회차 모두 0건이었다. 정순까지 합친 40만 건의 유실은 0건, 중복 수락은 0건이었다.

부하 JUnit 2개와 이벤트 대조 2회, Python 검증 도구 테스트 126개가 새로 통과했다. 정순·역순 보고서를 원본에서 각각 다시 만들어 바이트 단위로 확인했다. 이 실험이 만든 Docker 컨테이너·네트워크·볼륨은 정리했다. [정순 자료](experiments/s9-local-campaign-http-batch-100k-2026-12-10.json) · [역순 자료](experiments/s9-local-campaign-http-batch-reverse-100k-2026-12-10.json)

## 사전 준비형 캠페인 100만 건 60초 실험

2026-12-10 KST에 같은 Mac의 Docker Desktop에서 합성 캠페인 100만 건을 두 번 발송했다. 트리거 전에 대상 식별자와 메시지, MySQL의 묶음별 준비 레코드를 구성했다. 트리거 후 Kafka 8파티션·8컨슈머가 최대 1,000명을 담은 HTTP 요청을 보내고, 로컬 Mock이 대상별 발송 영수증을 저장하고 동기화한 뒤 202를 응답했다. 마지막 수락 시간은 트리거부터 마지막 검증된 HTTP 202 응답 본문을 받은 시점까지다. 동시에 기존 실시간 접수 API에 응답 뒤 200ms 간격으로 요청을 보냈다.

| 로컬 실행 | 고유 Mock 수락 | 마지막 수락 | MySQL 결과·Kafka 오프셋 완료 | 실시간 API p95 | 유실·중복 수락 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10만 건 예비 확인 | 100,000건 | 2.488초 | 2.784초 | 30.10ms (12건) | 0건·0건 |
| 100만 건 첫 실행 | 1,000,000건 | 24.997초 | 25.188초 | 10.06ms (122건) | 0건·0건 |
| 100만 건 현재 소스 재빌드 | 1,000,000건 | 24.999초 | 25.009초 | 15.92ms (121건) | 0건·0건 |

100만 건 두 회차 모두 약 40,000건/초였다. 준비 단계는 발송 타이머 밖에 뒀다. 재빌드 회차에서 대상 바이트와 MySQL 준비 레코드를 만드는 데 0.373초가 걸렸고, 앱 시작 및 실시간 예열은 별도로 수행했다. 마지막 수락과 별도로 모든 준비 묶음의 MySQL 영수증을 Mock 파일과 비교했으며, Kafka 최종 오프셋도 두 회차 각각 1,000건 모두 일치했다.

Mock은 각 묶음에서 계획된 대상 식별자와 요청 해시를 검사한다. 대상별 영수증을 임시 파일에 쓴 뒤 강제 동기화하고 원자적으로 이름을 바꾼 뒤 디렉터리를 동기화한다. Kafka 발행 ACK 이후 MySQL 준비 레코드의 발행 완료를 기록하고, 컨슈머는 결과 영수증 커밋 이후 오프셋을 확정한다. Mock이 기존 묶음을 재수락할 때는 저장된 영수증을 반환한다. 두 번째 회차에서 Mock에 SIGKILL을 보내고 재시작한 뒤 첫 묶음과 마지막 묶음의 영수증을 대조했다. 중복 요청과 충돌 검증을 포함한 관련 Gradle 테스트 21개가 통과했다. [Java 저장 장치 동기화](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/nio/channels/FileChannel.html#force(boolean))

성능 수치의 범위는 위의 사전 준비형 로컬 실험 경로와 Mock의 고유 수락이다. MySQL은 이 경로의 대상별 영수증을 묶음 레코드에 저장한다. 복구 측정 범위는 Mock 프로세스 재시작과 기존 영수증 반환이다.

```bash
./gradlew --offline --console=plain preparedCampaignRuntime
python3 -B -m scripts.run_prepared_campaign build/preparedCampaignRuntime \
  build/reports/prepared-campaign-million-recheck --targets 1000000 --verify-mock-restart
```

새 출력 디렉터리를 사용한다. 실행기는 내부 Docker 네트워크와 실험용 MySQL·Kafka·H2/파일 Mock을 만들고 확인 후 정리한다. [측정 자료와 원본 해시](experiments/s9-local-prepared-campaign-1m-60s-2026-12-10.json)

## 캠페인 API의 사전 준비형 10만 건 및 워커 재시작

`POST /campaigns`에 `deliveryMode: "PREPARED"`를 지정해 합성 대상 묶음을 준비한 뒤 같은 `POST /campaigns/{id}/start`를 호출했다. 한 회차마다 정상 캠페인 10만 건과 장애 캠페인 10만 건을 별개로 실행했다. Kafka 8파티션과 워커 컨슈머 8개, HTTP 묶음 최대 1,000건을 사용했다. 마지막 수락 시간은 시작 API 요청 직전부터 워커가 마지막 Mock HTTP 202 본문을 검증한 시점까지다. 준비 시간은 별도다. 실시간 API p95는 같은 시간 구간에 접수한 순차 요청의 왕복 지연으로 계산했다. 다음 요청은 앞 요청의 응답을 받은 뒤 25ms 후에 보냈다.

| 로컬 구성 | 10만 건 마지막 수락 | 실시간 API p95 | 120초·50ms 동시 충족 | Worker 종료 시 미완료 묶음 | 복구 중 같은 영수증을 받은 묶음 |
| --- | ---: | ---: | --- | ---: | ---: |
| 공유 MySQL · 같은 JVM · 8묶음/200ms | 5.118초 | 103.66ms (85건) | 미충족 | 93묶음 | 7묶음 |
| 공유 MySQL · 같은 JVM · 2묶음/50ms | 5.070초 | 73.04ms (91건) | 미충족 | 86묶음 | 8묶음 |
| 전용 MySQL · 같은 JVM 1회차 | 4.370초 | 46.54ms (92건) | 충족 | 87묶음 | 4묶음 |
| 전용 MySQL · 같은 JVM 2회차 | 10.299초 | 390.22ms (83건) | 미충족 | 87묶음 | 5묶음 |
| 전용 MySQL · 별도 JVM 1회차 | 4.968초 | 41.03ms (102건) | 충족 | 82묶음 | 6묶음 |
| 전용 MySQL · 별도 JVM 2회차 | 4.359초 | 40.63ms (101건) | 충족 | 83묶음 | 3묶음 |

공유 MySQL에서 발행 폭을 줄였을 때 관측된 p95는 103.66ms에서 73.04ms로 낮아졌다. 실시간 전용 MySQL을 사용해도 Mock과 실시간 API를 같은 JVM에 두면 46.54ms와 390.22ms로 편차가 컸다. 실시간 전용 MySQL과 별도 Mock·실시간 API JVM을 함께 쓴 마지막 두 회차의 p95는 41.03ms와 40.63ms였다. 모든 회차는 같은 Mac의 로컬 실험이다.

장애 회차에서는 Kafka 발행을 확인한 뒤 첫 묶음 행을 잠갔다. 별도 Worker JVM을 올려 Mock 영수증과 MySQL 쓰기 대기를 확인했고, DB 영수증이 비어 있고 Kafka 오프셋이 13인 상태에서 Worker에 SIGKILL을 보냈다. 워커 재시작 후 오프셋은 26으로 전진했고 첫 묶음의 기존 Mock 파일, 재전달 후 DB 영수증의 바이트가 일치했다. 마지막 두 회차의 재시작부터 전수 대조까지는 7.555초와 7.573초였다. 각 정상·장애 회차의 대상별 Mock 영수증 10만 쌍을 DB와 대조했다. 유실과 중복 수락은 모두 0건이었다.

첫 장애 시험에서는 워커 종료 당시 MySQL에서 대기 중인 자동 커밋 쓰기가 잠금 해제 후 저장됐다. 결과 쓰기가 잠금 대기 중이면 워커 종료 시 미커밋 결과가 롤백되도록 명시적 트랜잭션으로 바꿨다. 최종 대조에서 해당 묶음의 HTTP 재호출은 기존 영수증을 반환했고, DB 커밋을 마친 뒤에 오프셋이 진행했다.

```bash
./gradlew --offline --console=plain preparedCampaignApiTrial
```

실시간과 캠페인 MySQL을 공유하는 실행에는 `-PpreparedCampaignSharedMysql=true`를 추가한다. 실행별 결과는 `build/reports/prepared-campaign-api/result.json`에 기록한다. [API 옵션](S7_CAMPAIGN_API.md#사전-준비형-http-mock-발송) · [측정 자료](experiments/s9-local-prepared-campaign-api-100k-2026-12-10.json)

## 기존 캠페인 API에서 사전 준비한 100만 건

`b7033ad`의 사전 준비형 경로를 이전 10만 건 검증과 같은 Mac의 작업 트리에서 실행했다. 별도 개발 중인 일반 발송 경로 변경도 그 작업 트리에 있었다. 사전 준비형 애플리케이션 소스는 커밋과 일치한다. 실시간 전용 MySQL 8.4.8, 별도 JVM, Kafka 4.0.2의 8파티션·8컨슈머, HTTP 최대 1,000건 묶음을 그대로 사용했다. 릴레이는 한 회차가 끝나고 50ms 뒤에 다음 최대 두 묶음을 읽었다. Java는 21.0.6, Docker Desktop은 10 vCPU와 약 7.75 GiB 메모리였다.

준비 시간은 `POST /campaigns` 요청 직전부터 준비 묶음이 저장된 201 응답까지다. 발송 시간은 `POST /campaigns/{id}/start` 요청 직전부터 마지막 Mock 202 본문을 검증한 시점까지다. 이 발송 구간의 실시간 API 왕복 지연으로 p95를 계산했다. 다음 실시간 요청은 이전 응답 뒤 25ms 후에 보냈다.

| 로컬 실행 | 생성·준비 | 마지막 Mock 수락 | 실시간 API p95 | 고유 Mock 수락 | 최종 Kafka 오프셋 합계 | 유실·중복 수락 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1회차 | 2.389초 | 44.657초 | 38.83ms (943건) | 1,000,000건 | 1,000개 | 0건·0건 |
| 2회차 | 1.438초 | 40.625초 | 29.75ms (969건) | 1,000,000건 | 1,000개 | 0건·0건 |

두 회차 모두 시작 후 60초 이내, 실시간 API p95 50ms 이하를 충족했다. 실시간 요청 오류와 Mock 영수증 재수신은 모두 0건이었다. 매 회차 대상별 영수증 100만 쌍과 묶음 영수증 파일 1,000개를 MySQL과 전수 대조했고, Kafka 파티션별 끝 오프셋과 컨슈머 그룹의 커밋 오프셋이 일치했다. Worker 강제 종료·복구 결과는 앞의 10만 건 검증에 기록했다.

```bash
./gradlew --offline --console=plain preparedCampaignApiTrial -PpreparedCampaignTargets=1000000
```

결과는 `build/reports/prepared-campaign-api/result-1000000.json`에 기록한다. 발송 완료 전에 시험이 중단되면 Mock 영수증 파일 수, Kafka 발행 및 DB 영수증 커밋 묶음 수, 마지막 커밋 수락 시각을 남긴다. [측정 자료](experiments/s9-local-prepared-campaign-api-1m-2026-12-10.json)

## AWS가 필요한가

별도 PC/서버가 있으면 AWS 없이도 부하 발생기와 앱을 다른 머신에 배치할 수 있다.
별도 장비가 없다면 첫 선택은 **Mac 부하 발생기 + EC2 한 대의 앱/인프라**다.
AWS 서비스 수를 늘리는 대신 같은 코드를 원격 Linux에서 실행하고 네트워크 경계를 먼저 확인한다.

| 단계 | 구성 | 확인할 내용 | 보장 범위 밖 |
| --- | --- | --- | --- |
| A: 첫 원격 배포 | Mac → SSH 터널 → EC2 한 대의 앱·MySQL·Kafka·HTTP Mock | 원격 기동, 가상 요청의 접수/결과/offset, 네트워크 경유 실패 | 앱 서버 장애 시 서비스 지속, 운영 처리량 |
| B: 서버 안 역할 분리 | 같은 EC2의 API2/Worker2·Redis·HAProxy | Linux에서 기존 S9 구성을 재현하고 공유 quota·파티션 할당 대조 | 별도 앱 호스트 장애 복구 |
| C: 앱 호스트 분리 | 앱 복제본을 별도 EC2에 배치, 공유 인프라의 위치/생존 여부 명시 | 특정 앱 호스트 중단 후 다른 앱의 인수와 신규 처리 | 단일 DB/Kafka/Redis/LB의 고가용성, 멀티 AZ 전체 장애 복구 |

A는 부하 발생기와 앱이 다른 머신에 있는 실험이다. Worker가 여러 호스트에 분산된 실험은 아니다.
C에서 공유 인프라까지 함께 내려가는 호스트와 앱만 내려가는 호스트를 구분해야 한다.
앱 서버를 두 대로 늘려도 공유 인프라의 단일 장애점이 없어지지는 않는다.

## 첫 단계의 실행 형태

Java 21의 native JVM으로 앱과 HTTP Mock을 실행하고 `compose.yml`의 MySQL/Kafka를 같은 EC2에 둔다.
먼저 REALTIME 한 lane, Worker 기본1/활성1/대기2, HTTP Mock 경로의 작은 정상 실험을 준비한다.
앱에는 `--app.provider.mode=HTTP`를 명시해 별도 HTTP Mock을 호출하게 한다.
Redis quota와 여러 JVM은 B에서 기존 [초기화 계약](S6_REDIS_RECOVERY.md)과 [S9 검증](S9_LOCAL_TOPOLOGY.md)을 적용한다.
최초 실험에는 ALB/RDS/MSK/NAT Gateway를 추가하지 않는다.

| 현재 파일 | 원격 실행에 미치는 영향 |
| --- | --- |
| `src/main/resources/application.yml` | 앱은 `127.0.0.1:8080`. native JVM은 같은 호스트의 DB/Kafka에 접속 가능 |
| `src/mockServer/resources/mock-server.yml` | HTTP Mock은 `127.0.0.1:18081`. 별도 Mock JAR 필요 |
| `compose.yml` | DB/Kafka/선택 Redis의 호스트 바인딩 주소가 loopback. 첫 EC2 실행에서 DB와 Kafka의 기동과 접속을 확인 |
| `compose.topology.yml`, `deploy/local/haproxy.cfg` | Docker Desktop용 `host.docker.internal`을 사용. Linux의 native loopback API 접근을 검증한 배포 구성은 아직 없음 |

따라서 A에서는 앱에 직접 터널을 연결한다. B의 Linux용 LB 구성은 별도 구현·검증 대상으로 남긴다.
컨테이너 안에 앱을 넣으면 `127.0.0.1`과 Kafka advertised listener가 가리키는 대상이 달라지므로
이 native JVM 계획을 컨테이너 앱 배포에 그대로 적용하지 않는다.

EC2의 보안 그룹은 SSH22를 사용자의 공인 IP `/32`에 허용하는 형태로 계획한다.
앱/DB/Kafka/Redis/Mock 포트를 인터넷에 추가 공개하지 않고 현재 loopback 구성을 유지한다.
[AWS의 접속 규칙](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/security-group-rules-reference.html)을 근거로 한다.
이 프로젝트는 아직 공개 API용 인증·TLS를 구현하지 않았다.

Mac의 접속 예시는 다음과 같다. 주소와 로그인 계정은 실제 EC2 정보로 바꾸고 키는 로컬 SSH 설정에서 관리한다.
예시 주소는 예약된 `.invalid` 도메인이며 실제 접속 대상이 아니다.

```bash
ssh -NT \
  -L 127.0.0.1:18000:127.0.0.1:8080 \
  -L 127.0.0.1:18001:127.0.0.1:18081 \
  -o ExitOnForwardFailure=yes \
  -o ConnectTimeout=10 \
  -o ServerAliveInterval=30 \
  -o ServerAliveCountMax=3 \
  lab-user@ec2.example.invalid
# 별도 터미널, 실제 서버 기동·터널 연결 후:
curl --connect-timeout 2 --max-time 5 -fsS http://127.0.0.1:18000/actuator/health
```

[OpenSSH의 `-L`/`-N` 설명](https://man.openbsd.org/ssh.1)에 따른 로컬 포워딩이다.
Mac의 18000과 18001은 API와 Mock의 터널 입구다. 로컬 S9 LB가 같은 포트를 사용 중이면 먼저 충돌을 해결한다.
터널을 통한 지연에는 인터넷·암호화·포워딩 비용이 포함된다. S8의 같은 PC 처리량과 직접 비교해 성능 효과를 확정하지 않는다.
`ExitOnForwardFailure`는 포워딩 설정 실패를 검사하며 원격 앱의 health 성공을 대신하지 않는다.

## A 단계 실행 전에 정할 입력

- AWS 계정, 리전, 실험에 사용할 총예산/시간과 정리 시점.
- EC2 OS·CPU 아키텍처·메모리·디스크. 기존 컨테이너/JVM의 메모리를 합산하고 실제 사용량을 측정한 뒤 규격을 정한다.
  작은 인스턴스나 무료 사용량으로 전체 구성이 충분하다고 가정하지 않는다.
- 로그인 계정·키를 둔 로컬 경로·허용할 Mac 공인 IP. 비밀키나 인증 토큰을 저장소/채팅에 복사하지 않는다.
- 새 실험용 DB/토픽/group/volume과 배포 SHA/JAR SHA. 현재 Mac의 데이터/예산을 덮어쓰지 않는다.

EC2 실행 시간 외에 EBS, 공인 IPv4, 데이터 전송을 비용 계산에 포함한다.
인스턴스를 정지해도 EBS 등의 비용이 남을 수 있다.
[EC2 상태별 과금](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-instance-lifecycle.html)과
[VPC 공인 IPv4 요금](https://aws.amazon.com/vpc/pricing/)을 확인하고 실제 선택한 리전/규격으로 견적을 정한다.
실험 종료 시 필요한 원본을 먼저 보존하고 인스턴스·볼륨·스냅샷·IP의 보유/정리 결과를 확인한다.

## A 단계 실행 절차

Java 21과 Docker Compose가 설치된 Linux 실험 서버를 준비한다. Mac의 저장소에서 아래 명령으로 앱과 HTTP Mock JAR를 만든다.
배포 대상 소스의 Git SHA, 두 JAR의 SHA-256, 서버 규격과 Java/Docker/Compose 버전을 실험 기록에 남긴다.
`compose.yml`, `.env.example`과 아래 두 JAR를 SSH로 서버의 전용 디렉터리에 복사하고 서버에서 두 JAR의 SHA-256이 일치하는지 확인한다.

```bash
./gradlew --no-daemon bootJar mockServerJar
git rev-parse HEAD
shasum -a 256 build/libs/notification-lab-0.3.0-SNAPSHOT.jar \
  build/libs/notification-lab-0.3.0-SNAPSHOT-http-mock.jar
```

서버의 전용 디렉터리에서 `.env.example` 형식으로 `.env`를 준비한다. 이번 실험의 비밀번호에는 각각 다른 임의의 16진수 문자열을 사용하고 파일 권한은 600으로 둔다. 예를 들어 OpenSSL에서 `openssl rand -hex 24`로 생성할 수 있다.
DB와 Kafka는 새 볼륨이 생성되는 Compose 프로젝트에서 기동한다. 기존에 이 프로젝트 이름을 사용했다면 이번 실험에 새 이름을 지정하고 아래 명령 전체에서 동일한 이름을 사용한다.

```bash
docker compose -p notification-remote-smoke up -d --wait --wait-timeout 180 mysql kafka
```

같은 디렉터리의 서버 터미널 두 개에서 각각 실행한다.

```bash
java -Xmx512m -jar notification-lab-0.3.0-SNAPSHOT-http-mock.jar
```

```bash
set -a
. ./.env
set +a
java -Xmx512m -jar notification-lab-0.3.0-SNAPSHOT.jar --app.provider.mode=HTTP
```

Mac에서 위 SSH 명령으로 두 포트를 연결한 뒤 합성 알림을 접수하고 Mock 집계를 읽는다.
실험 중 이 앱과 Mock에 다른 요청을 보내지 않아야 집계가 이번 실행만 반영된다.
첫 실행은 20건으로 하고, 확인이 끝나면 100건을 별도로 실행한다. 요청은 순차 전송하며 요청당 소켓 제한은 5초다.
도구는 20건 이하에 60초, 21~100건에 120초의 실행 예산을 적용한다.

```bash
mkdir -p build/reports/remote-smoke
python3 scripts/remote_smoke.py --count 20 --report build/reports/remote-smoke/aws-20.json
# 20건 검증 및 아래 Kafka 대조 후
python3 scripts/remote_smoke.py --count 100 --report build/reports/remote-smoke/aws-100.json
```

[검증 도구](../scripts/remote_smoke.py)는 HTTP 202 접수, 같은 키의 HTTP 200 재응답, 다른 본문의 HTTP 409,
DB에 저장된 알림 결과와 단일 시도 이력, HTTP Mock 요청·수락 집계를 확인한다.
결과 파일에는 진행 단계, 확인된 건수, 소요 시간과 실패 이유가 남는다. 오류나 timeout 뒤에는 DB·Mock·Kafka 상태를 먼저 확인한다.
실패 때 알려지지 않은 접수 결과가 있을 수 있고, 스크립트를 새로 실행하면 새 멱등 키를 사용한다.

Kafka는 각 실행 전후 서버에서 아래 명령으로 별도 대조한다. 요청 토픽의 파티션별 끝 오프셋 증가량 합이 실행 건수와 같아야 한다.
메시지가 있는 모든 요청 파티션에서 소비 그룹의 커밋값이 끝 오프셋에 도달했는지 확인한다.
비어 있는 파티션은 끝 오프셋 0과 커밋 미생성(`-`)을 허용한다. 새 환경에서 Retry/DLQ의 끝 오프셋은 계속 0이어야 한다.
HTTP 확인 직후 커밋이 진행 중이면 잠시 뒤 다시 조회하고 결과를 함께 보존한다.

```bash
docker compose -p notification-remote-smoke exec -T kafka \
  /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9094 \
  --topic 'notification\.requested\.v1(\.retry|\.dlq)?'
docker compose -p notification-remote-smoke exec -T kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9094 \
  --describe --group notification-worker-v1
```

20건·100건 단계는 네트워크를 경유한 접수와 정합성 확인에 사용한다. 10만 건·10분 목표는 캠페인 발송 구간을 별도로 측정한다.
정상 경로 검증 뒤에 SSH 터널 중단, 앱 프로세스 중단, 호스트 중단을 독립된 실험으로 진행한다.
결과와 서버 로그를 보존한 후 앱과 Mock을 종료하고 전용 Compose 프로젝트를 `down`한다.

이전 로컬 설정 해석과 원격 CI 증거는
[검증 기록](experiments/s9-remote-ci-and-deployment-preparation-2026-11-06.json)에 별도로 남긴다.
현재 소스172개/구성23개는 기준과 같고 Compose2개는 서비스 생성 없이 설정을 해석했다.
이전 기록 시점에는 SSH 예시를 `ssh -G`와 `sh -n`으로 검사했다. 2026-11-17에는 위와 같이 실제 터널을 열어 검증했다.
`./gradlew --no-daemon --console=plain test`는7초/종료0이지만 test가 `UP-TO-DATE`여서 새 JUnit 실행은0개다.
이를 앞선 원격398개 통과에 더하지 않는다.
