# 진행 기록

아래 기록은 실행 당시의 도구와 명령을 보존한다. 현재 빌드/실행 명령은 README의 Gradle Wrapper 기준을 따른다.

## 2026-10-13: S0 계획 + S1 동기식 Mock 기준선

### 작성됨

- Java 21 / Spring Boot 3.5.16 / Maven 프로젝트
- PushProvider 분리, 지연/성공/일시 실패/영구 실패 설정
- 단건 요청과 조회 API, 입력 검증, 루프백 바인딩
- 최대 건수가 제한된 메모리 저장소
- 처리 시도/결과/시간 메트릭, health와 Prometheus
- 단위 테스트와 Spring HTTP 계층 통합 테스트
- PLAN.md / README.md / AGENTS.md

### 검증

- Java: Temurin 21.0.12.1. Maven: 3.9.11. Spring Boot: 3.5.16.
- `mvn test`: **18개 통과 / 실패 0 / 오류 0 / 스킵 0**.
  - MockPushProviderTest: 4개
  - NotificationServiceTest: 5개
  - InMemoryNotificationStoreTest: 3개 (동시 100건 중 최대 10건만 저장되는 테스트 포함)
  - NotificationApiTest: 5개
  - NotificationFailureApiTest: 1개
- Maven Wrapper 생성 완료 (wrapper 3.3.4 / Maven 3.9.11).
- executable JAR 패키징 성공. 패키징 단계는 직전 테스트를 재실행하지 않기 위해 `-DskipTests`로 수행.
- JAR를 실제 HTTP 서버로 실행해 POST 201 / GET 200 / 잘못된 요청 400 / 없는 ID 404 검증.
- `/actuator/health`, `/actuator/prometheus`와 실제 발송 시도/성공 메트릭 확인.
- `/actuator/env`는 404로 비노출 확인.
- smoke 서버 정상 종료, graceful shutdown 완료 로그 확인. 진행 중 대량 작업의 종료/복구 실험은 아직 아님.
- Docker/MySQL/Kafka 통합 테스트와 부하 테스트는 **아직 수행하지 않음**.

### 검증 중 조정

- 작업 환경의 표준 프록시/시스템 인증서 저장소를 사용해 Maven 의존성을 내려받음. TLS 검증을 끄지 않음.
- 이 테스트는 실제 객체/수제 fake만 사용하므로 불필요한 Mockito 의존성을 제외. JVM self-attach에 의존하지 않도록 함.
- 테스트 컨텍스트에서 Prometheus 검증을 위해 AutoConfigureObservability를 명시.
- 입력 오류에서 수신자/본문을 노출하지 않도록 공통 예외 응답 추가.

S0/S1 완료. 이번 검증은 동기식 Mock 기준선에 한정하며 비동기 시스템의 신뢰성을 증명하지 않는다.

### 현재 보장하지 않는 것

영속성, 메시지 전달 보장, 실제 푸시, 멱등 요청, 재시도, Kafka 처리량.
동기 Mock 기준선을 곧바로 운영 비동기 시스템이라고 표현하지 않는다.

### 다음 작업

S2: MySQL Compose 구성 -> Flyway 스키마 -> 저장소 교체 -> 실제 MySQL에서 재시작/롤백 검증.
Docker 가용성을 먼저 확인하고, 없으면 Testcontainers 통과를 주장하지 않는다.

## 2026-10-13: 커밋 및 PR 규칙 반영

### 변경

- `CONTRIBUTING.md`: Conventional Commits + 한글 설명, 논리적 커밋 단위, 검증과 성능 측정 기록 규칙.
- `main` + 작업 브랜치, 작은 PR + Squash merge 방식 문서화.
- `.github/pull_request_template.md`: 목적/변경/검증/한계/호환성 체크리스트.
- `AGENTS.md`에 규칙 문서 참조를 추가하고, README에 문서 링크 추가.
- 애플리케이션 코드와 의존성은 변경하지 않음. S2 구현은 아직 시작하지 않음.

### 검증 및 원격 반영 상태

- 기존 자동 테스트 재실행: **18개 통과 / 실패 0 / 오류 0 / 스킵 0** (`mvn test`, Java 21 / Maven 3.9.11).
- 이번 실행은 작업 환경용 프록시/인증서 설정을 적용한 Maven으로 수행했다. 일반 개발 환경의 실행 명령은 `./mvnw test`이다.
- 문서 5개의 로컬 링크/코드 블록/줄 끝 공백 검증 통과. 수정 대상 밖의 기존 파일 30개는 이전 배포 ZIP과 바이트 단위로 동일함을 확인했다.
- 사용자 지정 원격: `https://github.com/tiemo0708/Notification-Lab.git`.
- 이 변경 시점에는 작업 폴더가 Git 저장소로 초기화되지 않았고, GitHub 연결이 미설치 상태임.
- Git 초기화/커밋/원격 푸시/PR 생성/병합은 아직 수행하지 않음.
- GitHub Actions와 브랜치 보호는 문서화만으로 설정되지 않으며, 이번 작업에서 설정하지 않음.

## 2026-10-13: macOS 환경 재검증 및 초기 Git 등록

- 작업 폴더: `/Users/jinhyeon/notification-lab`. 필수 문서와 S1 소스/테스트 파일 확인.
- Git 작성자: `JinHyeon <tiemo0708@naver.com>` (기존 설정 사용).
- GitHub CLI의 `tiemo0708` 인증 및 지정 저장소의 push 권한 확인.
- 원격 조회: `git ls-remote`에 참조가 없고 GitHub commits API가 빈 저장소(HTTP 409)임을 확인. 보존할 기존 원격 커밋 없음.
- 작업 브랜치: `feat/s1-mock-api`. 초기 프로젝트와 작업 규칙을 하나의 논리적 커밋으로 등록.
- `./mvnw test`: **18개 통과 / 실패 0 / 오류 0 / 스킵 0**.
- 실행 환경: macOS 15.7.7 / arm64, Amazon Corretto 21.0.6, Maven Wrapper의 Maven 3.9.11, Spring Boot 3.5.16.
- Maven 캐시 쓰기와 네트워크 접근을 허용한 실행에서 검증. TLS 검증을 끄거나 프로젝트 의존성을 변경하지 않음.
- 비밀정보 패턴과 포함 파일 확인. `target/` 등 빌드 산출물은 커밋에서 제외.
- 이번 실행에서는 실제 서버 smoke test, Docker/MySQL/Kafka 통합 및 부하 테스트를 재실행하지 않음. 이전 환경의 검증 기록과 구분.
- 초기 커밋 `7bd347631a978144c180680180e57c5c597d227f` 생성 및 `git push -u origin feat/s1-mock-api` 성공. 이후 `git ls-remote`로 원격 브랜치와 로컬 커밋 해시 일치 확인.
- 빈 저장소의 첫 브랜치 푸시로 GitHub 기본 브랜치가 `feat/s1-mock-api`로 설정됨. `main`은 아직 없으며, CONTRIBUTING.md의 목표 구조로 전환하는 작업은 이번 요청에서 수행하지 않음.
- S2는 시작하지 않음. force push, PR 생성, 병합 및 GitHub 설정 변경은 수행하지 않음.

## 2026-10-13: 개인 개발 운영 규칙과 CI 준비

- 기존 `b206023` 이력에서 로컬 `main` 생성. 기존 S1 브랜치와 커밋은 보존.
- `CONTRIBUTING.md`: main 직접 개발, 작업 브랜치/PR 선택, 사용자 검토 후 푸시 방식으로 변경.
- Java/테스트/DB/API 최소 컨벤션과 `.editorconfig` 추가. S2의 HTTP 201 유지와 S3의 202 전환을 명확히 구분.
- `.github/workflows/test.yml`: push/PR에서 Java 21 + Maven Wrapper 테스트 실행. 공식 checkout/setup-java v5 커밋에 고정.
- `./mvnw --batch-mode --no-transfer-progress test`: 기존 **18개 통과 / 실패 0 / 오류 0 / 스킵 0**.
- 사용자 검토 전이므로 푸시/원격 기본 브랜치 변경은 대기. CI 원격 실행 및 브랜치 보호 설정은 아직 수행하지 않음.

## 2026-10-13: S2 MySQL 영속화 — 로컬 검증 완료, 푸시 검토 대기

### 구현

- Spring JDBC + MySQL 저장소를 기본으로 사용. `memory` 프로필로 S1 비교 실행 가능.
- PROCESSING 생성 커밋 -> 트랜잭션 없는 Mock 호출 -> 결과 커밋 -> HTTP 201.
- Flyway V1: notification/outbox_event, PK/FK/유니크/CHECK 제약과 상태/시간 복합 인덱스.
- Outbox는 스키마만 준비. API의 Outbox 저장/발행, Kafka, HTTP 202는 S3에서 구현.
- Compose: MySQL 8.4.8, loopback 바인딩, named volume, healthcheck, 메모리 상한.
- 기존 로컬 SSH 터널이 13306을 사용 중이어서 기본 MySQL 포트는 13316으로 선택.
- 연결 풀 상한 8, 연결 대기 3초. DB/트랜잭션 오류는 세부 데이터 없이 503으로 응답.
- README와 `docs/S2_PERSISTENCE.md`에 실행, 스키마, 실패 상태, 트랜잭션 경계와 한계 기록.

### 실제 검증

- 환경: macOS arm64 / Amazon Corretto 21.0.6 / Maven 3.9.11 / Docker Engine 27.5.1 / Compose 2.32.4.
- Spring Boot 3.5.16, BOM 관리 Flyway 11.7.2 / Testcontainers 1.21.4 / MySQL Connector/J 9.7.0.
- `./mvnw --batch-mode --no-transfer-progress test`: **32개 통과 / 실패 0 / 오류 0 / 스킵 0**.
  - 기존 단위/메모리 HTTP 테스트: 18개.
  - `MySqlNotificationTest`: 실제 MySQL 8.4.8 + HTTP 서버로 14개.
  - 앱 재시작 후 동일 결과, 한글/이모지/시간 보존, Flyway 중복 적용 방지.
  - DB 커밋 이후 트랜잭션 없이 공급자 호출, 중복 PK 동시 삽입 차단, 최종 결과 덮어쓰기 방지.
  - 같은 트랜잭션의 알림/Outbox 롤백, UPDATE 롤백, FK/유니크/CHECK/JSON 제약과 인덱스 구성.
  - 저장/연결 실패 503과 오류 상세 비노출, 결과 저장 실패 후 PROCESSING 유지 및 자동 재시도 부재.
- `./mvnw --batch-mode --no-transfer-progress -DskipTests package`: 실행 JAR 패키징 성공. 직전 테스트를 반복하지 않음.
- 별도 검증용 Compose 프로젝트에서 JAR 실제 기동: POST 201, GET 200, health UP, Prometheus 확인.
- 앱 종료 -> `docker compose down`(volume 보존) -> `up -d --wait` -> 앱 재기동 후 같은 알림 응답 일치 확인.
- `127.0.0.1:13316` 바인딩 확인. 이번에 생성한 검증용 컨테이너/volume/임시 비밀번호 파일 정리 완료.
- 기존 다른 프로젝트의 컨테이너와 SSH 터널은 변경하지 않음.
- POM XML, 문서 로컬 링크/코드 블록, diff 공백 검사 통과. 빌드 산출물과 비밀번호는 커밋에서 제외.

### 검증 중 조정과 한계

- MySQL CHECK 위반은 Spring의 예외 하위 타입에 의존하지 않고 실제 MySQL 오류 코드(3819)를 검증하도록 조정.
- 장애 주입용 trigger DDL은 임시 테스트 컨테이너의 root로 실행하며 앱 사용자의 권한이나 MySQL 보안 설정은 확대하지 않음.
- 초기 DB 저장과 결과 저장은 별도 커밋. 중간 종료 시 PROCESSING이 남고 자동 복구하지 않는다.
- 요청 멱등성, 재시도, Outbox/Kafka 처리, 부하/성능, DB 고가용성 검증은 미구현/미실행.
- 로컬 main에서 구현과 검증 완료. 사용자 검토 후 푸시 및 GitHub 기본 브랜치 main 지정 예정.
- GitHub Actions는 파일만 준비했으며 원격 실행 결과는 아직 없음. PR/병합/force push는 수행하지 않음.

다음 구현은 S3이며, 이번 작업에서는 시작하지 않는다.

## 2026-10-13: Maven에서 Gradle로 전환 — 로컬 완료, 푸시 검토 대기

### 변경

- 사용자가 익숙한 Gradle로 빌드 도구를 전환. Java 21 / Spring Boot 3.5.16 / 프로젝트 0.2.0-SNAPSHOT 유지.
- `build.gradle`/`settings.gradle`의 Groovy DSL과 Gradle Wrapper 8.14.5 도입.
- Spring Boot BOM을 `enforcedPlatform`으로 사용해 기존 관리 의존성 버전 유지. Mockito 제외도 유지.
- Gradle JUnit Platform 실행을 위한 launcher 의존성을 테스트 런타임에 명시.
- `pom.xml`, Maven Wrapper 스크립트와 설정 제거. 과거 커밋의 Maven 이력과 당시 검증 기록은 보존.
- CI는 Gradle 캐시와 `./gradlew --no-daemon --console=plain build`로 변경. 테스트와 실행 JAR를 함께 확인.
- README/AGENTS/CONTRIBUTING/PLAN/S2 문서의 현재 실행 명령 및 보고서/산출물 경로 갱신.
- `.gradle/`, `build/`를 Git에서 제외. 이전 `target/` 산출물의 제외도 유지.

### 실제 검증

- 공식 배포 ZIP SHA-256을 Wrapper에 설정하고 Wrapper JAR도 Gradle 공식 체크섬과 일치 확인.
- `./gradlew --no-daemon --console=plain clean build`: **32개 통과 / 실패 0 / 오류 0 / 스킵 0**, 실행 JAR 생성 성공.
- 실제 MySQL Testcontainers 14개와 기존 단위/메모리 HTTP 테스트 18개를 모두 재실행.
- `src/` 아래 애플리케이션·테스트·리소스 28개 파일은 전환 전과 SHA-256이 동일.
- Maven/Gradle 실행 JAR 내 런타임 라이브러리 54개의 파일명과 내용 SHA-256이 모두 동일.
- Gradle 실행 JAR의 memory 프로필을 임시 loopback 포트로 기동해 POST 201 / GET 200 / health UP / Prometheus 확인 후 종료.
- 실제 MySQL에 연결한 앱의 재시작 후 조회는 위 14개 테스트에서 재검증. DB 컨테이너 재생성/volume 보존 smoke는 이전 S2에서 검증했으며 이번 전환에서는 반복하지 않음.
- 문서 로컬 링크/코드 블록, workflow YAML, diff 공백 검사 통과.
- macOS에서 검증했으며 Windows `gradlew.bat` 실행과 원격 GitHub Actions는 미실행.
- 사용자 검토 전이므로 푸시 및 원격 main 기본 브랜치 지정은 계속 대기. S3 미시작.

선택 근거: [Spring Boot 3.5 빌드 도구 호환 범위](https://docs.spring.io/spring-boot/3.5/system-requirements.html),
[BOM 의존성 관리](https://docs.spring.io/spring-boot/3.5/gradle-plugin/managing-dependencies.html),
[Gradle Wrapper 검증 방법](https://docs.gradle.org/current/userguide/gradle_wrapper.html).

## 2026-10-14: main 푸시와 기본 브랜치 전환

- 사용자 승인으로 로컬 main의 개인 개발 규칙/CI, S2 MySQL, Gradle 전환 커밋을 함께 푸시.
- 원격 main과 HEAD 모두 `c95a444b19d4454f52a2731d76dc93d147cc5183` 일치 확인.
- GitHub 기본 브랜치를 `main`으로 변경. 기존 `feat/s1-mock-api`와 이력은 보존.
- [GitHub Actions 실행 38436621291](https://github.com/tiemo0708/Notification-Lab/actions/runs/38436621291): **success** 확인.
  해당 c95a444의 Gradle build/기존 32개 테스트에 대한 결과이며 이후 S3 코드의 원격 검증은 아니다.
- force push, PR/병합, 브랜치 보호 변경은 수행하지 않음.
- 커밋은 작은 논리적 변경마다 로컬에 쌓고, 검증된 단계의 커밋들을 사용자 검토 후 일괄 푸시하는 방식을 CONTRIBUTING에 명시.

## 2026-10-14: S3 Outbox + Kafka — 로컬 구현 및 정합성 검증

### 구현

- 기본 POST를 HTTP 202 + QUEUED로 변경. notification/Outbox를 같은 DB 트랜잭션으로 저장.
- S1 `memory`, S2 `sync` 비교 프로필은 HTTP 201 동기 동작 유지.
- V1 SQL은 보존하고 V2 migration으로 상태/CHECK/Relay와 Worker lease/token 추가.
- Kafka 4.0.2 공식 이미지, 단일 KRaft broker, 파티션 3/복제본 1. loopback 기본 19092, named volume.
- Relay: 짧은 DB 선점 -> 트랜잭션 없는 publish -> future ACK -> token 조건 PUBLISHED 업데이트.
- 선점 30초, 실패 backoff 1~60초, 최대 10회 후 FAILED 보존. producer 내부 retry도 3회로 제한.
- Worker: concurrency 1/max.poll.records 1, 원자적 DB 선점, 트랜잭션 밖 Mock 호출, 결과 커밋 후 RECORD offset 커밋.
- DB/이벤트 오류는 컨슈머 중지. 미완료 offset을 성공 처리하지 않음. 완료 결과 재소비 시 Mock 재호출하지 않음.
- Outbox 미발행/FAILED/최고 age, consumer committed lag, sample age/Worker running 지표 추가. 수집 오류는 NaN.
- README, S3 상세 문서, PLAN, 개발 규칙을 현재 동작과 배치 푸시 방식에 맞춰 갱신.

### 실제 자동 검증

`./gradlew --no-daemon --console=plain build reconciliationTest` 성공.

- 일반 테스트 **43개 통과 / 실패 0 / 오류 0 / 스킵 0**.
  - 기존 32개 회귀 테스트.
  - S2 결과가 들어 있는 V1 DB에 V2를 적용하고 결과/시간/ID 보존 확인 1개.
  - 실제 MySQL/Kafka를 사용하는 S3 검증 10개: 원자적 접수/롤백, 선점 경합/만료/token fencing,
    ACK 전 PUBLISHED 금지, 발행 실패 backoff/최대 횟수, 처리 후 offset/완료 replay,
    결과 저장 실패 시 offset 보존 및 복구, Worker stale token 거절, 공급자 실패 결과, 잘못된 이벤트 중지.
  - ACK 지연과 발행 예외 타이밍은 제어 가능한 KafkaTemplate fake로 검증. 나머지 Kafka 소비/offset 흐름은 실제 브로커 사용.
- 별도 1만 건 정합성 실험 **1개 통과 / 실패 0 / 오류 0 / 스킵 0**.
  - HTTP 접수 10,000 = DB 알림 10,000 = Mock 수락 10,000 + 실패 0 + 대기 0.
  - Outbox 10,000 / PUBLISHED 10,000 / 미발행 0, provider 시도 10,000, committed offset 합계 10,000, lag 0.
  - 실험 구간 **158.122초**, 정상 종료한 실행 1회. 성능 비교/운영 처리량으로 해석하지 않음.
  - HTTP 동시성 8(각 작업 1,250건), 실제 Mock SUCCESS/지연 0ms, Worker 1, 파티션 3, DB 풀 8.
  - Apple M4 10코어 / RAM 16GiB / Docker 할당 10 CPU·8,217,575,424 bytes / macOS 15.7.7 arm64.
  - Amazon Corretto 21.0.6, Gradle 8.14.5, Boot 3.5.16, Spring Kafka 3.3.16, kafka-clients 3.9.2, MySQL 8.4.8.
  - [명령·환경·결과와 원본 요약 출력](experiments/s3-reconciliation-2026-10-14.json) 보존.
- 실행 JAR `build/libs/notification-lab-0.3.0-SNAPSHOT.jar` 생성 성공.

### 검증 중 수정과 한계

- 첫 1만 건 실험 도중 Relay 조회의 전체 스캔/filesort를 확인해 해당 테스트 실행을 중단.
  중단된 실행은 통과나 변경 전 성능 기준으로 계산하지 않았다.
- 상태별 한 건 조회로 수정한 뒤 전체 빌드/실험 재실행. 실제 EXPLAIN에서 기존
  `idx_outbox_status_available`의 range/Using index condition 사용 확인. 성능 개선 비율은 주장하지 않음.
- 초기 Compose smoke에서 Kafka volume 권한 오류 확인. 이미지 안의 appuser 소유 경로
  `/var/lib/kafka/data`로 수정. Testcontainers 성공만으로 Compose 성공을 주장하지 않음.
- BOM의 Flyway 11.7.2는 MySQL 8.4 관련 지원 버전 경고를 출력한다. 실제 migration/업그레이드/제약 검증은 통과했으며 경고를 숨기거나 BOM을 임의로 바꾸지 않았다.
- FAILED Outbox는 수동 조사 필요. 공급자 성공과 DB 결과 저장 사이 종료 시 외부 호출 중복 가능.
- 브로커 실제 중단/프로세스 강제 종료/rebalance/다중 인스턴스 실험, 운영 HA, API 멱등성/Retry/DLQ는 미검증 또는 다음 단계.
- S3는 로컬 검증 결과이며 사용자 검토 전에는 푸시하지 않는다. 원격 CI 성공은 위 c95a444까지만 해당.

### 최종 Compose / 실행 JAR 확인

- volume 경로 수정 후 별도 `notification-lab-s3-check` Compose 프로젝트와 임시 비밀번호/포트로 재실행 성공.
- POST **202 QUEUED** -> GET **PROVIDER_ACCEPTED**, health UP 확인.
- Kafka 토픽의 실제 **파티션 3개 / replication factor 1** 확인.
- 앱 종료 -> MySQL/Kafka 컨테이너 제거(volume 보존) -> 재생성 -> 앱 재시작 후 기존 알림 응답 완전 일치.
- 재시작한 Worker의 running 지표 1 확인. 진행 중 강제 종료/불완전 처리 복구 전체를 검증한 것은 아님.
- 검증용 컨테이너·volume·네트워크·임시 비밀번호 파일 정리 완료. 다른 프로젝트 자원은 변경하지 않음.
- 최종 diff 공백, Markdown 로컬 링크/코드 블록, YAML/결과 JSON 검사 완료. 비밀정보/빌드 산출물 제외.

S3 로컬 완료. 다음은 S4의 API Idempotency-Key 정책/원자적 중복 방지부터 진행한다.
이번 요청에서는 S4를 시작하지 않는다.


## 2026-10-14: S4 첫 단계 — API 멱등성 로컬 완료

### 범위와 변경

- PLAN의 다음 한 항목인 API Idempotency-Key 정책 구현. S4 전체 완료가 아니며 공급자 재시도/Retry topic/DLQ는 시작하지 않음.
- 선택적 키: 최초 202, 같은 키/같은 recipientId·title·body는 기존 알림의 현재 상태와 Location을 200으로 재사용.
- 같은 키의 다른 내용은 409, 잘못된 값/복수 헤더는 400. 키 없는 요청은 계속 독립적인 202 접수.
- 키는 대소문자 구분 ASCII `[A-Za-z0-9._:-]` 1~128자. 현재 로컬 API 전체 범위, 알림 행 보존 동안 유지하며 TTL 없음.
- V1/V2 SQL은 보존. V3에서 nullable VARBINARY(128) 컬럼과 유니크 제약 추가.
- 키/알림/Outbox를 같은 트랜잭션에서 저장하고, 중복 INSERT 롤백이 끝난 후 기존 행 조회/필드 비교.
- 호출자 트랜잭션의 오래된 snapshot을 피하도록 외부 접수 서비스에서 NOT_SUPPORTED로 경계 분리.
- 다른 DB 중복 오류를 키 재사용 성공으로 바꾸지 않음. 별도 캐시/분산락/자동 무한 재시도 없음.
- sync/memory 비교 프로필은 키 헤더를 400으로 거절하며 헤더 없는 201 동작 유지.
- [S4 멱등성 정책](S4_IDEMPOTENCY.md), README, PLAN 갱신.

### 실제 검증

- `./gradlew --no-daemon --console=plain build`: **54개 통과 / 실패 0 / 오류 0 / 스킵 0**, 실행 JAR 생성 성공.
- 기존 43개 회귀 검증 + 신규 11개(실제 MySQL/Kafka/HTTP 멱등성 10개, memory 프로필 헤더 거절 1개).
- 같은 키/같은 요청은 JSON 속성 순서·직렬화 차이에 영향 없이 기존 ID 재사용.
- recipientId 대소문자, title 공백, body 변경을 각각 충돌 처리. 오류 응답에서 키/본문 상세 비노출.
- 8개 동시 동일 요청: 최초 접수 1건 + 재사용 7건, 알림/Outbox 각각 1행.
- 8개 동시 상충 요청(내용별 4개): 202 한 건, 200 세 건, 409 네 건, 알림/Outbox 각각 1행.
- Outbox 중복 오류 강제 주입: 503, 키/알림 전체 롤백. 같은 키로 정상 재시도 후 한 번만 접수.
- 처리 완료 -> 앱 재시작 -> 같은 키 요청: 기존 PROVIDER_ACCEPTED 결과 조회, 새 이벤트/Mock 호출 없음.
- 키 없는 요청, 키 대소문자·128자 경계·129자 거절, 빈 값/잘못된 문자/복수 헤더, 잘못된 payload 후 키 재사용 확인.
- 상위 트랜잭션이 과거 snapshot을 가진 경우에도 커밋된 기존 접수 결과를 올바르게 읽는지 확인.
- 기존 데이터가 있는 V1 DB의 후속 migration 적용 및 결과 보존도 회귀 테스트에서 통과.
- 이번에는 1만 건 실험 및 Compose 컨테이너 재생성 smoke를 재실행하지 않음. 이전 S3 결과와 구분.
- S3/S4의 새 원격 CI 실행은 없음. 마지막 원격 성공은 c95a444의 S2/Gradle 빌드이다.

### 남은 작업

API 접수 중복 방지를 외부 발송 exactly-once로 표현하지 않는다.
다음 구현은 S4 작업 식별자/원자적 상태 관리와 공급자 재시도 정책이다.
이번 변경은 로컬 커밋으로 보관하며 기존 S3 커밋과 함께 사용자 검토 후 푸시한다.

## 2026-10-14: S4 두 번째 단계 — 발송 작업/시도 이력 로컬 완료

### 범위와 변경

- 요청당 가상 대상 하나에 영속 taskId 부여. 실제 디바이스 등록/여러 대상 fan-out은 미구현.
- notification/작업/Outbox를 원자적으로 접수. 같은 알림의 작업 중복은 DB 유니크 제약으로 거절.
- Worker 선점과 시도 번호/STARTED 이력을 함께 저장하고, 공급자 호출은 트랜잭션 밖에서 수행.
- 완료 결과와 이력을 같은 트랜잭션으로 저장. 이전 토큰의 결과 덮어쓰기 차단 및 완료 replay 시 재호출 방지 유지.
- lease 만료 복구는 최초 선점 포함 기본 3회(설정 1~10, 접수 시 고정). 만료된 이전 시도는 UNKNOWN으로 기록.
- 마지막 lease 만료 후 재소비하면 추가 호출 없이 INTERNAL_FAILURE / ATTEMPTS_EXHAUSTED로 보관하고 offset 처리.
- GET /notifications/{id}/delivery로 taskId/현재 상태/시도 수/상한/이력 조회. 대상·본문·토큰 비노출.
- 새 이벤트 schemaVersion 2에 taskId 추가. Worker는 기존 version 1도 DB 작업 조회로 처리.
- V4에서 기존 비동기 알림에 작업 backfill. 활성 lease의 소유권 보존, 알 수 없는 과거 시작 시각은 NULL,
  완료된 과거 시도는 임의로 복원하지 않음. S2의 Outbox 없는 행에는 작업을 만들지 않음.
- [정책과 업그레이드 절차](S4_DELIVERY_TASKS.md), README, PLAN, 기존 단계 문서 연결 갱신.

### 실제 검증

- 최종 `./gradlew --no-daemon --console=plain build`: **62개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (40초).
- 기존 54개 회귀 + 새 8개 테스트. 실제 MySQL/Kafka/Testcontainers 사용, 실행 JAR 생성 성공.
- 작업 ID의 멱등 키 재사용, DB 유니크/상한 제약, 완료 이벤트 replay 후 동일 이력/Mock 1회 확인.
- 동시 Worker 선점 두 건 중 하나만 성공하며 STARTED 이력/시도 수는 1.
- 세 번의 만료된 선점 이후 복구: UNKNOWN 이력 3개, 상한 소진 상태 저장, 추가 공급자 호출 0, offset 처리.
- 시도 INSERT 실패: 선점/카운터/이력 전체 롤백. 이력 UPDATE 실패: 알림 결과도 롤백, offset 0으로 중지.
- 오류 제거 및 lease 만료 후 재소비: UNKNOWN → 새 시도 PROVIDER_ACCEPTED, 공급자 호출 총 2회로 불확실한 중복 재현.
- schemaVersion 1 처리 성공. version 2의 불일치 taskId는 선점/공급자 호출/offset 커밋 없이 중단.
- 실제 V3 DB에 대기/진행/완료 비동기 행과 S2 행을 넣고 V4 적용: 알림/Outbox 원본 행 완전 보존,
  비동기 작업 3개 및 활성 시도 1개만 생성. 기존 V1 결과의 후속 migration 회귀 검증도 통과.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증 확인.
  원격 기본 브랜치는 main이며 HEAD는 계속 c95a444. 기존 원격 이력은 변경하지 않음.

### 한계와 다음 단계

- 이번에는 1만 건 실험/Compose 재생성 smoke를 재실행하지 않음. 이전 S3 측정 결과를 새 버전의 성능으로 해석하지 않음.
- 새 원격 CI 실행 없음. 로컬 main 커밋으로 쌓고 사용자 검토 후 함께 푸시한다.
- 새 schemaVersion 2를 내보내므로 이전 앱/Worker를 모두 종료한 후 업그레이드해야 한다. 혼합 버전/자동 다운그레이드 미지원.
- UNKNOWN과 상한 소진은 외부 전달 실패 확정이 아니다. 공급자 exactly-once나 실제 호출 횟수 복원을 보장하지 않음.
- 일반 RETRYABLE_FAILURE는 아직 최종 결과. 다음은 공급자 자동 재시도 정책(backoff+jitter)과 Retry topic/DLQ 연결이다.

## 2026-10-14: S4 세 번째 단계 — 일시 실패 지연 재시도 로컬 완료

### 범위와 변경

- PLAN의 오류 분류/최대 횟수/backoff+jitter 항목 구현. 별도 Retry topic/DLQ는 다음 단계로 유지.
- 명시적인 RETRYABLE_FAILURE만 예산 안에서 자동 재시도. 영구 실패와 예상 밖 공급자 예외는 최종 결과로 저장.
- 최초 선점/불확실한 lease 복구/일시 실패 재시도가 같은 전체 예산(기본 3, 허용 1~10)을 사용하며 접수 시 고정.
- 기본 1000ms base/60000ms cap의 지수 backoff + equal jitter. 최초 대기 500~1000ms, 다음 1000~2000ms.
- 결과/시도 이력/WAITING_RETRY/DB 예약 시각/후속 Outbox를 한 트랜잭션으로 저장한 뒤 원본 offset 처리.
- 같은 Kafka 토픽과 기존 Relay의 due 조회를 사용. publish future ACK 후 PUBLISHED 저장 원칙 유지.
- task의 next_attempt_at을 별도 보존해 Relay lease/발행 backoff와 분리하고, delivery 조회에 nextAttemptAt 추가.
- retry_generation으로 이전 이벤트를 판별해 이미 예약된 다음 작업을 앞당기거나 진행 중 lease를 빼앗지 못하게 함.
- 중간 예약은 완료 카운터에서 제외. notification_retry_scheduled_total 추가.
- V1~V4 SQL 보존, V5 추가. 과거 최종 일시 실패를 다시 열지 않으며 새 상태/이벤트 때문에 혼합 버전 실행 미지원.
- [재시도 정책](S4_RETRY_POLICY.md), README, PLAN 및 기존 단계 문서 연결 갱신.

### 실제 검증

- `./gradlew --no-daemon --console=plain build`: **75개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (58초), 실행 JAR 생성 성공.
- 기존 62개 회귀 + 신규 13개(실제 MySQL/Kafka 통합 10개, 정책/설정 단위 3개).
- 일시 실패 후 WAITING_RETRY, completedAt null, 예약/Outbox 동시 저장, 키 재사용 시 현재 상태 반환 확인.
- 앱 종료/재기동 후 예약/이력 보존. due 전에는 발행/호출 없음, due 후 두 번째 시도 성공 및 nextAttemptAt null 확인.
- 연속 일시 실패 3회 후 최종 RETRYABLE_FAILURE, 이력/Outbox 각 3행, 예약 카운터 2/완료 카운터 1.
  이전/최신 이벤트를 재전달해도 추가 호출/예약 없음. 동일 generation 중복 INSERT는 DB가 거절.
- 오래된 이벤트는 대기 중 및 새 시도 처리 중에도 무해한 replay. 강제로 조기 전송한 현재 이벤트는 offset/호출 없이 중단.
- 후속 Outbox INSERT 실패 주입: 상태/시도 결과/예약 전체 롤백, 원본 offset 0. 오류 제거/lease 만료 후 복구 성공.
- 재시도 publish 실패 주입: PENDING/WAITING_RETRY 유지. 저장된 예약으로 원본 offset은 처리됐으며, 발행 복구 후 최종 성공.
- 접수 시 상한 1을 이후 설정 3으로 바꿔도 기존 작업은 추가 호출하지 않음. UNKNOWN 복구와 일시 실패가 하나의 예산을 공유.
- 두 완료 트랜잭션 경합: 하나만 성공하며 후속 Outbox/예약이 중복되지 않음.
- V3 → V4 기존 데이터 검증을 유지하고 V4 → V5 업그레이드를 추가 검증. 과거 최종 RETRYABLE_FAILURE/알림 행 보존.
- 단위 테스트에서 equal jitter 하한/상한/60초 cap, 재시도 분류, 잘못된 횟수/지연 설정 거절 확인.
- Git 작성자 JinHyeon / tiemo0708@naver.com 및 GitHub tiemo0708 인증 확인.
  원격 기본 브랜치 main, HEAD c95a444 유지. 인증 조회는 샌드박스 안에서 실패했지만 keyring 접근 가능한 환경에서 정상 확인.

### 한계와 다음 단계

- 통합 테스트는 저장된 due 시각을 앞당겨 검증한다. 실제 60초 대기/부하 성능을 측정한 결과가 아니다.
- 브로커 실제 중단 대신 publish 실패를 주입했다. 프로세스 강제 종료, rebalance, 다중 인스턴스 복구는 미검증.
- 1만 건 실험/Compose 재생성 smoke는 이번 변경에서 재실행하지 않음. 사용자 로컬 MySQL에는 테스트 migration을 적용하지 않음.
- FAILED 재시도 Outbox는 WAITING_RETRY를 남길 수 있어 수동 조사 대상. DLQ/선택 재발행은 아직 없음.
- 다음 작업은 별도 Retry topic/DLQ와 재발행/원본 offset 관계 검증. S4 전체 완료가 아님.
- 로컬 main에 논리적 커밋으로 보관하며 사용자 검토 전에는 푸시하지 않는다. 새 원격 CI 실행 없음.

## 2026-10-14: S4 네 번째 단계 — Retry 토픽과 DLQ 로컬 완료

### 범위와 변경

- 요청/Retry/DLQ 토픽 분리. 기본 이름은 notification.requested.v1과 그 이름의 .retry/.dlq이며 각각 파티션 3개/복제본 1개.
- 이벤트 타입별 Relay 목적지 지정. 토픽 이름 충돌은 기동 설정 검증에서 거절하며 알 수 없는 타입은 발행하지 않음.
- 기존 Worker 하나가 요청/Retry 두 토픽을 구독. concurrency 1/poll 1건, DLQ 자동 소비/재발송 없음.
- DB due 시각 이후에만 Retry 토픽으로 발행. 예약된 재시도를 기다리느라 새 요청 처리를 멈추지 않음.
- 영구 실패, 재시도 상한 소진, 내부 오류, 마지막 lease 복구 소진에 DLQ Outbox 생성.
  최종 결과/시도 이력/DLQ 인계를 같은 트랜잭션으로 저장한 뒤 원본 offset 처리.
- DLQ에는 이벤트/작업/원본 이벤트 ID, generation, 오류 분류/코드, 시도 수/상한만 포함. 수신자/본문/토큰/예외 원문 제외.
- 유니크 제약과 기존 행 잠금/토큰으로 중복 완료 시 새 DLQ 생성 방지. ACK 후 DB 실패 재발행은 같은 eventId 유지.
- DB/해석 불가 이벤트 오류는 기존처럼 소비 중단. 검증되지 않은 원문을 DLQ로 넘기고 offset을 건너뛰지 않음.
- lag는 요청/Retry 두 토픽 합계로 수정, DLQ 제외. Outbox 지표는 세 종류 모두 포함.
- 스키마 변경 없이 기존 V5 사용. 새 정책은 이후 처리하는 실패에 적용하며 과거 최종 실패를 backfill하지 않음.
- [토픽/DLQ 정책](S4_RETRY_TOPICS_DLQ.md), README, PLAN, 기존 S4 정책 문서 갱신.

### 실제 검증

- 첫 전체 빌드 81개 통과(1분 17초). 이후 lease 복구 DLQ 롤백 검증 및 Kafka 미발행 확인을 보강.
- 최종 `./gradlew --no-daemon --console=plain build`: **82개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (1분 12초).
  테스트는 재실행됐고 변경 없는 실행 JAR 생성 등 4개 작업은 up-to-date였다.
- 기존 75개 회귀 + 신규 7개(실제 MySQL/Kafka 통합 6개, 설정 검증 1개).
- due 전 Retry 토픽 end offset 0, 그동안 새 요청 성공. due 이후 Retry 토픽의 별도 offset 증가/처리 성공.
- Retry 레코드만 미처리 상태로 남겨 lag 1 확인. replay 처리 후 추가 공급자 호출 없음.
- 영구 실패의 실제 DLQ 메시지/키/원인/원본 ID/시도 수 확인, 수신자/본문/토큰 비포함.
  앱 재시작 후 원본 이벤트 replay에서도 공급자 재호출 0, DLQ 행/이벤트 ID 유지, Worker DLQ offset 없음.
- 최종 일시 실패/내부 예외/lease 소진의 DLQ 분류와 원본 generation 확인도 기존 테스트에서 보강.
- DLQ INSERT 실패 주입: 일반 완료와 마지막 lease 복구 모두 상태/이력 전체 롤백, 원본 offset 0.
  오류 제거 후 복구하여 최종 결과/DLQ 영속 인계 성공.
- DLQ publish ACK 대기 중 PROCESSING/published_at null, 원본 offset은 이미 영속 Outbox를 근거로 1.
  future 실패 후 PENDING, 앱 재시작/발행 복구 후 같은 payload를 실제 DLQ에서 조회.
- ACK 후 Outbox PUBLISHED UPDATE 실패 주입: PROCESSING 유지. lease 만료 후 같은 이벤트 2개를 실제 DLQ에서 확인.
  공급자 호출은 1회, DLQ 자동 소비 없음. at-least-once 중복을 숨기지 않음.
- Git 작성자 JinHyeon / tiemo0708@naver.com 및 GitHub tiemo0708 인증 확인.
  원격 기본 브랜치 main/HEAD c95a444 유지. 사용자 로컬 MySQL/IDE 설정과 .env는 변경하지 않음.

### 한계와 다음 단계

- 실제 브로커 중단 대신 publish future 실패를 주입. 프로세스 강제 종료/다중 인스턴스/rebalance는 미검증.
- 1만 건 실험과 Compose 재생성 smoke는 재실행하지 않음. 새 원격 CI 실행 없음.
- DLQ 발행도 최대 10회 한도를 사용하며 FAILED Outbox는 수동 조사. Outbox 발행 실패를 다른 DLQ로 순환시키지 않음.
- 새 Relay 토픽 분류 때문에 기존 앱/Relay/Worker를 모두 종료한 후 업그레이드해야 함. 혼합 버전 실행 미지원.
- 다음 단계는 DLQ 선택 재발행과 원인/시도 이력 기록. S4 전체 완료가 아니며 이번 변경은 로컬 main에 커밋하고 푸시는 보류.

## 2026-10-14: S4 다섯 번째 단계 — DLQ 선택 재발행과 감사 이력 로컬 완료

### 범위와 변경

- GET /dead-letters/{eventId}로 DLQ 발행/실패 상태·작업·재발행 이력 조회.
- POST /dead-letters/{eventId}/redrive로 PUBLISHED DLQ 한 건을 선택 재접수.
  사유 코드와 acknowledgePossibleDuplicate=true 필수. 최초 202/같은 사유 재요청 200/다른 사유 409.
- 원본 알림/작업/시도 이력/멱등 키 보존. 새 notification/task/요청 Outbox를 만들고 원본과 연결한 감사 이력 저장.
- 같은 DLQ/원본에서 자식 하나, 원본 계보 전체 수동 재발행 최대 3회. 새 작업은 원본의 maxAttempts 상속.
- REQUIRES_NEW 트랜잭션으로 호출자의 이전 snapshot에서 분리. source 행 잠금과 DB 유니크 제약으로 동시 중복 방지.
- 신규 접수/Outbox/감사 기록을 원자적으로 커밋하며 Kafka 발행/공급자 호출은 트랜잭션 안에서 수행하지 않음.
- V1~V5 보존, V6에서 dead_letter_redrive 추가. 사유·명시적 확인·시각·source/root/target 연결·회차 보존.
- DLQ 자동 소비/일괄 재발행/내용 수정/이력 삭제 API는 없음. 기존 DLQ offset을 바꾸지 않음.
- [재발행 API와 정책](S4_DLQ_REDRIVE.md), README, PLAN, 기존 S4 문서 연결 갱신.

### 실제 검증

- 첫 빌드 90개 중 1개 실패: 새 migration 보존 assertion이 VARBINARY의 byte[]를 객체 동일성으로 비교함.
  기존 데이터 내용은 같았으며 recursive 내용 비교로 assertion 수정. 실패 실행을 통과로 집계하지 않음.
- 최종 `./gradlew --no-daemon --console=plain build`: **90개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (1분 31초).
  테스트 재실행, 변경 없는 실행 JAR 생성 등 4개 작업 up-to-date.
- 기존 82개 회귀 + 신규 8개(실제 MySQL/Kafka/HTTP 재발행 7개, memory 프로필 비노출 1개).
- 최초 202로 새 ID/작업 생성, 원본 API 멱등 키·실패 상태·시도 이력 유지. 원본 이벤트 replay가 자식 작업을 선점하지 않음.
- 앱 재시작 후 동일 요청 200/동일 감사 응답·Location. 새 작업 성공, 원본 영구 실패 유지, DLQ Worker offset 없음.
- 동시 동일 요청 8건: 202 한 건/200 일곱 건, 알림/작업 각각 총 2개, Outbox 3개, 감사 기록 1개.
- 동시 상충 사유 2건: 202 한 건/409 한 건, 감사 이력과 자식 작업 각각 하나.
- 잘못된 사유/확인 누락/UUID는 400, 없는 ID·다른 타입 이벤트는 404, PENDING/FAILED DLQ는 409. 새 접수 없음.
- 감사 INSERT 및 Outbox INSERT 실패 각각 주입: 503, 새 알림/작업/Outbox/감사 기록 모두 롤백,
  원본 이력 및 offset 보존. 원인 제거 후 같은 이벤트/사유로 202 접수 성공.
- 원본 maxAttempts=1을 새 설정 10에서도 상속. 재실패 계보 3회 후 네 번째 재발행 409,
  작업/시도 총 4개, 감사 기록 3개. 최초 이벤트 재요청은 기존 200 응답으로 유지.
- 오래된 호출자 트랜잭션 snapshot에서도 커밋된 감사 기록을 재사용. 호출자 롤백은 독립 접수를 취소하지 않음.
- V5 → V6에서 기존 알림/작업/Outbox 보존, 감사 테이블 빈 상태로 생성. 기존 V1 이후 upgrade 회귀 검증 통과.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증, 원격 기본 main/HEAD c95a444 확인.
  사용자 로컬 DB/IDE 설정/.env 변경 없음.

### 한계와 다음 단계

- 현재 로컬 API에는 인증된 운영자 신원 기록이 없음. 사유·시각·명시적 확인·대상 관계의 감사 이력만 제공.
- 수동 재발행은 외부에서 이미 수락했을 가능성을 제거하지 않음. UNKNOWN/상한 소진은 전달 실패 확정이 아님.
- 원본 계보 상한은 별도 POST /notifications의 신규 접수까지 제한하는 전역 rate limit이 아님.
- 실제 프로세스/브로커 중단, 다중 인스턴스, 1만 건/Compose 재생성 실험은 이번에 실행하지 않음. 새 원격 CI 없음.
- 다음은 공급자 수락 후 DB 저장 전 종료의 불확실성 정책 종합 정리. S4 전체 완료 표시는 아직 하지 않음.
- 로컬 main에 커밋으로 보관하며 사용자 검토 전에는 푸시하지 않는다.

## 2026-10-14: S4 마지막 단계 — 외부 결과 불확실성 정책 정리, S4 로컬 완료

### 범위와 판단

- 코드/스키마/API 동작을 변경하지 않고 [불확실한 결과 정책](S4_UNCERTAIN_OUTCOMES.md)을 작성.
- 선점 전/호출 전/공급자 수락 후/DB 커밋 후/offset 처리 전 중단을 구분하고 DB 증거와 재소비 동작을 표로 정리.
- 현재 선택은 남은 선점 예산 안의 복구를 허용하면서 외부 중복 가능성을 인정하는 방식임을 명시.
- UNKNOWN은 lease 만료 즉시가 아닌 다음 복구에서 기록되며 시각은 공급자 종료 시각이 아니라 복구 시각.
- ATTEMPTS_EXHAUSTED와 INTERNAL_PROVIDER_ERROR는 미발송 확정이 아님.
  명시적 일시 실패의 자동 backoff 재시도와 구분.
- 토큰 교체 후 이전 소유자의 DB 완료를 차단하지만 외부 호출을 취소하지 않음.
  lease 만료만으로 토큰이 자동 무효화되는 것은 아니라는 현재 구현의 경계도 명시.
- DB COMMIT 응답 유실 시 롤백을 추정하지 않고 재조회해야 함. Mock의 동일 messageId를 외부 멱등성 증거로 쓰지 않음.
- Worker 중지/조회/오류 해결/lease 만료 후 재소비/선택 재발행 절차와 읽기 전용 SQL 제공.
- 개별 작업 보류, 외부 수락 조회, 원본 결과 정정 API는 없음을 명시.
- 관련 구현 파일과 기존 실패 주입 테스트 8개를 연결. README·작업/재발행 문서·PLAN 갱신.

### 실제 검증

- `./gradlew --no-daemon --console=plain test --rerun-tasks`: **90개 통과 / 실패 0 / 오류 0 / 스킵 0**,
  BUILD SUCCESSFUL (1분 13초), 4개 작업 모두 실행. up-to-date 결과를 신규 테스트 실행으로 집계하지 않음.
- 실제 MySQL/Kafka/Testcontainers와 Mock을 사용한 기존 회귀 테스트를 재실행. 새 테스트나 기능 코드는 추가하지 않음.
- Mock 수락 후 이력 저장 실패 → offset 0/롤백 → lease 복구 시 UNKNOWN + 수락, Mock 호출 2회의 기존 검증 통과.
- 활성 lease/오래된 토큰 차단, 상한 소진 시 추가 호출 없음, DLQ 인계 롤백, 완료 replay,
  공유 예산, 내부 예외 분류, 선택 재발행 원본 보존도 재확인.
- 문서 로컬 링크/코드 블록/인용 테스트 메서드 존재 및 git diff 공백 검사 통과.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증, 원격 기본 main/HEAD c95a444 확인.

### 완료 범위와 다음 단계

- S4 계획 항목은 로컬 구현·검증·문서화 완료. 게시/새 원격 CI 완료를 뜻하지 않으며 사용자 검토 전 푸시하지 않음.
- 문서의 중단 지점 표는 코드로부터 도출한 정책. 실제 kill/DB COMMIT 응답 유실/외부 네트워크 timeout/
  장시간 호출 중 lease 교체/다중 인스턴스 실험을 수행한 결과로 표현하지 않음.
- 1만 건·Compose 재생성 실험 및 실행 JAR 생성은 이번 문서 작업에서 재실행하지 않음. 로컬 사용자 DB 변경 없음.
- 다음은 S5의 Kafka 중단 중 API 접수와 복구 후 발행 실험. 이번 변경에서는 S5를 시작하지 않음.

## 2026-10-14: S5 첫 단계 — 실제 Kafka 중단 중 접수와 복구 검증

### 범위와 구현

- 기본 테스트에 `KafkaRecoveryTest` 2개 추가. 앱 기능 코드와 DB migration은 변경하지 않음.
- 별도 Testcontainers MySQL 8.4.8/Kafka 4.0.2와 실제 HTTP API 사용. 기존 Compose DB/volume/.env/IDE 설정 변경 없음.
- 정상 기동과 기준 요청 처리 후 테스트 전용 Kafka 컨테이너만 실제 stop/start.
  같은 컨테이너 데이터·주소를 유지하고 Spring Boot 앱/Relay 스케줄러/Worker는 재시작하지 않음.
- 장애 중 202 접수, QUEUED 조회, Outbox 발행 실패와 PENDING 복귀, 공급자 호출 전 상태를 검증.
- 복구 후 요청·작업·이벤트 ID 보존, PUBLISHED, 공급자 수락/시도 이력, committed offset, 지표 대조.
- 발행 예산을 1회로 줄인 별도 테스트에서 FAILED Outbox를 보존하며 복구 후 신규 요청은 정상 처리되는지 확인.
- 학습용 [실험 문서](S5_KAFKA_RECOVERY.md)에 재현 명령·단계별 상태·lag와 Outbox의 차이·한계를 정리.
  README와 PLAN은 검증한 S5 첫 항목만 갱신.

### 실제 실행 결과

- 최초 선택 실행 `./gradlew --no-daemon --console=plain test --tests '*KafkaRecoveryTest'`:
  **2개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL (1분 41초).
- 첫 전체 실행은 **기존 90개 통과 + 새 클래스 초기화 오류 1개**로 실패 (1분 44초).
  빈 포트 선택과 Docker 바인딩 사이에 `address already in use`가 발생했으며 새 2개 테스트는 시작되지 못함.
  이 실행을 전체 통과로 집계하지 않음.
- 초기 인프라 생성만 최대 3회로 제한하고 생성 시도마다 새 포트를 선택하도록 보완.
  테스트 assertion 재실행이나 중단·복구 중 컨테이너 교체로 오류를 숨기지 않음.
- 최종 `./gradlew --no-daemon --console=plain test --rerun-tasks`:
  **92개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (2분 51초), 4개 작업 모두 실행.
  JUnit XML 10개 suite와 Gradle 종료 코드 0을 확인.
- 자동 복구: 장애 중 접수 5건 + 기준 1건 = 총 6건. 기존 ID 유지,
  발행/공급자 수락/시도 이력/Mock 호출/요청 토픽 committed offset 합계 각각 6, 미발행·FAILED·lag 0.
  중단 중 미발행 5, lag NaN, 공급자 추가 호출 0. Retry/DLQ 레코드 0.
- 상한 소진: 총 접수 3건 중 기준·복구 후 신규 2건 처리. 장애 중 1건은 QUEUED/발송 시도 0,
  Outbox FAILED/발행 시도 1로 보존. 미발행 1, FAILED 1이지만 lag 0. DLQ 레코드 0.
- Java 21.0.6 / Gradle 8.14.5 / Docker Engine 27.5.1 로컬 환경. 소량 정합성 실험이며 성능 벤치마크가 아님.
- 문서 내부 링크·코드 블록 및 diff 공백 검사 통과.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증, 원격 기본 main/HEAD c95a444 확인.

### 한계와 다음 단계

- S5 첫 항목만 완료. Kafka 없이 최초 기동, volume 손실, 다중 브로커/인스턴스, 장시간 장애는 검증하지 않음.
- stop/start의 종료 유예는 10초. 앱 강제 종료·ACK/DB 경계 종료·offset 경계 종료·명시적 리밸런스 실험은 남아 있음.
- 발행 상한 소진은 1회 설정으로 검증했으며 기본 10회 전체 대기 시간을 측정하지 않음.
  FAILED Outbox는 자동 복구/현재 DLQ 재발행 API의 대상이 아니므로 별도 조사가 필요.
- 1만 건 실험·실행 JAR 생성·새 원격 CI는 이번에 실행하지 않음.
- 다음은 publish ACK 후 PUBLISHED 저장 전 종료로 인한 중복 재발행 재현.
- 로컬 main에 커밋으로 보관하며 사용자 검토 전에는 푸시하지 않는다.

## 2026-10-14: S5 두 번째 단계 — ACK 후 Relay JVM 강제 종료와 중복 발행 검증

### 범위와 구현

- `OutboxProcessCrashTest` 1개와 테스트 전용 `RelayProcess` 진입점을 추가.
  앱 기능 코드·DB migration은 변경하지 않고 Gradle test에 자식 JVM용 runtime classpath 전달만 추가.
- 전용 Testcontainers MySQL 8.4.8/Kafka 4.0.2 사용. 부모 앱은 API/Worker, 자식 앱은 Relay 역할로 실행해
  Relay 종료의 영향을 분리했다. 운영 구조를 별도 서비스로 변경한 것이 아니다.
- 첫 자식에서만 테스트용 저장소가 실제 Kafka ACK 이후 `published()` 진입 시 표식을 남기고 대기.
  DB 갱신 SQL/트랜잭션 시작 전이며 부모는 Kafka 레코드·Worker 완료·offset을 독립 확인했다.
- 아직 Outbox가 PROCESSING/발행 시도 1/유효한 lease인 상태에서 부모가 자신이 만든 자식 JVM만 강제 종료.
  비정상 종료 코드와 프로세스 종료, 종료 전후 Outbox 행 동일성을 확인했다.
- 중단 장치 없는 새 PID의 Relay를 시작하고 실제 30초 lease 만료를 기다렸다.
  DB 시각/available_at을 앞당기지 않았으며 PUBLISHED 시각이 원래 lease 만료 시각 이후임을 검증했다.
- Kafka 레코드 2개의 동일 key/payload/eventId/taskId, 동일 파티션·연속 offset을 직접 읽어 대조했다.
- README·PLAN 갱신 및 [중단 지점/재현/한계 문서](S5_OUTBOX_ACK_CRASH.md) 추가. S5 두 번째 항목만 완료 표시.

### 실제 검증

- `./gradlew --no-daemon --console=plain test --tests '*OutboxProcessCrashTest'`:
  **1개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL (53초).
- `./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **93개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (3분 32초), 6개 작업 모두 실행.
  기존 92개와 새 프로세스 종료 테스트 1개 포함. JUnit XML 11개 suite와 종료 코드 0 확인.
- 고유 요청/작업/Outbox 각각 1개 유지, 발행 시도 2, Kafka 레코드 2, eventId 1, taskId 1.
  공급자 호출·작업 시도·시도 이력은 각각 1, Worker replay 1, 요청 토픽 committed offset 합계 2.
- 재발행 후 알림 결과 전체와 첫 시도 이력은 변경되지 않음. Retry/DLQ 레코드 0, 미발행·consumer lag 0.
- 실제 실행 JAR 생성 후 ZIP 항목 검사: 프로덕션 OutboxRelay 포함, 테스트 진입점/ACK 중단 장치 미포함.
- 문서 내부 링크·코드 블록과 diff 공백 검사 통과.
- 종료 후 Relay 자식 프로세스 및 테스트 컨테이너 잔존 없음. 기존 로컬 MySQL은 healthy 상태 유지.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증, 원격 기본 main/HEAD c95a444 확인.

### 한계와 다음 단계

- 이 실험에서는 첫 이벤트의 DB 결과와 offset이 완료된 Worker가 계속 살아 있다.
  Worker 동시 종료나 공급자 수락 후 결과 미기록 구간을 검증한 것이 아니다.
- 테스트 전용 Spring Boot 진입점을 자식 JVM에서 실행했다. 생성한 실행 JAR 자체를 별도 기동한 실험은 아니다.
- 브로커·DB 손실, 다중 Relay 경쟁, 명시적 리밸런스, Graceful Shutdown, 단말 도착/exactly-once는 검증 범위 밖.
- 1만 건 실험과 새 원격 CI는 실행하지 않음. 로컬 DB/.env/IDE 설정 변경 및 푸시 없음.
- 다음은 Worker DB 완료 후 offset 커밋 전 프로세스 종료와 재소비 검증.
- 로컬 main에 커밋으로 보관하며 사용자 검토 전에는 푸시하지 않는다.

## 2026-10-14: S5 세 번째 단계 — DB 완료 후 Worker 종료와 offset 재소비 검증

### 범위와 구현

- `WorkerProcessCrashTest`와 테스트 전용 `WorkerProcess` 진입점을 추가. 프로덕션 코드·스키마·설정 변경 없음.
- 전용 MySQL/Kafka에서 부모 앱은 API/Relay, 자식 JVM은 Worker를 실행.
  실제 `WorkerStore.complete()` 커밋 후 `NotificationService.recordCompletion()`에서만 첫 자식을 대기시켰다.
  활성 DB 트랜잭션이 없음을 검사하고 실제 리스너 반환 전 경계를 사용했다.
- 부모의 별도 DB 조회와 Kafka Admin offset 조회로 완료 결과가 영속화됐지만 offset은 미커밋임을 확인한 뒤 강제 종료.
- 중단 장치 없는 새 PID의 Worker를 동일 group으로 시작. offset reset/seek/DB 시각 변경이나 재발행 없이 정상 재할당을 기다렸다.
- 두 JVM의 공급자 시도 카운터를 각각 읽고 새 Worker replay, DB 전체 행, 토픽 레코드 수, offset/lag를 대조했다.
- README·PLAN 갱신과 [학습/재현 문서](S5_WORKER_OFFSET_CRASH.md) 추가. S5 세 번째 항목만 완료 표시.

### 실제 검증

- 최초 집중 테스트는 마지막 작업 행 비교에서 실패. DB VARBINARY `target_id`의 `byte[]`를 Map.equals로 비교해
  동일 내용에도 다른 객체로 판단한 테스트 문제였다. 재귀적인 내용 비교로 수정했다.
- 수정 후 `./gradlew --no-daemon --console=plain test --tests '*WorkerProcessCrashTest'`:
  **1개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL (1분 3초), 테스트 본체 50.373초.
  이후 시도 이력의 수락 상태/완료 시각 assertion을 보강해 전체 빌드에서 검증했다.
- `./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **94개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (4분 26초), 6개 작업 모두 실행.
  JUnit XML 12개 suite와 종료 코드 0 확인. 새 장애 테스트 본체 48.428초.
- Kafka 레코드 1개 유지, 기존 Worker 공급자 호출 1, 새 Worker 호출 0/replay 1.
  종료 직전 DB PROVIDER_ACCEPTED·시도 이력 완료, offset 없음 또는 0, lag 1.
  재시작 후 committed offset 합 1·lag 0. 알림/작업/시도/Outbox 전체 행 유지,
  발행·작업 시도 각각 1, Retry/DLQ 레코드 0, 미발행 0 확인.
- 실행 JAR 생성/ZIP 검사: 프로덕션 NotificationWorker 포함, 테스트 진입점/중단 장치 미포함.
- 문서 내부 링크·코드 블록 및 diff 공백 검사 통과.
- 종료 후 테스트 자식 JVM 및 컨테이너 잔존 없음. 기존 로컬 MySQL healthy 유지.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증,
  원격 기본 main/HEAD c95a444 확인. 푸시하지 않음.

### 한계와 다음 단계

- 완료 결과가 이미 커밋된 최종 성공 1건의 경계 검증이다. 공급자 수락 후 DB 저장 전 중단은
  여전히 결과 불확실/재호출 가능 구간이며, 외부 발송 exactly-once나 단말 도착을 보장하지 않는다.
- API/Relay·DB·브로커는 유지했다. 새 consumer의 정상 재할당을 이용했지만 다중 Worker의
  동시 처리 중 명시적 리밸런스, 동시 장애, Graceful Shutdown까지 검증한 것은 아니다.
- 테스트용 classpath 진입점으로 실행했으며 배포 JAR 별도 기동, 1만 건 실험, 새 원격 CI는 실행하지 않았다.
- 프로덕션 코드·설정·DB migration·로컬 DB/.env/IDE 설정 변경 없음.
- 다음은 S5의 Relay/Worker 재시작 및 명시적 리밸런스 검증. S6는 아직 시작하지 않았다.
- 로컬 main에 커밋으로 보관하며 사용자 검토 전에는 푸시하지 않는다.

## 2026-10-14: S5 네 번째 단계 — Relay/Worker JVM 재시작과 처리 중 리밸런스

### 범위와 구현

- `WorkerRebalanceTest`와 테스트 전용 `RebalanceWorkerProcess` 추가. 프로덕션 코드·설정·스키마 변경 없음.
- API만 부모 앱에서 실행하고 Relay 및 Worker A/B는 독립 자식 JVM으로 시작.
  테스트 전용 MySQL/Kafka와 같은 group을 유지하고 역할을 한 번에 하나씩 변경했다.
- A의 첫 공급자 호출을 최대 25초 대기시키고 실제 B를 시작.
  A의 PROCESSING·offset 미커밋 중 Kafka PREPARING_REBALANCE를 확인한 뒤 대기를 해제해 실제 Mock을 호출했다.
- 안정된 group의 1 → 2 → 1 → 2명 전환과 요청/Retry 총 6개 파티션의 중복·누락 없는 배정을 대조.
- 처리/offset 완료 후 Relay 강제 종료, 그 사이 접수된 PENDING의 ID 확인, 다른 PID의 Relay로 복구.
  기존 taskId/eventId 목록이 유지됨을 확인했다.
- 처리 완료 후 B 강제 종료, A의 모든 요청 파티션 인계, 다른 PID의 B 복귀 후 새 요청 처리 검증.
- 매 구간 요청 파티션 세 곳을 포함하는 가상 API 데이터를 접수한다. UUID 키 매핑에 따라 건수가 달라지며
  한 구간 최대 60건으로 제한한다. 처리량 비교/성능 벤치마크가 아니다.
- 각 구간의 접수 ID·DB 결과/이력·Kafka 레코드 수·파티션별 offset을 확인.
  JVM별 공급자 호출은 종료 전 B의 값도 포함해 합산한다.
- README·PLAN 갱신과 [학습/재현 문서](S5_RESTART_REBALANCE.md) 추가. S5 네 번째 항목만 완료 표시.

### 실제 검증

- `./gradlew --no-daemon --console=plain test --tests '*WorkerRebalanceTest'`:
  **1개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL (1분 16초), 본체 60.646초.
  접수 17건, 공급자 호출 17회, Kafka 레코드/committed offset 합 각각 17, lag 0.
  최초 합류 단계까지 6건 처리, 이후 Relay 재시작과 Worker 이탈/복귀 구간에서 나머지 11건 처리.
- 집중 테스트 후 해제 직전 DB lease 유효 여부와 종료 전 B의 Worker 오류 0 검증을 보강했다.
- `./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **95개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (5분 37초), 6개 작업 모두 실행.
  JUnit XML 13개 suite와 종료 코드 0 확인. 새 리밸런스 테스트 본체 58.429초.
- 전체 빌드의 리밸런스 실험은 접수 26건, 최초 합류 단계까지 5건.
  공급자 호출·Kafka 레코드·committed offset 합 각각 26, 요청 각 파티션 committed=end offset.
  각 작업/Outbox 발행 시도 1, 수락 이력 26, Retry/DLQ·Worker 오류·미발행·lag 0.
- PROCESSING/committed 0/PREPARING_REBALANCE/lease 유효를 실제 관찰.
  안정된 그룹 1 → 2 → 1 → 2명, 각 단계 요청/Retry 파티션 6개 중복·누락 없음.
  종료한 B의 호출 값과 재시작 B의 호출 값을 구분해 전체 호출 수를 합산했다.
- 실행 JAR 생성/ZIP 검사: 프로덕션 Worker 포함, 테스트 진입점·공급자 대기 장치 미포함.
- 문서 링크·코드 블록·diff 공백 검사 통과. 테스트 JVM/컨테이너 잔존 없음, 기존 로컬 MySQL healthy 유지.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증,
  원격 기본 main/HEAD c95a444 확인. 로컬 변경만 진행했으며 푸시하지 않음.

### 한계와 다음 단계

- 합류는 첫 호출을 lease/poll 제한 안에 끝내는 조건, Relay/Worker 종료는 해당 구간 처리와 offset 완료 후다.
  장시간 공급자 정지, lease/poll 만료 후 리밸런스, Retry backlog, 동시 다중 장애를 검증한 것은 아니다.
- 이번 실험의 호출 수 일치는 모든 장애에서의 외부 발송 exactly-once나 단말 도착 보장이 아니다.
- 테스트 classpath의 Spring Boot 진입점을 사용했다. 배포 JAR 별도 기동, 1만 건 실험, 새 원격 CI는 실행하지 않음.
- 로컬 DB/.env/IDE 설정과 기존 이력 변경 없음. S6는 시작하지 않았다.
- 다음은 S5 마지막 항목인 Graceful Shutdown: 신규 수신 중지, 진행 중 작업 정리, 유예 시간 초과 시 복구.
- 로컬 main에 커밋으로 보관하며 사용자 검토 전에는 푸시하지 않는다.

## 2026-10-14: S5 마지막 단계 — Graceful Shutdown과 유예 초과 복구

### 범위와 구현

- 사용 중인 Spring Boot 3.5.16 / Spring Kafka 3.3.16 소스 JAR에서 기본 종료 순서를 확인.
  Kafka의 기본 phase(MAX-100)가 HTTP graceful phase(MAX-1024)보다 높아 Worker 종료 대기 중 HTTP가 열려 있을 수 있었다.
- `AsyncConfiguration`에 container customizer를 추가해 HTTP graceful 다음 phase로 Worker를 이동하고
  `stopImmediate=true`로 현재 레코드 처리 뒤 종료한다. 기존 RECORD ack·poll 1·10초/phase 설정 유지.
- `OutboxRelay`는 ContextClosedEvent 이후 선점 루프를 중지한다. 이미 진행 중인 ACK/DB 기록은 마무리하되
  나머지 PENDING은 다음 프로세스에서 처리한다. 새로운 scheduler나 별도 종료 스레드를 만들지 않았다.
- `GracefulShutdownTest`의 4개 시나리오와 테스트 전용 `ShutdownProcess` 추가.
  각 시나리오는 전용 MySQL/Kafka, 부모 검사 앱, 실제 HTTP API/Relay/Worker를 가진 자식 JVM을 사용한다.
- Worker는 실제 Mock 수락 후 DB 기록 전, Relay는 실제 ACK 후 DB 트랜잭션 전에 대기한다.
  부모가 SIGTERM을 보내고 신규 HTTP POST 미접수·자식 생존·offset 미커밋을 확인한다.
- 유예 내 완료는 대기를 해제하고, 초과는 해제하지 않은 채 실제 10초 phase 유예에 따른 종료를 기다린다.
  통과시키기 위한 SIGKILL 대체 없이 SIGTERM 종료 코드 143을 검증한다. 실패/종료 후 정리만 별도로 강제 종료한다.
- 초과 시 DB의 실제 30초 lease 만료 후 새 PID로 시작. taskId/eventId, 공급자 호출 파일 기록,
  상태/시도 이력·Kafka 레코드/offset·lag를 대조한다. DB 시각/offset 변경 없음.
- README·PLAN 갱신과 [종료 정책/학습/재현 문서](S5_GRACEFUL_SHUTDOWN.md) 추가.
  S5의 정의된 다섯 항목을 로컬 완료로 표시하고 S6는 시작하지 않았다.

### 실제 검증

- `./gradlew --no-daemon --console=plain test --tests '*GracefulShutdownTest'`:
  **4개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL (2분 23초), suite 137.040초.
- 집중 테스트의 SIGTERM→프로세스 종료: Worker 정상 347ms / 초과 10,081ms,
  Relay 정상 284ms / 초과 10,084ms. 테스트 대기 장치를 해제하는 시점에 따른 관찰값이며 운영 성능 보장이 아니다.
- 각 시나리오 접수 2건. Worker 정상과 Relay 정상은 공급자 호출/레코드/offset 합 각각 2.
  Worker 초과는 공급자 호출 3, 레코드/offset 합 2, UNKNOWN 이력 1.
  Relay 초과는 공급자 호출 2, 레코드/offset 합 3. 모두 최종 수락 2·미발행/lag/Retry/DLQ 0.
- `./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **99개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (7분 48초), 6개 작업 모두 실행.
  JUnit XML 14개 suite와 종료 코드 0 확인. 종료 시나리오 suite 132.821초.
- 전체 빌드의 SIGTERM→종료: Worker 정상 332ms / 초과 10,074ms,
  Relay 정상 289ms / 초과 10,077ms. 네 경우 모두 SIGTERM 코드 143, 신규 접수 없음,
  후속 작업 미선점 상태 확인 후 새 JVM에서 두 요청의 최종 수락과 lag 0 확인.
- 유예 초과 Worker는 실제 Mock 수락을 두 번 받는 첫 요청을 재현했다(총 호출 3, UNKNOWN 1).
  유예 초과 Relay는 동일 이벤트 재발행을 재현했다(레코드/offset 3, 공급자 호출 2).
  기존 작업/이벤트 ID와 각 시도 이력은 보존했다.
- 실행 JAR 생성/ZIP 검사: 프로덕션 종료 변경 포함, 테스트 진입점·대기 장치 미포함.
- 문서 링크·코드 블록·diff 공백 검사 통과. 테스트 JVM/컨테이너 잔존 없음, 기존 로컬 MySQL healthy 유지.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증,
  원격 기본 main/HEAD c95a444 확인. 푸시하지 않음.

### 한계와 다음 단계

- 10초는 각 lifecycle phase의 유예다. 모든 장애에서 전체 프로세스가 10초 이내 종료됨을 보장하지 않는다.
  Worker/Relay 동시 정지, 느린 HTTP 요청의 종료 유예 초과, DB/브로커 동시 장애는 이번 범위 밖이다.
- 실제 단말 도착이나 외부 발송 exactly-once를 보장하지 않는다. 공급자 수락 후 DB 미기록 상태의
  중복 가능성은 정책 설명에 그치지 않고 이번 테스트에서 실제 재현했다.
- 활성 lease가 남은 채 너무 빨리 재시작하면 Worker가 멈출 수 있다. 원인/lease 만료 확인 후 명시적으로 재시작한다.
- macOS에서 SIGTERM을 검증했다. Linux CI 대상 코드이지만 이번 원격 CI는 실행하지 않았고 Windows 신호 동작은 미검증이다.
- 테스트 classpath 진입점으로 실행했으며 배포 JAR 별도 기동·1만 건 실험은 이번에 하지 않았다.
- DB migration·로컬 DB/.env/IDE 설정 변경 없음. 다음은 S6의 별도 HTTP Mock(지연/timeout/429/5xx/요청 한도)이다.
- S5는 정의한 다섯 장애 실험 범위에서 로컬 완료. S6는 시작하지 않았고 사용자 검토 전 푸시하지 않는다.

## 2026-10-14: S6 첫 단계 — 독립 HTTP Mock 공급자 서버

### 범위와 구현

- `src/mockServer` source set과 별도 패키지/`mock-server.yml`을 추가.
  `mockServer` 실행 task, `mockServerJar` 별도 실행 JAR, build의 두 JAR 생성과 테스트 classpath 연결을 구성했다.
- `127.0.0.1:18081`에서 DB/Kafka/공급자 키 없이 실행한다.
  `POST /pushes`, `GET /mock/config`, `GET /mock/stats`, Actuator health 제공.
- SUCCESS 202, 강제 429/Retry-After, 강제 500, 가상 수신자 영구 실패 400과 최대 10초 응답 지연 지원.
- 프로세스 단위 고정 윈도우 quota, 최대 8개 처리 슬롯(기본 4), 포화 시 즉시 503을 구현.
  기본 서버 스레드 16/연결 32/accept backlog 16. 입력 검증과 Content-Length 유무에 무관한 8KiB 본문 상한 적용.
- 요청/수신자 ID 목록을 보관하지 않고 집계만 유지한다. 같은 ID의 재호출도 별도 수락하며 새 providerMessageId를 반환한다.
- 수락 후 응답을 지연하므로 클라이언트 timeout이 이미 기록한 수락을 취소하지 않는 불확실성을 재현한다.
- 기존 Worker는 여전히 내부 Mock을 사용한다. HTTP 어댑터는 다음 timeout/연결 풀 상한 항목에서 연결한다.
  Redis 전역 제한, Worker 보호, Circuit Breaker까지 구현한 것이 아니다.
- README·PLAN 갱신과 [설정/재현/한계 문서](S6_HTTP_MOCK.md) 추가. S6 첫 항목만 완료 표시.

### 실제 검증

- 최초 빌드는 사용자 정의 BootJar의 targetJavaVersion 미설정으로 테스트 실행 전에 실패.
  Java 21을 명시한 뒤 다시 빌드했다.
- `./gradlew --no-daemon --console=plain test --tests 'dev.jinhyeon.notificationmock.*' mockServerJar`:
  **11개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL (16초).
- 실제 HTTP 202/429/500/400, 20개 동시 요청에서 quota 3 수락·17개 429,
  슬롯 2의 동시 처리 상한/초과 503, 800ms 응답 지연/200ms client timeout 뒤 수락 유지 검증.
  잘못된 JSON·trailing token·빈 필드·8KiB 초과 본문(고정 길이/청크 모두), 설정 상한도 검증했다.
- 별도 quota 테스트로 monotonic 경계의 리필/미사용 예산 비누적과 40개 동시 시도 중 3개만 허용함을 확인.
- 첫 실행 JAR 기동 검증은 전체 빌드의 JAR 재생성과 겹쳐 클래스 로딩 오류로 실패했다.
  빌드 파일과 분리한 사본으로 재실행해 health UP, POST 202, requests/accepted 1, active 0을 확인했다.
  기동에 사용한 사본과 최종 Mock JAR의 SHA-256 일치를 확인하고 소유 프로세스만 SIGTERM 종료(143)했다.
- JAR ZIP 검사: 알림 앱 JAR에 HTTP Mock 클래스 미포함, Mock JAR에 알림 앱/테스트 진입점 미포함,
  Mock 설정 파일 포함 확인. 독립 HTTP Mock JAR 자체를 실제 기동한 검증이다.
- `./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **110개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (9분 23초), 9개 작업 모두 실행.
  JUnit XML 16개 suite와 종료 코드 0을 확인했다. 기존 99개와 신규 11개를 모두 실행했다.
- 문서 링크·코드 블록·diff 공백 검사 통과. 테스트/Mock JVM과 테스트 컨테이너 잔존 없음.
  기존 `notification-lab-mysql-1`은 healthy를 유지했다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과
  원격 기본 main/HEAD c95a444를 확인했다. 사용자 검토 전 푸시하지 않는다.

### 한계와 다음 단계

- S6의 별도 HTTP Mock 항목만 완료했다. Worker HTTP 연동, 클라이언트 timeout/연결 풀,
  Redis 전역 Rate Limit, pause/resume와 Circuit Breaker는 다음 작업이다.
- 요청 한도는 서버 프로세스별 고정 윈도우다. 윈도우 경계의 순간 버스트와 다중 서버의 한도 합산을 막지 않는다.
  timeout 뒤 재호출의 중복 수락 가능성이 있으며 단말 도착이나 exactly-once를 보장하지 않는다.
- 1만 건 실험과 원격 CI는 이번에 실행하지 않았다. 로컬 HTTP/동시성 검증을 운영 성능으로 해석하지 않는다.
- DB migration·로컬 DB/.env/IDE 설정 변경 없음. 다음은 HTTP 어댑터와 connect/response timeout·연결 풀 상한이다.

## 2026-10-14: S6 두 번째 단계 — Worker HTTP 어댑터와 timeout/연결 풀 상한

### 범위와 구현

- `app.provider.mode=HTTP`로 별도 HTTP Mock을 호출하는 PushProvider를 추가했다. 기본값은 기존 내부 `MOCK`이다.
  알 수 없는 mode/무제한 timeout/외부 URL은 기동 또는 설정 구성 시 실패한다.
- Apache HttpClient 5.5.2 / HttpCore 5.3.6을 기존 Boot BOM으로 선택했다.
  STRICT 풀 전체/목적지별 기본 연결 2개, 추가 진입 4개, 풀 대기 200ms/연결 500ms/응답 1000ms로 제한한다.
- 응답이 조금씩 도착해도 전체 3000ms deadline에서 취소한다. 예약 작업은 진입 호출 수 이내이며 완료 시 제거한다.
  종료 시 진행 중 요청과 연결 풀/타이머를 정리한다. 설정 상한은 deadline 10초/연결 8개/추가 진입 16개다.
- 로컬 HTTP Mock 전용으로 `http://127.0.0.1:명시적포트` origin만 허용하고 DNS/TLS를 도입하지 않았다.
  자동 HTTP 재시도/redirect/cookie/압축을 끄고 정상 응답을 8KiB/Mock message ID 형식으로 제한한다.
- 429/5xx는 재시도 가능, 일반 4xx는 영구 실패, timeout/잘못된 응답/연결 오류는 `HTTP_UNKNOWN_*`로 구분한다.
  기존 DB 기반 최대 3회/Retry/DLQ 정책을 사용한다. lease 복구 이력의 UNKNOWN outcome과는 구분한다.
- DB 선점 → 트랜잭션 밖 HTTP → 결과/이력/후속 Outbox 저장 → Kafka offset 커밋 경계를 유지한다.
- README/PLAN과 [HTTP 연동 문서](S6_HTTP_CLIENT.md)를 갱신했다. S6 두 번째 항목까지 완료 표시한다.

### 실제 검증

- 의존성 확인 및 `compileJava` 성공. BOM 해석 결과 HttpClient 5.5.2 / HttpCore 5.3.6 확인.
- `./gradlew --no-daemon --console=plain test --tests '*HttpPushProviderTest'`:
  최초 집중 실행 **15개 통과**, BUILD SUCCESSFUL (19초). 이후 종료 중 호출 취소 테스트 1개를 추가하여 전체 빌드에 포함했다.
- 실제 HTTP 결과 분류/자동 재시도 없음, 풀 1개 + 추가 호출 1개에서 BUSY와 pool timeout,
  유휴 연결 재사용, 600ms 지연/150ms 응답 timeout 뒤 수락 유지, 느린 본문의 600ms 전체 deadline을 검증했다.
  redirect 미추적, 큰/잘못된/민감한 응답 거절, 닫힌 포트 연결 실패, 호출 전 interrupt 보존도 검증했다.
- `./gradlew --no-daemon --console=plain test --tests '*HttpWorkerTest'`:
  **5개 통과**, BUILD SUCCESSFUL (34초). 실제 MySQL/Kafka/HTTP를 사용했다.
- 정상: 호출/수락/시도 이력/offset 합 1, DLQ 0. 500·429: 호출/이력/offset 합 3, 수락 0, DLQ 1.
  영구 실패 400: 호출/이력/offset 합 1, 수락 0, DLQ 1.
- 응답 지연 700ms/클라이언트 timeout 200ms: 호출/수락/이력/offset 합 모두 3, DLQ 1.
  각 시도와 DB 최종 오류는 HTTP_UNKNOWN_TIMEOUT. 실제 수락 3회와 Worker의 응답 실패가 동시에 남는 것을 확인했다.
- 빌드된 두 실행 JAR를 별도 사본으로 기동해 실제 연동을 확인했다.
  memory 프로필 알림 API 201 → HTTP Mock → PROVIDER_ACCEPTED, Mock requests/accepted 1, active 0, 양쪽 health UP.
  검증 프로세스는 모두 SIGTERM 143으로 종료했다. 이 smoke는 패키징 검증이며 Kafka 흐름은 위 통합 테스트에서 확인했다.
- JAR 검사: 알림 앱에 HTTP 어댑터와 HttpClient 5.5.2 의존성 포함, HTTP Mock 서버 클래스/테스트 진입점 미포함.
  기동한 사본과 빌드 산출물 SHA-256 일치 확인.
- `./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **131개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (10분 12초), 9개 작업 모두 실행.
  JUnit XML 18개 suite와 종료 코드 0 확인. 기존 110개 + HTTP 어댑터 16개 + Worker 연동 5개다.
- 문서 링크/코드 블록/diff 공백 검사 통과. 테스트/검증 JVM과 테스트 컨테이너 잔존 없음.
  기존 notification-lab-mysql-1은 healthy 유지. 로컬 DB/.env/IDE 설정 변경 없음.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증,
  원격 기본 main/HEAD c95a444 확인. 원격 푸시는 하지 않았다.

### 한계와 다음 단계

- TCP connect timeout은 설정했으나 패킷 드롭 네트워크에서 실제 만료 시간을 측정하지 않았다.
  실제 연결 실패 검증은 loopback의 닫힌 포트이며 DNS/TLS/원격 네트워크는 범위 밖이다.
- timeout/비정상 응답 이후 기존 재시도 정책은 중복 수락을 허용할 수 있다. 최종 실패/DLQ도 미발송 확정이 아니다.
  429 Retry-After는 아직 예약 시각에 반영하지 않으며 DB backoff를 사용한다.
- 연결 풀/진입 상한은 프로세스별이다. 전역 공급자 quota 준수나 Worker 병렬 처리/유한 대기열을 완료한 것이 아니다.
  다음은 Worker 동시성 제한과 유한 대기열이며 Redis 전역 제한/pause/resume/Circuit Breaker도 남아 있다.
- 1만 건 실험과 원격 CI는 이번에 실행하지 않았다. 테스트 수치를 운영 성능으로 제시하지 않는다.
- DB migration·기존 로컬 MySQL/.env/IDE 설정은 변경하지 않았다. 사용자 검토 전 원격에 푸시하지 않는다.

## 2026-10-15: S6 세 번째 단계 — Worker 동시성 제한과 유한 FIFO 대기열

### 문제·대안·선택

- 느린 공급자 호출에서 소비 스레드만 늘리면 DB/HTTP 처리 수도 증가한다. 별도 비동기 executor는
  미완료 offset/파티션 회수/종료 관리를 추가로 요구하므로 이번에는 소비 스레드의 동기 처리를 유지했다.
- `WorkerAdmission`의 프로세스 공통 처리 자리와 유한 FIFO를 DB 선점 앞에 배치했다.
  대기 작업은 lease/시도 횟수를 만들지 않고, 처리/결과 저장 후 리스너가 반환해야 RECORD offset을 커밋한다.
- `app.worker` 기본값: 소비 스레드 1/처리 1/대기 2/대기 시간 1000ms.
  범위는 소비 1~3, 처리 1~소비 수, 대기 0~3, 대기 시간 1~5000ms.
- 포화/timeout/interrupt는 예외로 소비를 중지하고 해당 offset을 보존한다. 자동 반복 재시작이나 DLQ 처리로 바꾸지 않았다.
  처리/대기 gauge 및 고정 reason label의 진입 거절 counter를 추가했다.
- 앱 종료는 신규 진입 차단/대기자 깨우기 후 이미 진입한 작업을 기존 종료 유예 안에서 마친다.
  종료 중 오류 처리기가 별도의 비정상 stop을 시작하지 않게 보완해 lifecycle 종료 대기가 진행 중 리스너를 기다리도록 했다.
- [문제·대안·선택 이유·설정·검증·한계](S6_WORKER_CONCURRENCY.md)를 추가하고 README/PLAN/HTTP 문서를 갱신했다.
  S6의 Worker 동시성/유한 대기열 항목까지 완료 표시한다. Redis와 pause/resume 등은 남겨 둔다.

### 실제 검증과 실패 수정

- `compileJava` 성공. `WorkerAdmissionTest` 최초 집중 실행 **6개 통과**, BUILD SUCCESSFUL (6초).
- 첫 `WorkerConcurrencyTest`는 4개 중 3개 통과/1개 실패(36초).
  timeout counter 생성 전에 `get`으로 조회한 테스트가 MeterNotFoundException으로 끝나서 `find`와 생성 대기로 수정했다.
- 종료/새 앱 복구 시나리오를 추가한 두 번째 집중 실행은 11개 중 10개 통과/1개 실패(1분).
  종료 중 대기자 거절과 오류 처리기의 별도 stop이 경합해 진행 중 알림이 PROCESSING에 남는 것을 재현했다.
  종료 중에는 추가 stop 대신 예외 전파로 offset을 보존하고 기존 lifecycle이 종료를 담당하도록 보완했다.
- `./gradlew --no-daemon --console=plain test --tests '*WorkerAdmissionTest' --tests '*WorkerConcurrencyTest'`:
  수정 후 **11개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL (38초).
- 동시 스레드 테스트: FIFO, 처리/대기 상한, 포화·timeout, interrupt 보존, 종료 시 대기 해제,
  예외 후 자리 반환과 잘못된 설정 거절을 검증했다.
- 실제 MySQL/Kafka/HTTP: 소비 3/처리 2/대기 1, HTTP 지연 1500ms에서 최고 HTTP 처리 2.
  대기 및 같은 파티션 후속 알림은 시도 0, 처리 중 세 파티션 offset 0 확인 후 최종 완료/호출/offset 합 4, 파티션별 2/1/1.
- 대기 timeout 100ms와 대기 용량 0 포화 각각에서 미선점/offset 0을 확인했다.
  진행 중 작업 완료 후 명시적으로 재시작해 두 요청을 총 호출 2회로 완료했다.
- DB 완료 실패는 해당 파티션 offset 0과 후속 알림 시도 0을 보존했다.
  테스트 trigger 제거/SQL로 lease 만료 후 첫 요청 UNKNOWN 이력 1, 총 호출 4/고유 완료 3/offset 합 3으로 복구했다.
- 대기 작업이 있는 앱 종료/새 context 재시작: 진행 중 작업 완료, 대기 작업 시도 0/offset 0,
  재시작 후 두 요청의 최종 완료/호출/offset 합 2를 확인했다.
- 통합 실험은 Relay를 끄고 API에 저장된 Outbox payload를 명시적 파티션으로 직접 발행한다.
  Outbox를 임의로 PUBLISHED로 변경하지 않았다. 기존 전체 회귀가 Relay 경로를 별도로 검증한다.
- 첫 전체 `build --rerun-tasks`는 **142개 중 141개 통과/1개 실패**(2시간 6분 2초).
  기존 GracefulShutdownTest의 Relay 정상 종료 후 Outbox 시도 횟수가 기대 1과 달리 5였다.
  실행 로그에 긴 시간 공백/clock leap 경고가 있었고 macOS 전원 로그에서 실행 시간대의 반복된 Sleep/DarkWake를 확인했다.
  환경 중단 영향을 분리하기 위해 테스트 기대값을 변경하지 않고 `caffeinate -i`로 유휴 잠자기를 억제한 전체 재실행을 시작했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **142개 통과 / 실패 0 / 오류 0 / 스킵 0**, BUILD SUCCESSFUL (8분 50초), 9개 작업 모두 실행.
  JUnit XML 20개 suite와 종료 코드 0 확인. 기존 131개와 신규 11개를 모두 재실행했다.
  앞서 실패한 Relay 정상 종료 테스트도 코드/기대값 변경 없이 통과했다.
- 실행 JAR에 WorkerAdmission/WorkerProperties 포함 및 테스트 진입점 미포함 확인.
  이번 단계에서는 실행 JAR를 별도로 기동하지 않았고 테스트 classpath의 실제 앱/하위 JVM으로 검증했다.
- 문서 링크/코드 블록/diff 공백 검사 통과. 테스트 JVM/컨테이너와 임시 caffeinate 프로세스 잔존 없음.
  기존 notification-lab-mysql-1은 healthy 유지.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 기본 main/HEAD c95a444 확인.
  원격 푸시는 하지 않았다.

### 한계와 다음 단계

- 클라이언트 timeout 뒤 공급자 서버의 작업은 계속될 수 있다. 로컬 Worker 상한을 공급자 측 실행 수 보장으로 해석하지 않는다.
- 이 제한은 프로세스별 처리 수/FIFO 대기 수다. 여러 앱의 합산 처리 수나 초당 공급자 요청량은 제한하지 않는다.
  다음은 Redis Lua 전역 Rate Limit과 속도/허용 버스트 정책이다.
- 대기 중 소비 스레드는 poll하지 않는다. 대기 최대 5초/HTTP deadline 최대 10초와 별개로 DB 지연까지 더해지므로
  모든 장애에서 max.poll.interval 60초를 보장하지 않는다. poll/heartbeat 유지와 pause/resume는 남은 항목이다.
- 포화/timeout은 자동 pause/resume가 아니라 소비 중지와 명시적 복구 정책이다.
  공급자 429 Retry-After 반영, Circuit Breaker, Redis 장애 정책은 구현하지 않았다.
- 새 DB 실패 실험의 lease 만료는 테스트 SQL로 재현했다. 새 병렬 구성의 모든 다중 앱/장기 장애 조합을 검증한 것은 아니다.
  1만 건 실험·처리량 벤치마크·원격 CI는 이번에 실행하지 않았다.
- DB migration·기존 로컬 DB/.env/IDE 설정 변경 없음. 사용자 검토 전 원격에 푸시하지 않는다.

## 2026-10-16: S6 네 번째 단계 — Redis Lua 공유 토큰 버킷

### 문제·대안·선택

- 프로세스별 Worker/HTTP 상한만으로 여러 앱의 합산 초당 요청 수를 제한할 수 없다.
  메모리 제한기, 고정 윈도우, sliding window 로그와 비교해 속도/버스트를 분리하고 고정 크기 상태를 쓰는 token bucket을 선택했다.
- Redis TIME 기준 보충·확인·차감을 Lua 한 번으로 수행한다. 기본 r=10/초, B=10이며 각각 1~10000이다.
  토큰당 credit 1000의 정수 계산으로 거절 재확인 사이의 부분 보충을 보존한다.
- 공급자당 고정 키 하나를 모든 클라이언트가 공유한다. TTL을 두지 않아 만료로 예산/정책이 초기화되지 않는다.
  시계 역행 시 추가 보충 없이 기존 last_ms를 유지하고, 긴 유휴 시간에도 B개까지만 보충한다.
- 기존 rate/burst/version 충돌, 손상된 상태, Redis 오류/timeout/연결 풀 포화는 UNAVAILABLE로 반환한다.
  timeout은 차감 여부가 불확실하므로 내부 재시도/환불 없이 반환한다. 제한 결과의 재확인 시간은 예약이 아니다.
- Spring Boot BOM의 Jedis 6.0.0, 연결 풀 기본 2/최대 4, 추가 대기열 없음, 연결/읽기 timeout 각각 기본 250ms를 사용한다.
  outcome counter와 사용 중 연결 gauge를 등록하며 로그/label에 요청 식별자나 payload를 넣지 않는다.
- 선택적 Compose redis 프로필(7.4.11-alpine, loopback 16379, AOF/volume/noeviction)을 추가했다.
  이번 검증은 격리된 Testcontainers에서 진행하며 기존 Compose Redis를 기동하지 않았다.
- **이번 범위는 제한기 컴포넌트다. Worker는 아직 호출하지 않는다.** `client-enabled` 기본 false이며 true도 빈 생성만 활성화한다.
  최초 발송/재시도에 quota 연결, quota 대기와 DB 시도/offset 보존은 바로 다음 PLAN 항목으로 남겼다.
- [문제·알고리즘 비교·정책·실험·한계](S6_REDIS_RATE_LIMIT.md)를 추가하고 README/PLAN을 갱신했다.

### 실제 검증

- `compileJava`: 성공(11초). 처음 집중 실행 10개 통과(13초) 후 실제 시간 합산 상한과 연결 거절 사례를 추가했다.
- `./gradlew --no-daemon --console=plain test --tests '*RateLimitConfigurationTest' --tests '*RedisRateLimiterTest'`:
  **12개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(11초).
- 실제 Redis에서 독립 연결 풀 4개/총 40회 동시 요청/B=7: 허용 7, 제한 33, 오류 0.
  저장 시각을 미래로 지정해 보충이 없는 원자적 차감 경합을 검증했다. 운영 코드에 테스트 시계를 주입하지 않았다.
- 별도 실제 TIME 실험: 4개 클라이언트/총 80회/r=10/B=3, 집중 실행에서 610ms/허용 8.
  `B + floor(r × Δms / 1000)` 이내였고 초기 버스트를 초과해 보충되는 것도 확인했다. 처리량 벤치마크가 아니다.
- 실제 보충(2/초, 최소 500ms), 반복 거절 시 부분 credit 보존, 긴 유휴 후 버스트 상한,
  클라이언트 재생성/스크립트 캐시 삭제 시 예산 유지, 역행 분기, 설정 충돌/잘못된 상태 무변경을 검증했다.
- CLIENT PAUSE 1500ms/읽기 timeout 250ms/연결 1개에서 사용 중 연결 1을 확인했다.
  추가 호출은 대기 없이 UNAVAILABLE, 기존 호출은 timeout으로 UNAVAILABLE이며 해제 후 재사용했다.
  닫힌 포트, context 종료, 기본 비활성, 잘못된 활성 설정도 검증했다.
- 첫 `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`: **154개 통과 / 실패·오류·스킵 0**,
  BUILD SUCCESSFUL(9분 36초), 22개 suite/9개 작업 모두 실행.
- 추가 경계 테스트에서 첫 연결 생성이 멈췄을 때 풀 설정만으로는 추가 호출을 즉시 거절하지 못하는 것을 재현했다.
  응답 없는 loopback TCP 연결/자리 1개 조건에서 200ms 이내 거절 기대가 실제 2046ms로 실패했다(단독 실행 1개 실패, 11초).
  연결 풀의 생성 경합이 소진 검사보다 먼저 실행되므로, 풀 진입 전 같은 크기의 세마포어 tryAcquire로 연결 생성까지 상한에 포함했다.
- 수정 후 `test --tests '*RateLimitConfigurationTest' --tests '*RedisRateLimiterTest'`: **13개 통과 / 실패·오류·스킵 0**(12초).
  첫 연결 경합 테스트의 200ms 이내 거절과 기존 공유 quota/timeout/보충 테스트 모두 통과했다.
- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`: **155개 통과 / 실패 0 / 오류 0 / 스킵 0**,
  BUILD SUCCESSFUL(9분 24초), 22개 suite/9개 작업 모두 실행. 기존 142개 + 신규 13개를 최종 코드로 재실행했다.
  최종 실제 TIME 실험도 603ms/허용 8로 공유 rate/burst 상한 이내였다.
- 테스트 컨테이너/Java 21 검증 JVM/caffeinate 잔존 없음. 기존 notification-lab-mysql-1은 healthy 유지.
- 실행 JAR에 제한기/설정/Jedis 6.0.0과 Lua 원문 일치 확인. 테스트 진입점/HTTP Mock 클래스 미포함.
  이번 단계에서 JAR 별도 기동 smoke는 실행하지 않았다.
- Compose 구문 검사, 문서 상대 링크/코드 블록과 diff 공백 검사 통과.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 기본 main/HEAD c95a444 확인.
  원격 푸시는 하지 않았다.

### 한계와 다음 단계

- 아직 실제 공급자 발송을 제한하지 않는다. 다음은 최초 발송/재시도를 같은 quota에 연결하고
  부족한 quota 때문에 발송 시도 횟수/lease를 소모하거나 미완료 offset을 넘기지 않는지 검증하는 단계다.
- Redis 오류를 허용하지 않는 컴포넌트 계약까지 검증했다. 전체 파이프라인의 Redis 장기 장애/복구,
  pause/resume와 poll/heartbeat, Circuit Breaker 및 우선순위 배분은 남은 항목이다.
- 클라이언트 4개는 하나의 JVM에서 독립 연결 풀을 사용했다. 별도 앱 JVM 4개, failover/replication/Cluster,
  Redis 프로세스 재시작/AOF 복원과 메모리 상한 도달은 이번에 실험하지 않았다.
- 역행은 저장된 미래 시각으로 분기를 검증했으며 실제 OS 시계를 변경하지 않았다. 시계 전진/상태 손실은 버스트를 다시 허용할 수 있다.
  AOF everysec/noeviction도 모든 장애에서 예산 보존을 보장하지 않는다.
- 허가 시점과 실제 HTTP 호출 시점의 차이, 공급자의 별도 fixed-window 계약도 후속 통합에서 고려해야 한다.
- 1만 건 정합성 실험·운영 처리량 벤치마크·원격 CI는 이번에 실행하지 않았다.
- DB migration·기존 로컬 DB/.env/IDE 설정 변경 없음. 사용자 검토 전 원격에 푸시하지 않는다.

## 2026-10-16: S6 다섯 번째 단계 — 최초 발송/재시도 공통 quota

### 문제·대안·선택

- Redis 제한기를 Worker에 연결하되, DB 선점 후 기다리거나 quota 부족을 공급자 실패로 기록하면
  실제 발송 전 시도 횟수/lease/재시도 예산을 소모한다. 모든 레코드 앞에 무조건 적용하면 완료 재소비도 Redis에 의존한다.
- WorkerStore에 쓰기 없는 NEEDS_PERMIT 결과를 추가했다. 이벤트/세대/task/상태/due/lease 검증 후 발송 후보만 반환하고
  트랜잭션 밖에서 quota를 기다린다. 허가 뒤 새 트랜잭션으로 다시 검증한 다음 시도/lease를 만든다.
- 완료/이전 세대 재소비와 시도 상한 소진 처리는 허가를 요구하지 않는다.
  상한 소진은 기존 UNKNOWN/최종 실패/DLQ 저장을 유지하며 HTTP를 호출하지 않는다.
- `app.rate-limit.client-enabled=true`가 이제 비동기 Worker의 최초/재시도에 적용된다. 기본 false와 memory/sync 비교 프로필은 기준선이다.
  같은 공급자 키/rate/burst를 공유한다. API 계약과 DB migration은 변경하지 않았다.
- WorkerQuota는 처리 자리 안에서 기본 2000ms/최대 5000ms 동안 LIMITED를 재확인한다(최소 간격 25ms).
  새 executor/무제한 큐 없이 소비 스레드에서 기다린다. timeout/UNAVAILABLE/interrupt/종료는 예외로 미완료 offset을 보존한다.
  Redis 오류는 즉시 소비 중지, 원인 해결 후 명시적 재시작 정책이다. 자동 pause/resume는 다음 항목이다.
- Redis 명령 전후로 대기 예산을 확인하며 늦은 허가는 사용/환불하지 않는다. 명령 자체를 강제 취소하는 전체 deadline은 아니다.
  quota 중단/경합에서 소비한 허가와 실제 HTTP 호출 수는 다를 수 있다.
- 종료 시 WorkerAdmission 정지 표시 후 WorkerQuota 대기자를 깨워 기존 lifecycle 종료 대기와 오류 처리기가 경합하지 않게 했다.
- [문제·대안·선택·트랜잭션·복구·검증](S6_WORKER_QUOTA.md), README/PLAN과 관련 S6 문서를 갱신했다.

### 실제 검증과 테스트 구성 수정

- 첫 `test --tests '*WorkerQuotaTest'`: **6개 통과**(7초).
- 최초 집중 실행은 12개 중 3개 실패(46초). 테스트가 서로 다른 작업에 같은 lease token을 사용해 UNIQUE 제약에 걸렸고,
  CLIENT PAUSE 5000ms의 해제용 연결이 3000ms 읽기 timeout으로 실패했다. 같은 Redis를 쓰는 다음 Relay 사례도 대기 확인에 실패했다.
  중단 시간을 1500ms로 줄이고 해제 후 PING 복구를 확인하며, 테스트 작업마다 다른 token을 사용하도록 수정했다.
- 두 번째 집중 실행은 12개 중 1개 실패(36초). 수정한 테스트 token의 접두어+UUID가 실제 36자 컬럼 길이를 넘어 실패했다.
  테스트 token을 36자 UUID로 맞췄다. 운영 코드의 제약이나 검증 기대값을 완화하지 않았다.
- 늦게 도착한 ALLOWED 거절 단위 사례와 종료 직후 DB/offset 검증을 보강했다.
- `./gradlew --no-daemon --console=plain test --tests '*WorkerQuotaTest' --tests '*WorkerQuotaIntegrationTest'`:
  **13개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(37초). 단위 7개 + 통합 6개다.
- 실제 MySQL/Kafka/Redis/HTTP, 자동 Relay, HTTP 500: 최초+재시도 허가/HTTP/이력/offset 각각 3, DLQ 1.
  재시도 quota 대기 중 WAITING_RETRY/시도 1을 보존하고 다른 DB 연결에서 task UPDATE를 500ms 이내 완료했다.
- 같은 group/Redis 키를 쓰는 앱 context 2개, r=1/B=1: 둘 다 quota 대기할 때 시도/HTTP/offset 0, worker_token 없음.
  이후 각 앱 허가 1/합산 HTTP·시도·offset 2로 완료했다. 대기 중 task UPDATE로 잠금 해제를 확인했다.
- quota wait 100ms: 같은 파티션의 2건 모두 시도/offset 0을 유지한 채 소비 중지.
  테스트 예산 복원/명시적 재시작 후 각각 1회 처리했다. 이후 잘못된 Redis 상태에서도 완료 재소비는 추가 허가/HTTP 없이 offset만 3으로 처리했다.
- Redis CLIENT PAUSE 1500ms/클라이언트 timeout 100ms: UNAVAILABLE로 미선점/미커밋 중지, 해제 후 재시작하여 시도/HTTP/offset 1.
- quota 대기 중 context 종료: 종료 후 DB QUEUED/시도 0/offset 0/HTTP 0 확인. 새 context에서 시도/이력/HTTP/offset 1로 복구했다.
- 만료 시도 probe: 기존 STARTED/시도/토큰 무변경. 상한 소진 작업은 허가/HTTP 0으로 UNKNOWN/최종 실패/DLQ를 저장한 후 offset 1.
- 각 사례는 격리 MySQL 컨테이너의 별도 schema를 쓴다. 자동 Relay 사례 외에는 파티션/중단 경계를 통제해 직접 Kafka 발행했고,
  원래 Outbox는 PENDING으로 유지했다. 테스트 Redis 미래 시각/예산 복원은 관찰·복구 준비용이며 운영 초기화 기능을 추가하지 않았다.
- 첫 전체 `build --rerun-tasks`: 168개 중 167개 통과, 기존 OutboxProcessCrashTest 1개 실패(9분 15초).
  해당 사례에서 KafkaAdmin listNodes timeout과 bootstrap broker 연결 끊김이 이어져 ACK 신호 파일이 생성되지 않았다.
  새 quota 13개를 포함한 다른 테스트는 통과했다. 이 결과를 전체 통과로 간주하지 않는다.
- 실패 사례만 `test --tests '*OutboxProcessCrashTest'`로 새 컨테이너에서 재실행: **1개 통과**, BUILD SUCCESSFUL(47초).
  코드/기대값/timeout 변경 없이 재현되지 않았다. 원래 브로커 연결 실패의 근본 원인은 확정하지 않았다.
- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **24개 클래스 / 168개 테스트 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(Gradle 출력 24분 7초), 종료 코드 0.
  Outbox 강제 종료 사례와 새 quota 13개를 포함해 전체 XML 결과를 확인했다.
- 실행 JAR에 WorkerQuota/Disposition, Redis Lua/Jedis가 포함되고 테스트/Mock 서버 클래스는 제외됨을 확인했다.
  WorkerQuota의 JAR 바이트와 컴파일 산출물이 일치했다. 문서 상대 링크/코드 블록과 `git diff --check`를 확인했다.
- 테스트 후 컨테이너와 Java/caffeinate 자식 프로세스가 남지 않았다. 기존 로컬 MySQL 컨테이너는 healthy다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 기본 main/HEAD c95a444 확인. 원격 푸시는 하지 않았다.

### 한계와 다음 단계

- 다음은 소비 pause/resume와 poll/heartbeat 유지 검증이다. 현재 quota 대기는 소비 스레드와 Worker 처리 자리를 사용한다.
  FIFO 대기/Redis 명령/HTTP/DB 지연까지 합산하므로 모든 장애에서 poll 간격을 보장하지 않는다.
- 짧은 Redis 응답 중단과 수동 재시작은 검증했다. 장기 장애, 상태 유실/예산 복원, Redis 재시작/AOF/failover는 별도 항목으로 남긴다.
- 앱 2개는 하나의 테스트 JVM 안의 독립 context/소비자/연결 풀이다. 별도 호스트/JVM 조합과 처리량 벤치마크는 이번 범위가 아니다.
- 앱 간 공정성/우선순위, Circuit Breaker, 429 Retry-After는 구현하지 않았다.
  허가 후 실제 HTTP까지의 지연과 불확실한 공급자 수락/중복 가능성도 그대로다.
- 1만 건 실험·실행 JAR 별도 기동 smoke·원격 CI는 이번에 실행하지 않았다.
- 기존 로컬 DB/.env/IDE 설정은 변경하지 않았다. 사용자 검토 전 원격에 푸시하지 않는다.


## 2026-10-17: S6 여섯 번째 단계 — quota pause/resume와 poll 유지

### 문제·대안·선택

- 앞 단계의 유한 동기 대기는 quota를 기다리는 동안 소비 스레드/Worker 처리 자리를 썼다.
  정상 한도 부족이 오래가면 대기 초과로 중지되며 대기 예산을 단순히 늘리면 max.poll.interval 위험이 생긴다.
- 별도 executor/비동기 offset 추적 대신 Spring Kafka의 `handleOne=false` 보관 레코드와 컨테이너 pause를 선택했다.
  실제 의존성 3.3.16 소스와 공식 문서에서 보관·pause poll·리밸런스 pending 정리 계약을 확인했다.
- `pause-enabled=true`(기본): DB 선점 전 Redis 한 번 확인 → LIMITED 안전 예외 → 처리 자리 반환 → 부모 컨테이너 pause.
  100~60000ms 이후 resume만 요청하며 같은 레코드/DB 상태/허가를 다시 검사한다. 최초/Retry 공통이다.
  `client-enabled=false` 기본은 유지한다. 이전 유한 대기는 `pause-enabled=false` 비교 모드로 보존한다.
- 오류 처리기의 seek/ack-after-handle을 false로 하고 미완료 레코드를 recover/skip하지 않는다.
  UNAVAILABLE/DB/이벤트/진입 제어 오류는 기존 중지 정책을 유지하며 종료 중 별도 stop 경합을 피한다.
- 앱 부모 컨테이너당 예약 하나, 내부 예약 맵 최대 3개, 재개 전용 스레드 1개다.
  기본 poll 1건/소비 스레드 최대 3개에서 보관 레코드도 앱당 최대 3개다. Kafka fetch buffer 전체 상한은 아니다.
- 중지 이벤트에서 예약 취소/큐 제거/pause 요청 해제, context 종료에서 예약 취소/스케줄러 종료를 구현했다.
  예약 객체를 비교해 오래된 취소 콜백이 새로운 pause를 해제하지 못하게 한다.
- poll timeout 500ms, pause poll timeout 100ms. 기본 max.poll.interval 60000ms는 유지한다.
  pause/resume 요청 수와 남은 재개 예약 수를 고정 이름의 메트릭으로 추가했다.
- [문제·대안·선택·처리 경계·설정·실험](S6_CONSUMER_PAUSE.md), README/PLAN과 이전 단계 문서를 갱신했다.

### 실제 검증

- 첫 집중 실행 21개 중 20개 통과, 기존 동기 비교 모드 다중 앱 사례 1개 실패(1분 28초).
  최종 PROVIDER_ACCEPTED 기대 시 QUEUED였고 처리 오류로 소비가 중지됐다. 원래 오류는 payload 보호를 위해 감춰져 있어
  원인을 단정하지 않았다. 상태 진단에 quota 메트릭을 추가했다. 구현/완료 조건/timeout을 완화하지 않았다.
- 같은 사례 단독 재실행: **1개 통과**, BUILD SUCCESSFUL(30초).
- pause/heartbeat 테스트에서 이름이 일치하는 Kafka 메트릭이 실제 존재하는지 검증을 추가했다.
  리밸런스 테스트는 두 번째 앱 할당 후 양쪽 pause/offset 0을 확인하도록 관찰 구간을 보강했다.
- `test --tests '*WorkerQuotaTest' --tests '*WorkerQuotaIntegrationTest'`: **21개 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(1분 28초). 단위 9개 + 통합 12개다.
- max.poll.interval=5000ms 상태에서 7초 이상 pause 유지, last-poll-seconds-ago<2, heartbeat 증가,
  rebalance 횟수와 consumer member 불변. DB 시도/HTTP/offset/Worker active=0을 유지하고 다른 DB 연결의 UPDATE도 완료했다.
  자동 재개 뒤 같은 파티션 2건의 시도/HTTP/offset=2를 확인했다.
- 실제 Relay/HTTP 500에서 최초+재시도 허가/시도/HTTP/offset=3, DLQ Outbox=1.
- pause 후 Redis 상태 오류는 UNAVAILABLE로 미선점/미커밋 중지 후 명시적 재시작으로 복구했다.
- 컨테이너 stop/start와 context 종료/재생성에서 예약 정리와 1회 처리 복구를 검증했다.
- pause 중 다른 앱 context 합류/재할당에서 미완료 작업이 각 1회 처리되고 허가/HTTP/offset 합계=2임을 확인했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **24개 클래스 / 176개 테스트 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(12분 22초), 종료 코드 0.
  집중 실행에서 실패했던 다중 앱 비교 모드를 포함한 전체 XML 결과를 확인했다.
- 실행 JAR의 WorkerPauseErrorHandler/QuotaDeferred 바이트가 컴파일 산출물과 일치하며 테스트/Mock 서버 클래스는 제외됐다.
  문서 상대 링크/코드 블록과 `git diff --check`를 확인했다. JAR 별도 기동 smoke는 이번에 실행하지 않았다.
- 테스트 컨테이너와 Java/caffeinate 프로세스가 정리됐고, 기존 로컬 MySQL 컨테이너는 healthy다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444 확인. 푸시하지 않았다.

### 한계와 다음 단계

- 검증 범위는 quota pause 동안의 poll 유지다. WorkerAdmission/DB/HTTP의 긴 동기 처리까지 poll 간격을 보장하지 않는다.
- 부모 컨테이너 전체 pause라 다른 파티션도 영향을 받는다. 앱 간 공정성/우선순위와 운영자 수동 pause 제어 조합은 구현하지 않았다.
- 정상 quota 부족의 전체 대기 시간은 제한하지 않으며 Redis 오류는 자동 재개하지 않는다.
  Redis 장기 장애/상태 유실·failover 정책은 별도 항목으로 남긴다.
- 리밸런스 사례는 같은 테스트 JVM의 독립 앱 context다. 별도 호스트/JVM·운영 처리량·1만 건 정합성 실험·원격 CI는 이번 범위가 아니다.
- DB migration, 사용자 로컬 DB/.env/IDE 설정을 변경하지 않았다. 다음은 Circuit Breaker와 half-open 복구다.

## 2026-10-17: S6 일곱 번째 단계 — 공급자 회로 차단과 half-open 복구

### 문제와 구현

- quota는 속도를 제한하지만 공급자 장애를 판단하지 않는다. 반복 5xx 중 새 알림까지 발송 시도를 소모하는 문제에 대응했다.
- 연속 관측 실패 기준의 프로세스별 Circuit Breaker를 선택했다. CLOSED/OPEN/HALF_OPEN과 세대별 permit을 직접 구현했다.
  라이브러리의 실패율/슬라이딩 윈도우나 전역 회로까지 구현한 것은 아니다.
- 기본은 꺼짐, 비동기 HTTP 모드에서 선택한다. 기본 임계값 3(1~20), cooldown 5000ms(100~60000).
  monotonic clock을 사용하고 HALF_OPEN에서는 앱당 한 permit만 허용한다.
- Worker는 DB 확인 뒤 회로 → quota → DB 재검증/선점 → HTTP → 회로 결과 → DB 완료 → offset 순서로 처리한다.
  OPEN 보류는 시도/lease/Redis 허가를 소모하지 않는다. 완료 재소비는 두 gate를 우회한다.
- 5xx와 통신/알 수 없는 응답은 실패로 집계한다. 429/개별 요청 오류/로컬 자원 오류/내부 앱 오류는 제외한다.
  늦은 이전 세대 결과는 현재 회로 상태를 바꾸지 않는다.
- HTTP 전 quota/DB 오류나 경합으로 permit을 쓰지 못하면 자동 반환한다. HALF_OPEN 탐침이 영구 점유되는 것을 막는다.
- 기존 부모 컨테이너 pause/poll/resume에 회로 보류를 연결했다. 예약 상한/종료 취소를 유지하고 회로별 메트릭을 추가했다.
- [문제·대안·선택·트랜잭션·설정·검증·한계](S6_CIRCUIT_BREAKER.md), README/PLAN과 이전 pause 문서를 갱신했다.

### 실제 검증

- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*ProviderCircuitBreakerTest' --tests '*WorkerCircuitBreakerIntegrationTest'`:
  **2개 클래스 / 25개 테스트 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(40초), 종료 코드 0.
- 단위 21개: 실패 분류·성공 초기화, cooldown 경계, 단일 탐침, 탐침 실패 재차단,
  오래된 성공/실패 무시, 취소·제외 결과의 탐침 반환, 중복 complete/close, 비활성화와 잘못된 설정 거절.
- 통합 4개: 실제 MySQL 8.4.8/Kafka 4.0.2/Redis 7.4.11와 loopback HTTP 서버. 사례별 schema/토픽/group/키 격리.
  실제 Relay의 500 두 번 뒤 pause에서 시도/HTTP/허가/offset=2, Worker active=0, DB UPDATE 500ms 이내 완료.
  202로 바꾼 후 자동 탐침으로 이력=실패/실패/수락, HTTP/허가/offset=3을 확인했다.
- 소비 스레드 3개에서 HALF_OPEN HTTP 1개와 나머지 QUEUED/시도 0을 관찰했다.
  탐침 500에서 다시 OPEN, 다음 202에서 CLOSED로 복구했다.
- OPEN+잘못된 Redis 상태에서도 완료 재소비는 HTTP 없이 offset을 진행했다.
  새 작업의 HALF_OPEN permit 뒤 Redis 오류는 미선점/미커밋 중지하고 탐침 자리를 반환했다. 복원/명시적 재시작 후 수락했다.
- OPEN pause 중 context 종료에서 예약 0/기존 offset 보존, 새 context에서 미처리 작업 1회 수락을 확인했다.
- 집중 테스트 뒤 영구 실패/내부 실패의 실제 상태 enum 분류와 Redis quota 비활성+회로 활성 조합을 보강해 전체 빌드에 포함했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **26개 클래스 / 201개 테스트 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(11분 36초), 종료 코드 0.
  최종 XML에서 보강한 회로 단위 21개/통합 4개와 기존 회귀를 모두 확인했다. 이번 집중/전체 실행에서 실패는 없었다.
- 실행 JAR의 회로/permit/보류 예외와 Worker/오류 처리기 바이트가 컴파일 산출물과 일치하며 테스트/Mock 서버 클래스는 제외됐다.
  문서 상대 링크/코드 블록과 `git diff --check`를 확인했다. JAR 별도 기동 smoke는 이번에 실행하지 않았다.
- MySQL/Kafka/Redis 테스트 컨테이너와 Java/caffeinate 프로세스 종료를 확인했다. 기존 로컬 MySQL은 healthy다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444 확인. 푸시하지 않았다.

### 한계와 다음 단계

- 프로세스별 회로라 재시작하면 CLOSED이며 앱마다 별도 탐침을 허용한다. 전역 단일 탐침/영속 회로가 아니다.
- 기존 세대에서 이미 허가한 작업은 OPEN 뒤 HTTP를 시작하거나 끝낼 수 있다. 늦은 결과의 상태 변경만 막는다.
- HALF_OPEN에서 DB가 오래 멈추면 탐침 자리도 묶일 수 있다. 기존 호출과 새 탐침의 중첩을 피하려고 시간만으로 permit을 반환하지 않는다.
- 부모 전체 pause·전체 대기 시간 무제한, 공급자 수락 후 DB 저장 전 중단의 불확실성과 외부 중복 가능성은 남아 있다.
- 별도 호스트/운영 처리량/새 1만 건 정합성 실험/원격 CI는 이번에 실행하지 않았다.
- DB migration, 사용자 로컬 DB/.env/IDE 설정을 변경하지 않았다. 다음은 Redis 장기 장애/예산 유실·failover 정책이다.
  S6 전체 완료로 표시하지 않으며 우선순위/자원 분리는 시작하지 않았다.

## 2026-10-17: S6 여덟 번째 단계 — Redis 장애·예산 유실의 fail-closed 정책

### 문제와 구현

- 기존 연결 오류 중지는 유지하되, quota 키가 없을 때 초기 버스트가 재생성되는 빈틈을 막았다.
  가용성 우선 fail-open/앱별 fallback 대신, 예산을 확인하지 못하면 새 발송을 시작하지 않는 정책을 선택했다.
- Lua 상태 v2는 키 부재·예상 밖 TTL·구버전/정책 충돌·손상된 상태에서 UNAVAILABLE을 반환한다.
  자동 생성/TTL 제거/상태 덮어쓰기를 하지 않으며 Worker는 미선점·미커밋 상태로 중지한다.
- 운영자 전용 `initialize-provider-quota.lua`: 존재하지 않는 키만 현재 Redis 시각/credit=0으로 원자적 생성한다.
  기존 키는 타입/내용과 무관하게 거절하며 이름/rate/burst 범위를 검증한다. Worker가 이 스크립트를 자동 호출하지 않는다.
- **호환성 변경:** 최초 설치도 초기화가 필요하며 기존 version=1은 새 앱에서 사용할 수 없다.
  모든 발송 주체 중지·기존 허가/HTTP 정리·예산/증거 확인·B/r 대기 후 통제된 v2 초기화 절차를 문서화했다.
  단순 연결 장애에서 신뢰할 수 있는 기존 v2 예산은 유지하고 앱만 명시적으로 재시작한다.
- 정상 형식의 오래된 snapshot은 자동 감지하지 못한다. 실제로 소비한 credit을 되돌리면 다시 허가되는 한계를 재현했다.
  자동 Sentinel/Cluster failover를 지원한다고 주장하지 않으며, 전환 전에 전체 발송 중지와 통제된 복구가 필요하다.
- 기존 quota/회로 테스트는 초기 예산 fixture를 명시적으로 준비해 이전 관찰 조건을 유지했다.
  학습 문서 [문제·대안·정책·최초 초기화·v2 전환·장애 복구·검증 한계](S6_REDIS_RECOVERY.md), README/PLAN과 관련 S6 문서를 갱신했다.

### 실제 검증

- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*RedisRateLimiterTest' --tests '*RateLimitConfigurationTest' --tests '*WorkerQuotaIntegrationTest' --tests '*WorkerCircuitBreakerIntegrationTest'`:
  **4개 클래스 / 38개 테스트 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(2분 14초), 종료 코드 0.
- 실제 Redis에서 부재/삭제 후 자동 생성 없음, 명시적 초기화 credit=0/TTL 없음, r=1의 실제 시간 1초 후 첫 허가를 확인했다.
  기존/잘못된 키 무변경, 초기화 동시 호출 4개 중 1개 생성, 잘못된 설정 거절, TTL 상태 무변경 거절을 검증했다.
- Docker Redis 안에서 문서와 같은 `redis-cli -e --eval /dev/stdin` 실행을 검증했다.
  최초 성공 응답과 기존 키 재호출의 0이 아닌 종료 코드를 확인했다.
- 실제 Redis SIGKILL 후 API 2건 접수/Relay 발행을 유지했다. 6초 관찰 중 새 시도/HTTP=0, 기존 offset=1 유지,
  Worker active/재개 예약=0, UNAVAILABLE 횟수 불변으로 자동 재시도/로컬 fallback 부재를 확인했다. 다른 DB UPDATE도 500ms 이내 완료했다.
- 동일 Redis 컨테이너 start 후 AOF의 예산 필드가 저장값과 같음을 확인했다. Redis 복구만으로 소비는 시작하지 않았다.
  명시적 Worker 재시작 뒤 초기 1건+장애 중 2건의 각 이력은 수락 1회, HTTP/offset 합계=3이었다.
- quota 키 삭제 후 앱 context를 재생성해도 QUEUED/시도·HTTP·offset=0, 키 부재를 유지했다.
  명시적 credit=0 초기화와 Worker 재시작 후 2건이 각각 1회 수락되고 HTTP/offset=2가 됐다.
- 집중 검증 후 장기 중지 관찰에 worker_token 부재 직접 검증도 보강해 전체 빌드에 포함했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **26개 클래스 / 210개 테스트 통과 / 실패·오류·스킵 0**, BUILD SUCCESSFUL(10분 29초), 종료 코드 0.
  최종 XML에서 새 9개 사례와 기존 회귀를 확인했다. 이번 집중/전체 실행에서 실패는 없었다.
- 실행 JAR의 제한/초기화 Lua 바이트가 소스와 일치하며 테스트/Mock 서버 클래스는 제외됐다.
  문서 상대 링크/코드 블록과 `git diff --check`를 확인했다. JAR 별도 기동 smoke는 이번에 실행하지 않았다.
- 테스트 컨테이너/Java/caffeinate 프로세스 종료를 확인했고 기존 로컬 MySQL은 healthy다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444 확인. 푸시하지 않았다.

### 한계와 다음 단계

- Redis 실패를 관측하기 전에 이미 발급한 허가와 진행 중 HTTP는 취소하지 않는다. 응답 유실 시 토큰 환불도 하지 않는다.
- 정상 형식의 snapshot rollback은 자동 차단하지 못한다. Sentinel/Cluster 자동 전환·실제 replica 승격·호스트/디스크 손실은 미검증이다.
  통합 테스트는 appendfsync=always의 동일 컨테이너 SIGKILL/start이며 Compose의 everysec에 대한 무손실 보장이 아니다.
- 6초 관찰은 중지·무재시도 계약 검증이다. 수시간 장애의 DB/Kafka 용량이나 운영 복구 시간을 측정하지 않았다.
  API 접수 유지에 따른 적체 증가와 알림 만료/보관 정책은 남아 있다.
- 별도 1만 건 정합성 실험/운영 처리량/원격 CI는 이번에 실행하지 않았다.
- DB migration, 사용자 로컬 DB/Redis 예산/.env/IDE 설정은 변경하지 않았다. 기존 v1 예산은 자동 전환하지 않았다.
- 다음은 실시간/캠페인 자원 분리와 공급자 한도 내 우선순위 배분이다. S6 전체 완료로 표시하지 않는다.

## 2026-10-18: S6 아홉 번째 단계 — 실시간·캠페인 자원과 예약 예산 분리

### 문제와 구현

- 캠페인이 공통 Worker/HTTP 자리와 quota를 점유하면 실시간 알림도 기다리는 문제에 대응했다.
  같은 JAR의 역할별 프로세스와 고정 예약을 선택했다. 단일 메모리 우선순위 큐/토픽만 분리/엄격 우선순위와의 비교는
  [학습 문서](S6_TRAFFIC_ISOLATION.md)에 정리했다. 캠페인 생성·대상자 확장·Batch는 S7에 남긴다.
- 기본 REALTIME의 기존 토픽/group과 v2 예산은 유지한다. 선택적 분리 모드의 CAMPAIGN은 `.campaign` 토픽/group을 사용한다.
  두 역할 모두 shared Redis/pause/비동기 실행을 요구하며 역할 간 토픽 이름 충돌과 잘못된 배분을 기동 시 거절한다.
- 접수한 프로세스의 역할을 notification/Outbox에 함께 저장한다. V7 migration은 기존 행을 REALTIME으로 보존하고
  복합 FK로 역할 불일치를 막는다. Relay는 역할/status/due 인덱스로 자기 역할만 선점한다.
- Worker는 DB 선점/회로/quota 전에 DB 역할을 검증한다. 잘못된 토픽에 들어온 메시지도 승격/자동 skip하지 않는다.
  최초/Retry/DLQ/선택 redrive의 역할을 유지하며 다른 역할의 Idempotency-Key 재사용과 redrive는 409다.
- 분리 모드는 하나의 Redis Hash/v3 Lua에서 두 credit을 원자적으로 보충하고 해당 몫만 소비한다.
  기본 전체 r=10/B=10에서 실시간 8/8, 캠페인 2/2. 여러 앱도 같은 몫을 공유하며 유휴 몫은 빌리지 않는다.
- v3 운영자 초기화는 없는 키에 두 credit=0만 생성한다. v2/v3/배분 충돌, 부재/TTL/손상은 fail-closed다.
  기존 버전의 snapshot rollback·이미 받은 허가·HTTP 결과 불확실성은 그대로 남는다.
- 각 역할의 Worker/HTTP/DB/Redis 풀과 pause/회로는 별도 앱 자원이며 MySQL/Kafka/Redis 서버·호스트는 공유한다.
  backlog/lag 지표도 역할별로 조회한다. 개별 앱 수 증가에 따른 자원 총량 증가는 운영자가 고려해야 한다.
- README/PLAN 및 기존 S6 문서의 후속 상태를 갱신하고, 명시적 v2↔v3 정책 전환과 구버전 혼합 금지를 문서화했다.

### 실제 검증

- 첫 compileTestJava는 기존 테스트 전용 Relay/종료 실험의 상속 생성자 2곳이 새 TrafficProperties 인자를 전달하지 않아 실패했다.
  두 fixture가 기존 REALTIME 역할을 명시하도록 수정했다.
- 최초 Redis/config 집중 실행: 2개 클래스/26개 테스트 통과, BUILD SUCCESSFUL(17초), 실패·오류·스킵 0.
- 최초 새 통합 실행: 5개 중 2개 통과/3개 실패. 테스트 HTTP 응답의 providerMessageId가 어댑터 계약에 맞지 않아
  성공 응답이 WAITING_RETRY로 분류됐다. 테스트 응답을 기존 `http-mock-UUID` 형식으로 수정했으며 공급자 검증은 완화하지 않았다.
- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*TrafficIsolationIntegrationTest' --tests '*RedisRateLimiterTest' --tests '*RateLimitConfigurationTest'`:
  **3개 클래스/32개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(36초), 종료 코드 0.
- 실제 Redis의 독립 클라이언트 4개/동시 48회 호출에서 실시간 허가 8/캠페인 허가 2를 대조했다.
  실제 시간 보충의 역할별 상한과 차용 없음, v2/v3 상호 거절/초기화/TTL/잘못된 상태 무변경 거절을 확인했다.
  split 초기화도 문서의 redis-cli 표준입력 방식으로 성공과 기존 키 거절의 nonzero exit를 확인했다.
- 실제 MySQL 8.4.8/Kafka 4.0.2/Redis 7.4.11와 공통 loopback HTTP 공급자, 역할별 독립 앱 context 2개로 검증했다.
  캠페인 HTTP/Worker 슬롯 1개가 사용 중일 때 실시간 완료/offset=1, 캠페인 offset=0을 확인한 후
  응답을 해제해 캠페인 두 작업이 각 1회 시도로 완료되는 것을 대조했다.
- 캠페인 quota pause의 미선점/worker_token 없음/offset=0과 실시간 진행을 확인했다.
  집중 검증 후 캠페인 Relay의 미발행 1건을 실시간 Relay가 가져가지 않는 조건과 역할별 미발행 지표를 보강했다.
  이 보강 검증 결과는 아래 전체 빌드에 포함한다.
- 캠페인 500 두 번 뒤 Retry/DLQ, 같은 역할 redrive 성공, 최초·재시도·redrive 허가 합계3/실시간 허가0을 확인했다.
  다른 역할 Idempotency-Key/redrive 409, 잘못된 토픽의 미선점·미커밋 중지, FK와 실제 V6→V7 기존 행 보존을 검증했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **27개 클래스/222개 테스트 실행, 220개 통과/2개 실패/오류·스킵 0**, BUILD FAILED(10분 41초), 종료 코드 1.
  실패 두 개는 기존 MySQL 테스트의 migration 개수 6 및 V7 이전 전체 행 비교 기대값이었다.
  적용 개수 7과 새 REALTIME 컬럼만 기대값에 추가하고 기존 모든 데이터/lease/시도 이력의 보존 비교를 유지했다.
- 위 전체 실행에서 보강한 캠페인 Relay 미발행/역할별 지표와 context 재시작 테스트까지 통과했다.
  캠페인 pause/종료 중 실시간 2건 완료, 미선점 캠페인 대기/미발행 2건은 재시작 후 각 1회 수락했다.
  기존 Kafka 중단/복구, JVM 종료/offset 복구, graceful shutdown, 회로, Redis 장애와 리밸런스 회귀도 통과했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*MySqlNotificationTest' build`:
  **1개 클래스/16개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(16초), 종료 코드 0.
  전체 실행 이후 기능 코드는 변경하지 않았다. 실패한 두 사례를 포함한 MySQL 테스트군만 재실행했다.
  두 실행의 XML을 클래스/테스트 이름으로 대조했을 때 고유 222개 모두의 최신 결과는 통과다.
  **단일 전체 실행 222개 무실패로 보고하지 않는다.** 마지막 HTML 보고서는 MySQL 16개 재실행 결과다.
- 실행 JAR의 v3 초기화/제한 Lua, V7 migration, 역할/Worker/Relay/제한기 class 바이트가 빌드 산출물과 일치했다.
  테스트 및 별도 HTTP Mock 서버 클래스는 알림 JAR에서 제외됐으며 문서 링크/코드 블록/`git diff --check`도 확인했다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444 확인. 푸시하지 않았다.

### 한계와 다음 단계

- 고정 몫은 양쪽의 quota를 예약하지만 실제 처리량/지연 SLO는 보장하지 않는다. 동적 차용/역할 내부의 전역 공정 순서는 없다.
- 독립 context 통합 검증이며 별도 OS 프로세스/호스트의 CPU·장애 격리를 측정하지 않았다.
  공유 DB/브로커/Redis/공급자의 장애와 전체 자원 포화는 양쪽에 영향을 줄 수 있다.
- 새 1만 건 정합성/대량 캠페인 부하/운영 처리량/원격 CI/별도 실행 JAR 기동 smoke는 이번에 실행하지 않았다.
- 새 migration 파일을 추가했지만 사용자 로컬 DB/Redis 예산/.env/IDE 설정에 직접 적용하지 않았다. 실제 테스트는 disposable schema/container만 사용했다.
- 테스트 컨테이너와 Gradle/테스트 Java/caffeinate 프로세스 종료를 확인했다. 기존 로컬 MySQL은 healthy다.
- S6를 정의한 로컬 실험 범위에서 완료 표시했다. 다음은 S7 캠페인 생성/시작/조회와 중복 시작 방지다.

## 2026-10-18: S7 첫 단계 — 캠페인 생성·조회와 영속 시작 요청

### 문제와 구현

- 중복 클릭·응답 유실·서로 다른 앱의 동시 시작에서 캠페인 정의와 시작 의도를 한 번 확정한다.
  [학습 문서](S7_CAMPAIGN_API.md)에 문제/대안/DB 유니크·조건부 갱신의 선택 이유와 실패 경계를 정리했다.
- 비동기 CAMPAIGN 역할에만 POST /campaigns, GET /campaigns/{id}, POST /campaigns/{id}/start를 추가했다.
  생성은 필수 Idempotency-Key와 정확한 정의 비교로 201/200/409를 구분한다.
  이름·제목·본문 길이와 targetCount 1~100만 JSON 정수를 검증한다. 소수/문자열의 암묵 변환도 거절한다.
- V8은 campaign 테이블만 추가한다. 키는 binary unique, audience는 SYNTHETIC_V1로 고정한다.
  DB CHECK가 대상 수/상태/시각 조합을 제한한다. 이전 migration이나 기존 알림·시도 이력은 변경하지 않았다.
- 시작은 별도 DB 트랜잭션에서 DRAFT를 START_REQUESTED로 바꾸고 최신 잠금 조회로 응답한다.
  최초 202, 중복 200이며 최초 시각을 유지한다. 생성 충돌도 실패 트랜잭션 롤백 후 기존 정의를 읽는다.
  호출자의 오래된 REPEATABLE READ 스냅샷과 롤백으로 접수 결과가 달라지지 않게 경계를 분리했다.
- START_REQUESTED는 시작 의도만 의미한다. 실제 Batch Job·대상자 확장·발송은 실행하지 않는다.
  README/PLAN을 이 범위에 맞게 갱신하고 S7 첫 체크박스만 완료했다.

### 실제 검증

- 집중 실행 1차: CampaignApiTest 9개 + MySqlNotificationTest 16개 중 **23개 통과/2개 실패**,
  BUILD FAILED(26초). 한 실패는 테스트용 트리거를 앱 계정으로 만들다가 MySQL SUPER 권한 부족으로 발생했다.
  다른 실패는 CHECK 위반이 DataIntegrityViolationException으로 번역된다는 테스트의 가정이었다.
  격리 컨테이너의 트리거 DDL에만 기존 테스트와 같은 root 연결을 사용하고,
  CHECK 검증은 DataAccessException의 실제 MySQL 오류 코드 3819를 대조하도록 고쳤다.
  앱의 권한이나 DB 제약은 완화하지 않았다.
- 잘못된 targetCount의 암묵 숫자 변환을 방지하도록 전용 필드 역직렬화와 HTTP 오류 검증을 추가했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*CampaignApiTest' --tests '*MySqlNotificationTest'`:
  **2개 클래스/25개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(30초), 종료 코드 0.
- 실제 MySQL 8.4.8/Kafka 4.0.2와 CAMPAIGN 2개/REALTIME 1개 독립 앱 context를 사용했다.
  두 앱에 동시 시작 12건을 보내 202 1건/200 11건, 같은 결과/최초 시각/저장 행 1개를 대조했다.
  동시 동일 생성은 201 1건/200 11건, 상충 정의 생성은 201 1건/409 11건이며 각각 행 1개다.
- 앱 context 재시작 뒤 조회·중복 시작·생성 재요청이 기존 시작 상태를 유지했다.
  이전 caller 트랜잭션 스냅샷이 있어도 커밋된 결과를 관측하며 caller 롤백 후에도 시작 의도는 유지됐다.
- 테스트용 AFTER UPDATE 트리거로 시작 변경 중 실패를 주입해 503과 DRAFT/시각 null 롤백을 확인했다.
  트리거 제거 뒤 같은 ID로 202 수락·200 재요청을 확인했다. SQL/테스트 본문은 오류 응답에 노출되지 않았다.
- 잘못된 입력·키·중복 헤더·UUID·없는 캠페인·DB CHECK와 REALTIME 엔드포인트 404를 확인했다.
  생성·시작 후 notification/delivery_task/outbox_event/delivery_attempt 행, 캠페인 Kafka 토픽 end offset,
  앱의 Redis 허가 카운터는 모두 0이었다. 이번 캠페인 API 테스트는 Redis 컨테이너를 사용하지 않는다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build --rerun-tasks`:
  **28개 클래스/231개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(11분 13초), 종료 코드 0.
  XML 합계를 대조했다. 기존 Kafka 중단/복구, 프로세스 종료/offset 복구, graceful shutdown,
  재시도/DLQ, Redis 장애·예산, 회로, 역할 분리와 리밸런스 회귀를 포함한 단일 전체 실행 결과다.
- 실행 JAR 안의 캠페인 클래스와 V8 migration 바이트가 빌드 파일과 일치했다.
  테스트/별도 HTTP Mock 서버 클래스는 알림 JAR에서 제외됐다. 문서 링크/코드 블록/`git diff --check`를 확인했다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444를 확인했다.
  기존 main 이력 위에 로컬 커밋하며 푸시하지 않는다.
- 테스트 컨테이너와 Java/caffeinate 프로세스 종료를 확인했다. 기존 로컬 MySQL은 healthy다.

### 한계와 다음 단계

- START_REQUESTED는 현재 실행기를 기다리는 영속 의도다. Batch 실행·자동 재개·진행률·취소·대상자별 작업은 아직 없다.
- SYNTHETIC_V1은 후속 가상 대상 규칙의 버전 식별자다. 실제 대상자 집합이나 100만 건을 생성/발송한 결과가 아니다.
- 캠페인 테스트의 재시작은 앱 context 종료/재생성이며 별도 캠페인 OS 프로세스 강제 종료 실험은 하지 않았다.
  1만 건 정합성 재실행/대량 부하/운영 처리량/원격 CI/별도 실행 JAR 기동 smoke는 이번에 실행하지 않았다.
- 사용자 로컬 DB, Redis 예산, .env, IntelliJ 설정에는 직접 변경을 적용하지 않았다. V8은 다음 새 앱 기동 시 적용된다.
  검증은 격리된 Testcontainers DB/토픽과 가상 데이터만 사용했다.
- 다음 단계는 고정된 가상 대상자 집합과 keyset pagination이다. 그 뒤 Batch checkpoint와 결정적 작업 ID를 연결한다.

## 2026-10-18: S7 두 번째 단계 — 고정 가상 대상자와 keyset 조회

### 문제와 구현

- 재시작/재조회 시 대상과 순서가 달라지지 않는 가상 집합이 필요하다.
  기존 DB 정의의 SYNTHETIC_V1과 targetCount로 순번 1~N, 수신자 ID synthetic-v1-번호를 고정했다.
  별도 전체 목록이나 DB seed를 만들지 않고 요청한 페이지의 구성원만 계산한다.
- CAMPAIGN 앱에 GET /campaigns/{id}/audience?after=0&limit=100을 추가했다.
  숫자 ordinal을 키로 `after < ordinal <= targetCount`를 최대 1,000개 반환한다.
  다음 키 nextAfter가 null이면 종료이며 after=targetCount는 빈 페이지다.
  페이지 크기는 다음 요청에서 변경할 수 있고 동일 키/크기는 동일 대상을 반환한다.
- 잘못된 커서/크기는 400, 없는 캠페인은 404다. 지원하지 않는 버전/손상된 정의는 503으로 거절한다.
  DRAFT/START_REQUESTED에서 조회할 수 있으며 읽기가 캠페인 상태나 발송 진행 위치를 변경하지 않는다.
  after는 인증/캠페인 식별 토큰이 아니므로 campaignId와 함께 보관해야 한다.
- [학습 문서](S7_CAMPAIGN_AUDIENCE.md)에 전체 메모리 목록/DB 스냅샷/가상 집합의 대안과 선택 이유,
  numeric key와 문자열 정렬의 차이, 이어 읽기·checkpoint 경계, HTTP 예제와 고정 해시를 기록했다.
  PLAN의 두 번째 항목과 README/API 문서를 갱신했다. V8과 기존 migration은 수정하지 않았다.

### 실제 검증

- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*CampaignApiTest' --tests '*SyntheticCampaignAudienceTest'`:
  **2개 클래스/18개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(20초), 종료 코드 0.
- 가상 대상 100,000명은 101페이지, 1,000,000명은 1,002페이지로 997/1,000 크기를 번갈아 순회했다.
  단조 증가 순번/총수와 UTF-8 ordinal:recipientId 줄 단위 SHA-256이 고정 기준값과 일치했다.
  깊은 키 999997부터 재개, 마지막 부분/빈 페이지, 크기 변경, 범위/오버플로/알 수 없는 버전 거절을 검증했다.
  반환 목록의 변경도 거절되어 호출자가 페이지 내용을 수정할 수 없다.
- 실제 MySQL 8.4.8/Kafka 4.0.2와 독립 앱 context로 2,003명 캠페인을 조회했다.
  기본 100개, 최대 1,000개와 마지막 3개/종료 빈 목록을 대조했다.
  다른 캠페인 생성과 시작 상태 전환 뒤 두 CAMPAIGN 앱의 동시 조회 12건이 같은 페이지를 반환했다.
  앱 context 재시작 후 after=1000에서 1001번부터 이어 읽었다.
- HTTP의 잘못된 값/UUID/없는 ID/REALTIME 404를 확인했다. 조회 전 DRAFT는 조회 후에도 DRAFT다.
  발송 관련 DB 행/Kafka end offset/Redis 허가 카운터 0을 대조했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **29개 클래스/240개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(11분 27초), 종료 코드 0.
  test 태스크는 실행됐고 XML 합계를 대조했다. 기존 Kafka 복구·프로세스 종료·Redis·회로·역할 분리·리밸런스 회귀를 포함한다.
- 실행 JAR의 캠페인 class 바이트 일치와 테스트/별도 Mock 서버 클래스 제외를 확인했다.
  문서 링크/코드 블록과 `git diff --check`를 확인했다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444를 확인했다.
  기존 main 위에 로컬 커밋하며 푸시하지 않는다. 테스트 컨테이너/Java/caffeinate는 종료됐고 기존 MySQL은 healthy다.

### 한계와 다음 단계

- 가상 집합의 keyset 열거를 검증했다. 실제 회원 테이블의 SQL keyset/인덱스 성능과 변경 중 스냅샷은 별도 범위다.
- 10만/100만 대상 열거는 정합성 검사이며 DB 저장·Kafka 발행·공급자 발송 부하 테스트가 아니다.
  이번에 별도 1만 건 정합성 태스크/원격 CI/실행 JAR 기동 smoke를 실행하지 않았다.
- 페이지 조회는 checkpoint를 저장하지 않으며 START_REQUESTED에서 실제 Batch 실행/발송은 아직 진행되지 않는다.
  재시작 검증은 앱 context 재생성이다. 실제 캠페인 프로세스 강제 종료 실험은 후속 Batch 연결 시 필요하다.
- 사용자 로컬 DB/Redis 예산/.env/IntelliJ는 변경하지 않았다. 신규 migration이나 대상자 전체 seed도 없다.
- 다음은 Spring Batch chunk checkpoint와 작업 인계/ACK, 재시작 시 동일 범위 중복 처리 검증이다.

## 2026-10-19: S7 세 번째 단계 — Batch checkpoint·Outbox 인계와 실패 재시작

### 문제와 구현

- chunk 일부만 저장되거나 checkpoint가 작업보다 앞서 커밋되면 재시작 때 누락/중복이 생길 수 있다.
  [학습 문서](S7_CAMPAIGN_BATCH.md)에 직접 Kafka 발행/단건 접수 API 호출/Outbox 인계의 대안과 선택 이유를 정리했다.
- 기존 Boot BOM의 Spring Batch 5.2.6을 사용한다. 동일 DataSource/transactionManager에 알림·발송 작업·Outbox·대상 매핑과
  ExecutionContext의 마지막 순번을 저장한다. Reader는 고정 집합의 마지막 커밋 순번 뒤를 읽는다.
  chunk 기본 100/상한 1,000, 실행 슬롯 1개, 대기열/skip/자동 retry는 없다.
- campaignBatch 명령은 START_REQUESTED UUID 하나만 받아 동기 실행하고 종료한다. DRAFT/없는 캠페인은 거절한다.
  같은 campaignId와 고정 Job 이름으로 FAILED/STOPPED 재시작, COMPLETED 재요청은 기존 실행을 반환한다.
  시간/run.id를 추가해 새 인스턴스로 중복 실행하지 않는다. 일반 앱 자동 실행은 비활성화했다.
- 명령은 전용 JVM을 UTC로 설정하고 Relay/Worker를 끈다. Batch 인프라 직접 활성화도 CAMPAIGN/UTC를 요구한다.
  다른 앱에서 Relay/Worker가 실행 중이면 앞 chunk의 Outbox부터 처리될 수 있다.
- V9는 공식 BATCH_* 메타데이터 스키마와 campaign_target을 추가한다. 기존 V1~V8/알림 이력은 변경하지 않는다.
  공식 프레임워크 식별자는 보존하고 업무 테이블은 snake_case/PK/unique/FK 규칙을 적용했다.
- 캠페인 ID/순번/kind로 notification/task/event ID를 고정한다. 매핑 PK와 각 ID unique가 중복을 제한한다.
  재생 시 기존 정의/ID를 확인하고 완료된 작업/시도/발행 상태를 초기화하지 않는다.
  DB 충돌은 조용히 무시하지 않고 chunk를 롤백한다. Writer 오류의 SQL/본문은 Batch 로그·실패 메시지에 붙이지 않는다.
- Batch COMPLETED는 DB 인계 완료다. Kafka 발행은 기존 Relay가 맡고 publish future 성공 후 PUBLISHED를 기록한다.
  ACK 결과 유실에 따른 Kafka 중복과 외부 발송 exactly-once 한계를 유지한다.
- README/API/대상자 문서와 PLAN을 갱신했다. checkpoint와 고정 ID 항목을 완료했고,
  강제 종료 후 소유권 확인·안전한 재시작 항목을 대량 부하 전에 추가했다.

### 실제 검증

- dependencyInsight로 Spring Batch 5.2.6 선택을 확인했다. Batch 코드 컴파일 성공.
- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*CampaignBatchTest' --tests '*CampaignApiTest' --tests '*MySqlNotificationTest'`:
  **3개 클래스/33개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(1분 5초), 종료 코드 0.
- 실제 MySQL 8.4.8/Kafka 4.0.2/Redis 7.4.11의 격리 DB/토픽을 사용했다.
  대상 7명/chunk 3에서 5번 매핑 INSERT 실패를 주입해 알림/작업/Outbox/매핑 각 3행과 checkpoint 3을 확인했다.
  새 앱 context에서 같은 JobInstance/새 JobExecution으로 4건을 읽고 총 7건/checkpoint 7로 완료했다.
- checkpoint 테이블 갱신 실패에서도 해당 chunk 업무 행이 함께 롤백됐다. 실패 원인 제거 후 같은 캠페인이 완료됐다.
  두 번째 앱의 동일 캠페인 실행을 진행 중 거절했고 JobExecution 1개/대상 6개를 확인했다.
- 대상 2건을 DB에 인계한 뒤 Kafka ACK future를 보류했을 때 레코드 1개/PROCESSING 1개/PUBLISHED 0개였다.
  브로커 수락 후 ACK 불확실성 주입과 Relay 재시도로 Kafka 3레코드/Outbox PUBLISHED 2건을 확인했다.
  실제 Worker의 공급자 시도는 2회였고 offset 합계 3이었다. 완료 후 Writer 재생에서도 시도/작업/발행 상태가 유지됐다.
- 별도 JVM 명령 실행과 완료 재실행은 종료 코드 0, DRAFT 거절은 1이었다.
  Batch 명령의 Relay/Worker 비활성화로 명령만 실행한 토픽 레코드는 0이었다.
- UTC 메타데이터와 고정 ID 기준값/checkpoint/실행 조건 단위 검증을 보강했다.
  `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*CampaignBatchTest' --tests '*CampaignCheckpointTest'`:
  **2개 클래스/11개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(30초), 종료 코드 0.
  command JVM의 저장 CREATE_TIME이 UTC 현재 시각과 일치하는 범위인지 확인했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **31개 클래스/251개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(11분 31초), 종료 코드 0.
  XML 합계를 대조했다. 일반 캠페인 앱에 JobRepository가 없고 자동 생성 JobInstance가 0개인 것도 확인했다.
  기존 비교 프로필/비동기/리밸런스/종료/Redis/회로/역할 분리 회귀를 포함한다.
- 실행 JAR의 Batch class·V9 바이트 일치, Batch 5.2.6 의존성, 기존 HTTP main 유지,
  테스트/별도 Mock 서버 클래스 제외를 확인했다. 문서 링크/코드 블록/`git diff --check`도 확인했다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444를 확인했다.
  기존 main 위에 로컬 커밋하며 푸시하지 않는다. 테스트 컨테이너와 Java/caffeinate가 종료됐고 기존 MySQL은 healthy다.

### 한계와 다음 단계

- FAILED 뒤 새 앱 context에서 같은 인스턴스를 재시작하는 경로와 별도 JVM의 정상 명령을 검증했다.
  Batch JVM을 강제 종료해 STARTED/UNKNOWN이 남은 상태의 안전한 복구는 아직 구현/검증하지 않았다.
  진행 중으로 남은 실행을 자동 FAILED로 바꾸거나 새 인스턴스로 우회하지 않는다.
- 다음은 강제 종료 후 실제 소유권 종료 확인/안전한 재시작 절차다. 이후 10만→100만 영속 인계/발송 부하를 진행한다.
- 새 대량 부하/별도 1만 건 정합성/운영 성능/원격 CI/패키징 JAR 기동 smoke는 이번에 실행하지 않았다.
  Batch 명령은 테스트 런타임 classpath의 별도 JVM으로 실행했다.
- 사용자 로컬 DB/Redis 예산/.env/IntelliJ는 변경하지 않았다. V9은 다음 새 앱 실행 시 적용된다.
  모든 검증은 가상 데이터와 격리된 Testcontainers DB/토픽/예산만 사용했다.

## 2026-10-20 — S7 Batch 강제 종료 소유권 복구

### 변경과 선택 이유

- 강제 종료된 STARTED/UNKNOWN 실행을 시간만 보고 FAILED로 바꾸면, 잠시 멈췄던 이전 JVM이 다시 쓸 수 있다.
  [학습 문서](S7_CAMPAIGN_RECOVERY.md)에 문제 상황, 상태 변경/lease fencing/MySQL 세션 방식의 대안과 한계를 정리했다.
- 현재 단일 스레드 동기 Batch에 맞춰 캠페인별 MySQL GET_LOCK과 전용 물리 연결을 사용한다.
  실행 전용 JobRepository/JobExplorer/Writer/TransactionManager가 그 연결을 공유한다.
  연결이 끊긴 이전 JVM은 업무 행뿐 아니라 실행 상태/checkpoint도 새 연결로 쓰지 못한다.
- 전용 연결은 풀로 반환하지 않고 종료해 잠금을 해제한다. autoReconnect/autoReconnectForPools와 다중 호스트 프록시는 거절한다.
  Driver 종류와 재접속 설정을 확인하므로 Connector/J 의존성을 runtimeOnly에서 implementation으로 변경했다. BOM 버전은 유지한다.
- 내부에서 별도 커밋하는 MySQL 시퀀스 incrementer만 기존 풀을 사용한다. 실행 연결을 실수로 커밋하지 않도록 분리했다.
  시퀀스 번호의 빈 간격은 허용하며, 그 연결은 업무 행/실행 기록/checkpoint를 저장하지 않는다.
- `ownershipProtocol=mysql-session-v1`을 비식별 JobParameter로 실행 생성 시 함께 저장한다. campaignId만으로 식별하던 계약을 유지한다.
  잠금을 얻고 이 표시를 확인한 실행만 불확실한 Step/Job을 한 트랜잭션에서 FAILED로 정리한다.
  이전 checkpoint/완료 Step/대상 ID를 유지하고 동일 인스턴스에서 재개한다. 추가 migration은 필요 없다.
- 살아 있는 세션과 소유권 표시가 없는 구버전의 불확실한 실행은 거절한다. 상태 임의 변경/타이머 탈취/자동 세션 KILL은 하지 않는다.
  기존 campaignBatch 명령으로 명시적 재시작한다. README/PLAN과 Batch 문서를 갱신했다.

### 실제 검증

- 실제 MySQL 8.4.8/Kafka 4.0.2/Redis 7.4.11 격리 컨테이너를 사용했다.
- 별도 Batch JVM을 앞 3건 커밋 후 강제 종료했다. STARTED/checkpoint 3이 남았고,
  새 JVM 명령으로 같은 JobInstance에서 4건을 읽어 총 7건/checkpoint 7로 완료했다. 실행 기록은 2개, Kafka 레코드는 0개였다.
- 이전 JVM을 SIGSTOP했을 때 살아 있는 DB 세션 때문에 실행이 거절됐다.
  테스트 관리자 연결에서 그 세션을 종료하고 새 실행을 완료한 뒤, 이전 JVM을 SIGCONT했다.
  이전 JVM은 종료 코드 1, 최종 업무 행 7건과 Job/Step/양쪽 ExecutionContext 전체 조회 결과는 그대로였다.
- UNKNOWN 복구 시 Job 상태 저장을 실패시켜 Step 상태 변경까지 롤백되는 것을 확인했다. 원인 제거 후 3번 checkpoint부터 정상 재개했다.
- 실행 파라미터 저장 실패에서 JobInstance/JobExecution/파라미터/Job context가 부분 커밋되지 않았다. 재요청은 정상 완료했다.
- 서로 다른 두 캠페인은 다른 앱에서 각각 완료했고, 같은 캠페인의 두 번째 실행은 계속 거절했다.
  구버전 STARTING/UNKNOWN과 자동 재접속 연결도 거절했다.
- 기존 11개 Batch 테스트는 BUILD SUCCESSFUL(35초). 최초 새 시나리오 포함 16개는 BUILD SUCCESSFUL(54초).
  전체 행 비교 보강 중 VARBINARY의 byte[] 객체 참조 비교 때문에 테스트 1개가 실패했다. 실제 바이트를 비교하도록 수정했다.
- `./gradlew --no-daemon --console=plain test --tests '*CampaignBatchTest' --tests '*CampaignCheckpointTest'`:
  **2개 클래스/18개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(45초), 종료 코드 0. XML 합계와 실험 출력을 확인했다.
- `./gradlew --no-daemon --console=plain build`:
  **31개 클래스/258개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(11분 47초), 종료 코드 0.
  XML 합계와 강제 종료/이전 소유자/ACK 실험 출력을 대조했다. 기존 비동기/리밸런스/정상 종료/Redis/회로/역할 분리 회귀를 포함한다.
- 테스트 컨테이너가 정리됐고 기존 notification-lab-mysql-1(MySQL 8.4.8)은 healthy였다.
  사용자 로컬 DB/.env/Redis 예산/IntelliJ를 변경하지 않았다. 모든 장애 주입은 격리된 테스트 DB/프로세스에만 적용했다.
- 실행 JAR의 변경 클래스 3개가 빌드 출력과 일치하고, 기존 NotificationLabApplication main과 Connector/J 9.7.0이 포함되는지 확인했다.
  테스트/별도 Mock 서버 클래스는 알림 앱 JAR에 포함되지 않았다. 패키징 JAR 기동 smoke를 실행했다는 뜻은 아니다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444를 읽기 전용으로 확인했다.
  기존 main의 로컬 이력을 유지하며 푸시하지 않는다. 문서 링크/코드 블록/`git diff --check`도 확인했다.

### 한계와 다음 단계

- 단일 MySQL 서버/DB, 같은 소유권 프로토콜, 동기 단일 스레드 Step 범위다. 다중 primary/자동 failover/병렬 Step은 지원하지 않는다.
  DB가 이전 세션을 살아 있다고 판단하면 네트워크 단절이 길어져도 탈취하지 않는다. 가용성보다 중복 실행 방지를 우선한다.
- 구버전의 불확실한 실행에는 자동 복구를 제공하지 않는다. 새 버전과 구버전 실행기를 동시에 운용하지 않는다.
- 전용 연결은 기본 spring.datasource URL/사용자/비밀번호를 사용한다. Hikari 전용 옵션은 적용되지 않는다.
- 강제 정지/재개 검증은 macOS/Linux POSIX 신호를 사용한다. Windows에서 같은 테스트를 직접 수행하는 경로는 검증하지 않았다.
- 다음 단계는 10만→100만 건 영속 인계/발송 부하 실험이다. 이번에는 대량 부하/별도 1만 건 정합성/운영 성능/원격 CI를 실행하지 않았다.
  명령 검증은 테스트 런타임 classpath의 별도 JVM이며 패키징 JAR 기동 smoke와 구분한다.

## 2026-10-20 — S7 캠페인 대량 DB 인계 실험

### 범위와 변경

- 기존 CAMPAIGN 발송 예산은 2건/초다. 100만 건 호출에는 약 5.8일이 필요하므로 이번 단계는
  실제 Batch가 MySQL Outbox까지 인계하는 10만→100만 부하를 분리했다. HTTP Mock 발송 전체 경로는 별도 미완료 항목이다.
- 운영 Writer/트랜잭션/소유권/발송 정책을 변경하지 않고, 별도 `campaignLoadTest` Gradle task와 campaign-load 태그를 추가했다.
  기본 회귀 테스트에는 대량 실험이 포함되지 않는다. 명시적으로 실행할 때마다 새 JVM/컨테이너로 재측정한다.
- chunk 100, Writer 1개, JVM heap 512 MiB, MySQL 2 CPU/2 GiB/buffer pool 512 MiB, Hikari 4개로 고정한다.
  전용 Batch 연결은 별도 1개다. 내구성 옵션은 flush_log_at_trx_commit=1/sync_binlog=1로 실제 값을 확인한다.
  Kafka 4.0.2는 1 CPU/1 GiB, heap 256~512 MiB다. Relay/Worker는 끄고 Redis는 사용하지 않는다.
- 5초 간격으로 마지막 커밋 순번, JVM heap/RSS/CPU/GC/스레드, MySQL cgroup 메모리/CPU를 기록한다.
  기존 PipelineMetrics 수집은 유지했다. 관측 최댓값을 순간 최대나 운영 성능 보장으로 표현하지 않는다.
- 네 업무 테이블 N행과 QUEUED/PENDING=N, 발송 시도 0, read/write/checkpoint=N을 검증한다.
  1,000행 keyset으로 모든 매핑의 연속 순번/결정적 ID/참조를 대조한다. 완료 재요청 후 같은 실행과 행 수를 다시 확인한다.
- 원본 JSON에는 결과/설정/주기별 자원 샘플을 저장한다. 실험 전용 가상 데이터이고 수신자/본문/비밀정보를 결과에 넣지 않는다.
  [학습 문서](S7_CAMPAIGN_LOAD.md)에 측정 경계, 재현 명령, 선택 이유와 한계를 정리한다.

### 실제 검증

- 환경: macOS 15.7.7 arm64, Java Amazon Corretto 21.0.6, Gradle 8.14.5, 호스트 10 logical CPU/16 GiB,
  Docker Desktop 10 CPU/약 7.65 GiB. 기존 로컬 MySQL/IDE와 호스트를 공유한다. 전용 성능 측정 서버가 아니다.
- `./gradlew --no-daemon --console=plain campaignLoadTest -PcampaignTargets=1000`:
  사전 검증 1개 통과, BUILD SUCCESSFUL(24초), 종료 코드 0. 이 실행은 대량 실행 JVM의 warmup이 아니다.
- `caffeinate -i ./gradlew --no-daemon --console=plain campaignLoadTest -PcampaignTargets=100000`:
  **1개 테스트 통과**, BUILD SUCCESSFUL(4분 10초), 종료 코드 0.
  DB 인계 198.029초/초당 504.976건, 전체 매핑 대조 34.994초, 완료 재요청 0.046초.
  checkpoint 100000, commit 1001, rollback 0, 네 업무 테이블 각각 100000행, Kafka 레코드/공급자 시도 0.
  자원 샘플 41개/샘플 오류 0, 관측 최대 heap 63.46 MiB/RSS 262.33 MiB/MySQL cgroup 메모리 712.94 MiB.
  [원본 JSON](experiments/s7-campaign-handoff-2026-10-20-100k.json)을 보존했다.
- 최초 100만 건 실행은 **실패**했다(BUILD FAILED, 48분 9초, 종료 코드 1).
  Batch는 COMPLETED/read·write·checkpoint 1000000, commit 10001/rollback 0으로 종료했고 인계 시간은 2779.705초였다.
  그러나 후속 전체 매핑 JOIN 조회가 JDBC socket timeout으로 실패하여 전체 정합성/완료 재요청 통과로 인정하지 않는다.
  [실패 원본 JSON](experiments/s7-campaign-handoff-2026-10-20-1m-verification-timeout.json)을 별도로 보존했다.
- 검증 SQL을 최대 1,000개 매핑을 먼저 읽는 derived keyset page와 기본 키 조회로 변경했다.
  소규모 재현의 EXPLAIN에서는 JOIN 대상 행 수 추정이 1이고 hash join/full scan이 선택됐다.
  최초 100만 건 실패 시 실행 계획을 수집하지 않았으므로 그 실행의 정확한 옵티마이저 선택은 단정하지 않는다.
  최종 검증 쿼리는 STRAIGHT_JOIN/FORCE INDEX(PRIMARY)/NO_BNL로 기본 키 lookup을 요구하고,
  실제 EXPLAIN의 n/t/o가 모두 eq_ref/PRIMARY인지 검사하여 계획이 달라지면 실패한다. 운영 SQL은 변경하지 않았다.
- 중간 derived-page 검증 smoke 1개도 시간 초과로 실패했다. 다른 smoke를 이전 종료 전에 시작해 JUnit XML 쓰기 충돌까지 발생했다.
  두 실행의 종료와 격리 컨테이너 정리를 확인하고 이후 실행은 순차 수행한다. 이 중간 smoke는 성능 비교에 사용하지 않는다.
- 최종 검증 SQL의 1,000건 smoke: **1개 통과**, BUILD SUCCESSFUL(26초), 종료 코드 0.
  세 테이블의 eq_ref/PRIMARY와 모든 1,000개 매핑/완료 재요청을 확인했다.
- 최종 검증 SQL의 10만 건 재실행: **1개 통과**, BUILD SUCCESSFUL(3분 20초), 종료 코드 0.
  DB 인계 180.395초/초당 554.339건, 전체 정합성 검증 1.654초, 완료 재요청 0.057초.
  checkpoint 100000/commit 1001/rollback 0, 100000개 매핑 전체 대조와 세 JOIN의 eq_ref/PRIMARY를 확인했다.
  [재실행 원본 JSON](experiments/s7-campaign-handoff-2026-10-20-100k-v3.json)을 별도로 보존했다.
  인계 시간 차이는 운영 코드 최적화 결과가 아니며, 실행 간 변동으로 취급한다.
- 최종 검증 SQL의 100만 건 재실행: **1개 통과**, BUILD SUCCESSFUL(44분 1초), 종료 코드 0.
  DB 인계 2545.391초/초당 392.867건, 전체 정합성 검증 67.739초, 완료 재요청 0.076초.
  read/write/checkpoint 1000000, commit 10001/rollback 0, 네 업무 테이블 각각 1000000행과 전체 매핑을 확인했다.
  완료 재요청 후 실행 1개/업무 N행이 유지됐고 Kafka 레코드/공급자 시도는 0이었다.
  세 JOIN의 eq_ref/PRIMARY를 확인했다. [통과 원본 JSON](experiments/s7-campaign-handoff-2026-10-20-1m-v3.json)을 별도로 보존했다.
- 최종 10만/100만 자원 샘플은 37/502개, 오류·unavailable은 모두 0이다.
  관측 최대 heap 63.97/64.03 MiB, RSS 271.47/269.34 MiB, MySQL cgroup 메모리 711.19/2047.95 MiB였다.
  100만 실행에서 MySQL은 2 GiB 상한에 근접했다. 두 실행의 대상 수는 10배, 시간은 약 14.11배다.
  가상 대상/단일 개발 호스트/소수 실행이며 운영 성능이나 병목 원인을 확정하는 결과가 아니다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **31개 클래스/258개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(11분 57초), 종료 코드 0.
  JUnit XML 합계와 콘솔 출력을 대조했다. 대량 실험은 별도 task이며 기본 회귀 합계에 포함하지 않는다.
  운영 소스/의존성은 동일하여 실행 JAR 생성 task는 UP-TO-DATE였고 전체 build는 성공했다.
- 새 실험 Java/Gradle 설정, 문서와 원본 JSON 4개를 검토했다. 문서 링크/코드 블록/JSON 파싱/`git diff --check`를 확인했다.
  최초 실패와 중간 검증 문제를 숨기지 않고 기록했으며, HTTP Mock 발송 부하 항목은 미완료로 유지한다.
- 모든 테스트 JVM/격리 컨테이너가 종료됐고 기존 notification-lab-mysql-1은 healthy였다.
  Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444를 읽기 전용으로 확인했다.
  기존 main 이력을 유지해 로컬 커밋하며, 사용자 검토 전 푸시하지 않는다.

### 한계와 다음 단계

- 이번 완료 항목은 Batch DB 인계 부하다. HTTP Mock 발송 경로의 10만→100만 부하 항목은 계속 미완료다.
  S7 전체 완료나 100만 건 공급자 수락/단말 도착을 주장하지 않는다.
- 최종 검증 SQL의 각 크기 실행은 1회이며, 이전 쿼리의 성공/실패 실행도 별도로 보존했다.
  JVM/DB 시작을 새로 하더라도 호스트 캐시·IDE·로컬 MySQL 등의 영향은 완전히 통제하지 못한다.
- 다음은 별도 HTTP Mock과 명시적인 실험 예산을 사용한 발송 경로 부하 설계/검증이다.
  기존 사용자 Redis 예산을 자동 상향하지 않는다. 공급자 수락·lag·완료 지연·REALTIME 간섭을 측정한다.
- 사용자 로컬 DB/.env/IntelliJ 설정을 변경하지 않았으며, 원격 CI/클라우드/실제 FCM/APNs는 실행하지 않았다.

## 2026-10-20 — S7 HTTP 발송 사전 실험과 실시간 지연 측정

### 범위와 변경

- 10만→100만 발송 부하 전에 정상 경로/측정/전수 대조 도구를 확인하는 1천/1만 건 pilot을 추가했다.
  PLAN에는 사전 실험만 완료 표시하고 10만→100만 HTTP 발송 부하는 계속 미완료로 유지한다.
- `campaignDeliveryPilot` Gradle task와 별도 태그를 추가했다. 기본 build/test에서는 제외하고 명시적 실행마다 새 JVM/인프라로 실행한다.
  허용 대상 수 1000..10000, 기본 10000, JVM heap 512 MiB, 발송 15분/테스트 20분/task 25분 상한이다.
- 실제 Batch로 캠페인을 사전 저장한다. REALTIME 단독 50개를 완료한 뒤 CAMPAIGN 앱을 시작하고,
  캠페인이 처리되는 동안 단일 생성기가 실시간 HTTP 202 응답 뒤 200ms씩 대기하며 요청한다.
  전체 실시간 요청 상한은 5000개이며 무제한 제출 큐/재시도/자동 catch-up을 만들지 않는다.
- 실제 loopback HTTP Mock 앱을 사용한다. 테스트 전용 감사 필터는 bounded body와 BitSet/ID 배열로
  캠페인 번호/결정적 ID와 실시간 API 반환 ID를 대조한다. 결과에는 수신자·본문·ID를 저장하지 않는다.
- 정상 SUCCESS 시나리오에서 고유 HTTP 수신=수락=DB 완료=작업당 성공 이력 1회,
  모든 파티션의 end/committed offset, 역할별 quota 허가 수를 대조한다.
- 격리된 실험 quota는 전체 1000/s·burst100, 캠페인 200/s·burst20, 실시간 800/s·burst80이다.
  두 앱은 각 Worker3/HTTP3/Redis3/Hikari4, Worker 대기열0을 사용한다. Mock은 지연1ms/동시8/10000요청·초 창이다.
  운영 기본 예산이나 사용자 Redis 키/DB/.env/IntelliJ는 변경하지 않았다.
- MySQL 8.4.8(2CPU/2GiB/buffer pool512MiB), Kafka4.0.2(1CPU/1GiB), Redis7.4.11(1CPU/256MiB/maxmemory128MiB)을 사용했다.
  기존 앱·Mock·생성기·감사는 한 JVM에서 실행되며, 역할별 독립 context/풀을 사용한다. 별도 OS 프로세스 실험은 아니다.
- [학습/실험 문서](S7_DELIVERY_PILOT.md)에 선택 이유, 측정 경계, 실시간 표본의 순차 생성 한계, 실패/통과 원본을 정리했다.

### 실제 실행과 결과

- 환경: macOS15.7.7 arm64, Amazon Corretto21.0.6, Gradle8.14.5, 호스트10 logical CPU/16GiB,
  Docker Desktop10CPU/약7.65GiB. IDE와 기존 로컬 MySQL이 있는 공유 개발 환경이다.
- 최초 1천 건 smoke: **실패**, BUILD FAILED(38초). 캠페인 Worker 중지를 발견했다.
  진단 지표를 추가한 재현: **실패**, BUILD FAILED(35초).
  quotaUnavailable=1/quotaRejectedUnavailable=1/admissionFull=0을 확인했다.
  [실패 JSON](experiments/s7-delivery-pilot-2026-10-20-1000-pool-failure.json)은 FAIL로 보존했다.
  두 실행에서 소비자는3개, Redis 연결은 기본2개였다. 기본값을 그대로 조합한 실험 설정 문제를 수정했다.
- 실험용 Redis 연결 상한만3개로 맞춰 fail-closed 동작을 유지했다.
  도구 보완 중 실제 Gauge 이름에 맞게 샘플러를 수정하고, HTTP 감사의 ObjectMapper를 재사용하도록 했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot -PdeliveryTargets=1000`:
  **1개 테스트 통과**, BUILD SUCCESSFUL(46초), 종료 코드0.
  사전 인계2.483초, 발송 구간12.467초/80.211건·초, 실시간 단독50/혼합55건.
  HTTP1105건과 DB/offset/허가 수 일치, 중복·잘못된 매핑0.
  [통과 JSON](experiments/s7-delivery-pilot-2026-10-20-1000.json)을 보존했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot`:
  **1개 테스트 통과**, BUILD SUCCESSFUL(2분43초), 종료 코드0.
  사전 인계16.184초, 발송 구간115.394초/86.659건·초, 실시간 단독50/혼합514건.
  캠페인10000명+실시간564명=HTTP10564건의 고유 수락과 DB/각 파티션offset/역할별허가 수가 일치했다.
  Mock429/500/busy/영구실패·중복·잘못된매핑0, 최대 동시HTTP4.
  [1만 JSON](experiments/s7-delivery-pilot-2026-10-20-10000.json)을 보존했다.
- 1만 실행의 실시간 DB 완료 p95는 단독479.459ms/혼합485.969ms, p99는631.212ms/571.243ms다.
  단독50개는 p99=최대이고 순차 실행/warmup 차이가 있어 개선 효과나 지연 SLO를 주장하지 않는다.
- 53개 자원 샘플의 null/NaN은0, JVM heap 관측 최대102.37MiB, MySQL cgroup479.14MiB, 스레드98개였다.
  샘플 구간 GC651ms, JVM 평균CPU약0.440코어 상당이며 두 앱/Mock/도구를 합친 값이다.
  캠페인 lag 최대179/미발행Outbox10000, 실시간1/1을 관측했다. lag만으로 전체 적체를 판단할 수 없다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **31개 클래스/258개 테스트 통과, 실패·오류·스킵 0**, BUILD SUCCESSFUL(13분27초), 종료 코드0.
  종료 후 JUnit XML과 콘솔258개 PASSED를 대조했다. pilot은 이 합계에 포함하지 않는 별도 실행이다.
  운영 소스/의존성 변경이 없어 JAR 생성 task는 UP-TO-DATE였고 전체 build는 성공했다.
- 모든 테스트 JVM/격리 컨테이너가 정리됐고, 기존 notification-lab-mysql-1은 healthy였다.
  문서 링크/코드 블록/원본 JSON 파싱/`git diff --check`를 확인했다.
- Git 작성자 JinHyeon / tiemo0708@naver.com, GitHub tiemo0708 인증과 원격 main/HEAD c95a444를 읽기 전용으로 확인했다.
  기존 main 이력에 실험과 문서를 로컬 커밋하고 사용자 검토 전 푸시하지 않는다.

### 한계와 다음 단계

- 1천/1만 정상 발송 pilot이며 10만/100만 발송, 단말 도착, exactly-once, 운영 성능, 원격 CI를 검증한 결과가 아니다.
- Batch와 발송을 동시에 실행하지 않는다. 캠페인 created→completed 지연에는 사전 저장과 단독 구간 대기가 포함된다.
- 실시간은 응답 후 대기하는 순차 생성기라 제출률이 응답 속도에 의존한다. 일정 도착률/과부하 검증은 별도다.
- 다음은 10만 건으로 확대할 때 전수 대조의 메모리/조회 비용·시간 상한을 확정하고 실행하는 단계다.
  그 결과를 확인한 뒤100만으로 확대한다. 사용자 기존 Redis 예산을 자동 상향하지 않는다.

## 2026-10-31 — 기존 완료 구간 푸시와 CI 보완

- 사용자 요청으로 기존 main의27개 로컬 커밋을 일반 push했다. 원격 main을 직접 조회해
  c95a444 → 9cf178636edc4b03a5aa1d560f9cfe3c71f36568 반영을 확인했다. 강제 push/분기/병합은 하지 않았다.
- push 전 작업 폴더는 깨끗했고 마지막 JUnit XML은31개 클래스/258개, 실패·오류·스킵0이었다.
  이 확인은 저장된 검증 결과 확인이며 이번 시점의 신규 재실행과 구분한다.
- [GitHub Actions 실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/41187656290)은
  15분 제한 초과로 cancelled였다. annotation의 원문은 "The job has exceeded the maximum execution time of 15m0s"다.
  취소 전 PASSED 로그245개와 WorkerConcurrencyTest의 admissionTimeoutLeavesNoClaimAndRecoversUncommittedRecordOnExplicitRestart
  실패1개를 확인했다. 전체258개 통과나 CI 성공으로 기록하지 않는다.
- 실패 위치는 timeout 거절 counter 존재 확인(기존96행)이었다. 이 테스트는 첫 HTTP 호출의1200ms 지연에 의존했다.
  첫 호출이 끝난 뒤 다음 Consumer가 실행되면 의도한 대기열 timeout이 생기지 않을 수 있는 시간 의존성을 확인했다.
  CI 실행의 세부 스케줄링을 직접 수집한 것은 아니므로 정확한 원인을 확정하지 않는다.
- 테스트 전용 스레드가 실제 WorkerAdmission 슬롯을 latch로 유지하고 timeout 거절을 확인한 뒤 해제하도록 변경했다.
  거절된 레코드의 DB 선점/offset/HTTP 호출0, 명시적 Consumer 재시작 뒤 성공1회를 검증한다.
  latch60초/관측 대기/스레드 join에도 상한을 두며 운영 코드는 바꾸지 않았다.
- 전체 CI 상한은15→30분으로 조정했다. 실제 원격 취소와 기존 로컬 전체 실행13분27초를 근거로 여유를 둔다.
  개별 검증을 스킵하거나 assertion을 완화하지 않는다. 변경된 workflow의 원격 통과는 아직 확인하지 않았다.
- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*WorkerConcurrencyTest'`:
  **5개 통과**, BUILD SUCCESSFUL(38초), 종료 코드0. 새 슬롯 유지 방식으로 timeout/선점 전 거절/재시작을 검증했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **31개 클래스/258개 테스트 통과, 실패·오류·스킵0**, BUILD SUCCESSFUL(11분39초), 종료 코드0.
  JUnit XML 합계와 콘솔258개 PASSED를 대조했다. 기본 build는 대량 발송/pilot을 포함하지 않는다.
  운영 소스/의존성 변경이 없어 실행 JAR 생성은 UP-TO-DATE였고 전체 build가 성공했다.
- workflow 변경은 timeout 값 한 줄임을 원본과 대조했고 `git diff --check`를 통과했다.
  CI 보완은 로컬 검증/커밋이며 사용자 검토 전 재푸시하지 않는다. 변경된 원격 CI 성공은 미확인이다.

## 2026-10-31 — S7 캠페인 10만 건 HTTP 발송과 실시간 간섭 검증

### 변경과 완료 조건

- 이전1천/1만 pilot의 정상 경로를 재사용하는 opt-in `campaignDeliveryLoad`를 추가했다.
  대상은 정확히100000명이며 기본 회귀와 분리한다. 운영 코드/스키마/의존성/사용자 DB·Redis 예산은 바꾸지 않았다.
- 원래pilot 대상1000..10000/실시간5000/발송15분/task25분은 유지하고, load 모드는 실시간20000/발송60분/task90분으로 제한한다.
  공유 JUnit 메서드 상한은80분이다. 완료 지연은1000행 keyset 조회+고정 double 배열로 전수 계산한다.
- HTTP 감사는 캠페인 BitSet12504바이트와 제한된 실시간 BitSet/ID 배열이다. 원문 수신자/본문/ID를 결과에 저장하지 않는다.
- 완료 후 campaign_target1000행 페이지와 PK JOIN으로 결정적 ID/대상/notification-task-outbox-attempt 참조를 전수 대조한다.
  n/t/o/a 모두eq_ref/PRIMARY인지 검사한다. 건수/상태/성공시도1회/HTTP 고유 수락/각 파티션offset/역할별quota도 함께 대조한다.
- 새 [실험 문서](S7_DELIVERY_LOAD.md)에 상한·재현 명령·측정 경계·실패 기준·결과·한계를 작성했다.

### 실제 실행과 결과

- macOS15.7.7 arm64 / Amazon Corretto21.0.6 / Gradle8.14.5, 호스트10 logical CPU/16 GiB,
  Docker Desktop10 CPU/약7.65 GiB에서 각1회 실행했다. 기존 IDE/로컬 MySQL과 호스트를 공유했다.
- JVM heap512 MiB, MySQL8.4.8(2CPU/2GiB, buffer pool512MiB), Kafka4.0.2(1CPU/1GiB),
  Redis7.4.11(1CPU/256MiB, maxmemory128MiB/noeviction)을 사용했다. 앱별Worker3/HTTP3/Redis3/Hikari4/대기열0이다.
  실험 전용quota1000/s·burst100 중 캠페인200/s·burst20, 실시간800/s·burst80으로 기존pilot 조건을 유지했다.
  Mock은SUCCESS/지연1ms/동시8/10000요청·초 창이다. 두 앱/Mock/도구는 같은 JVM의 별도context다.
- `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot -PdeliveryTargets=1000`:
  **1개 통과**, BUILD SUCCESSFUL(52초), 종료 코드0. 사전 저장2.057초/발송11.390초/87.797건·초,
  실시간50+51개와 HTTP1101건, 전체참조1000개를 대조했다. [smoke 원본](experiments/s7-delivery-pilot-2026-10-31-1000-v2.json).
- `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryLoad`:
  **1개 통과**, BUILD SUCCESSFUL(25분30초), 종료 코드0. [10만 원본](experiments/s7-delivery-load-2026-10-31-100k.json).
  사전 저장151.762초, 발송1346.993초(약22분27초)/74.239건·초, 최종 대조2.305초였다.
- 캠페인100000+실시간5342(단독50/혼합5292)=HTTP105342건 수락과 DB/전체참조/파티션offset/quota가 일치했다.
  HTTP 중복/잘못된 매핑/Mock429·5xx·busy·영구실패는0이었다. 최대HTTP동시4, 모든작업의 성공시도1회였다.
- 실시간 DB 완료 p95는 단독553.657ms/혼합918.136ms, p99는616.772ms/1213.208ms, 혼합 최대1905.362ms였다.
  API 응답 p95도28.583ms/334.452ms였다. 혼합 지연 증가를 기록하며 완전한 자원 격리나 지연 SLO를 주장하지 않는다.
  단독50개/순차 측정/warmup/생성률 차이로 원인·통계적 효과를 확정하지 않는다.
- 606개 샘플의 null/비유한 값은0, heap 관측 최대116.32MiB/MySQL cgroup1307.98MiB/스레드97개였다.
  샘플 구간 GC3680ms, JVM 평균 CPU는 약0.222코어 상당이다. 캠페인 lag 최대215/미발행 Outbox100000, 실시간2/2였다.
  최종 offset은 캐시된 lag 대신 Admin으로 모든 요청/Retry/DLQ 파티션의 committed=end를 확인했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **31개 클래스/258개 통과, 실패·오류·스킵0**, BUILD SUCCESSFUL(11분39초), 종료 코드0.
  JUnit XML과 콘솔258개 PASSED를 대조했다. 위 smoke/load2회는 기본258개와 별도 실행이다.
- 문서 링크/코드 블록/JSON 파싱/샘플 유효값/`git diff --check`를 확인했다.
  변경은 로컬 커밋으로 정리하고 사용자 검토 전 재푸시하지 않는다.
- 모든 테스트 JVM/격리 컨테이너가 종료됐고 기존 notification-lab-mysql-1은 healthy였다.
  사용자 로컬 DB/.env/IntelliJ 설정을 변경하지 않았다.


### 한계와 다음 단계

- 정상 SUCCESS의 사전 저장 후 발송1회다. 실제 FCM/APNs·단말 도착·외부 exactly-once·100만 HTTP 발송은 미검증이다.
- 실시간은 HTTP 응답 후200ms 대기하는 닫힌 루프다. 고정 도착률/과부하 SLO/독립 OS 프로세스 격리·저장 발송 동시 실행과 다르다.
- 공유 DB/호스트 간섭, 실시간 지연 증가와 실험별 변동을 남긴다. 운영 처리량·정확한 병목 원인을 확정하지 않는다.
- PLAN에서10만 건 HTTP 검증만 완료하고100만 건은 미완료로 유지한다.
  다음은100만 건의 시간·자원·실시간 표본 상한을 설계하는 단계다.
  CI 보완 커밋도 아직 미푸시이므로 변경된 원격 CI 성공은 후속 검증이 필요하다.

## 2026-10-31 — S7 100만 건 HTTP 발송 도구 준비

### 범위와 변경

- 사용자에게 동일 조건의 100만 건 실험이 약 4~6시간 걸릴 수 있음을 안내했다.
  사용자가 **도구와 검증까지만 준비하고 장시간 실행은 따로 진행**하기로 선택했으므로 실제100만 건 발송은 시작하지 않았다.
- 기본 test/check/build와 독립적인 `campaignDeliveryMillion` task를 추가했다.
  기존512MiB heap/인프라/발송 예산/동시 처리/Mock 조건을 유지하며 대상만 정확히1000000명으로 설정한다.
- `CampaignDeliveryBounds`로 pilot1000..10000과 load100000/1000000만 허용한다.
  pilot에서 대량 크기를 지정하거나 검증되지 않은 load 크기를 지정하면 인프라를 만들기 전에 거절한다.
- 100만 건은 실시간 최대150000개/발송8시간/자원 샘플14402개로 제한한다.
  감사 BitSet 데이터125008바이트, 지연 배열8000000바이트, 조회 페이지1000행이다.
  객체·문자열·연결 풀 등 전체 메모리 사용을 이 바이트 수로 보장하지 않는다.
- JUnit 메서드 제한을 각 task의 설정으로 분리했다. pilot20분/10만80분/100만11시간이며
  Gradle task 제한은 각각25분/90분/12시간이다. 초과 샘플을 추가하기 전에도 상한을 검사한다.
- 경계값 테스트6개로 대량 실행 거절·정확한 load 크기·생성기 시간창과 표본 수 관계를 확인한다.
  감사 도구에100만 번째 결정적 ID를 직접 넣어 검사하고 중복/잘못된 ID/HTTP 실패/범위 초과를 거절한다.
  이 검증은 실제100만 건 HTTP 호출이나1m DB 조회 실행과 다르다.
- [준비 문서](S7_DELIVERY_MILLION.md)에 시간 추정 근거, 조건과 상한, 별도 실행 명령/출력/통과 기준/한계를 정리했다.
  PLAN에는 준비 항목만 완료 표시하고 실제100만 건 발송 항목은 계속 미완료로 유지한다.

### 실제 검증

- 최종 설정으로 `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*CampaignDeliveryBoundsTest' campaignDeliveryPilot -PdeliveryTargets=1000`:
  **경계값6개 + 별도 HTTP 실험1개 통과**, BUILD SUCCESSFUL(42초), 종료 코드0.
  사전 저장1.902초/발송10.642초/93.964건·초, 실시간50+48개와 HTTP1098건을 대조했다.
  캠페인 참조1000개와 PK JOIN 계획, 각 파티션offset/quota/고유 수신이 일치했다.
  [최종 소규모 원본 JSON](experiments/s7-delivery-million-prep-2026-10-31-1000.json)을 보존했다.
  중간 설정의 작은 실행도 성공했으나 위 수치는 task별 시간 제한 적용 후 최종 실행의 값이다. 성능 개선을 주장하지 않는다.
- `./gradlew --no-daemon --console=plain campaignDeliveryMillion --dry-run`:
  BUILD SUCCESSFUL(2초), 종료 코드0. **모든 task가 SKIPPED인 실행 계획 확인**이며 실제 발송이나 테스트 통과가 아니다.
- 실제100만 건 결과 파일 `build/reports/campaign-delivery-load/load-1000000.json`은 생성되지 않았음을 확인했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **32개 클래스/264개 테스트 통과, 실패·오류·스킵0**, BUILD SUCCESSFUL(11분27초), 종료 코드0.
  새 경계값6개는 이264개에 포함되며 HTTP pilot1개는 별도다. JUnit XML과 콘솔 합계를 대조했다.
  기본 build에서 campaignDeliveryMillion은 실행되지 않았다. 운영 소스/의존성이 같아 실행 JAR 생성은 UP-TO-DATE였다.
- 문서 링크/코드 블록/원본 JSON/샘플 유효값/`git diff --check`를 확인했다.
  실제100만 건의 HTTP 수락·DB 조회 비용·장시간 안정성과 시간 제한 발동은 미검증이다.
  원격 CI 재확인과 실제 장시간 실험은 후속 작업이며, 이번 변경은 로컬 커밋으로만 정리한다.

- 테스트 JVM과 실행 중 격리 컨테이너가 정리됐고 기존 notification-lab-mysql-1은 healthy였다.
  사용자 로컬 DB/.env/IntelliJ 설정을 변경하지 않았다.

## 2026-11-02 — S7 100만 건 첫 실행 실패와 진단 보강

### 첫 실제 실행

- 10월31일에는 준비만 했고 이번 후속 요청으로 campaignDeliveryMillion을 실행했다.
  시작 코드는71f6406, 원격 main은9cf1786이었다. 기존3개 로컬 커밋과 사용자 DB를 보존하고 push하지 않았다.
- `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryMillion`:
  **BUILD FAILED(2시간20분17초), 종료 코드1, 테스트1개 실패/오류·스킵0**.
  날짜는 KST2026-11-02, 원본 시각은 UTC다. [실패 JSON](experiments/s7-delivery-million-2026-11-02-attempt-1-failure.json)을 그대로 보존했다.
- 준비된 JVM512MiB/MySQL2CPU·2GiB/buffer pool512MiB/Kafka1CPU·1GiB/Redis1CPU·256MiB 조건을 유지했다.
  역할별 Worker3/HTTP3/Redis3/Hikari4, 실험 quota1000/s 중 캠페인200/s·실시간800/s, Mock SUCCESS/1ms도 유지했다.
- Batch COMPLETED와 발송 시도0 확인 후 발송 구간으로 넘어갔다. 사전 저장2631.136초(약43분51초),
  실시간 단독50개 완료 p95는583.858ms였다. 사전 저장 진행은 격리 DB의 PRIMARY 역방향 LIMIT1 조회로 약1분마다 확인했다.
- 직접 실패는 MIXED 실시간 접수 probe의 HttpTimeoutException이었다. 실험 클라이언트의 접수 응답 대기5초이며
  공급자 호출 timeout/8시간 발송 상한/11시간 JUnit 상한 실패가 아니다. 원본 코드의 probe242행에서 발생했다.
- 마지막 샘플은 발송5736.619초/캠페인 완료 카운터383801, 마지막 stdout은383805/혼합 실시간23306이었다.
  관측 시점이 다른 숫자이며 최종 고유 수락·DB 건수·단말 도착 수로 사용하지 않는다.
  최종 HTTP 감사/DB 참조·이력/offset/quota 전수 대조에 도달하지 못했고100만 건 통과는 미완료다.
- 2593개 샘플에서 heap 관측 최대102.37MiB/MySQL cgroup 최대2048MiB/스레드99개였다.
  DB 메모리가 상한99% 이상인 샘플은2333개였다. 페이지 캐시를 포함하므로 OOM이나 원인을 확정하지 않는다.
  초기2개 샘플에 결측·비유한 값10개가 있었고0으로 바꾸지 않았다. 샘플 구간 GC 증가27.109초/평균 JVM CPU약0.273코어 상당이었다.
- [Docker 이벤트 관측](experiments/s7-delivery-million-2026-11-02-mysql-events.json)의 최초 stdout에서는
  종료 시각과 겹치는 kill→die137→destroy를 확인했다. 후속 조회는 빈 결과였다. 유한 이력/exit137만으로 OOM을 확정하지 않는다.
- timeout 난 요청은 서버에서 이미 커밋했을 수도 있다. 접수 거절·유실·미발송을 확정하지 않으며 자동 재시도하지 않았다.
  첫 도구가 timeout 순번/응답 미관측/실패 전 Hikari·cgroup 사건을 저장하지 않아 원인 판별 자료가 부족했다.

### 진단 보강과 작은 검증

- 운영 코드·스키마·의존성·probe5초 대기·발송 예산·자원 상한은 바꾸지 않았다. 장시간 실행을 즉시 반복하지 않았다.
- 테스트 도구는 timeout 요청의 phase/순번/확인된202 수와 serverOutcome=UNKNOWN을 기록하고 같은 예외를 다시 던진다.
  본문/수신자/ID/URI/인증정보와 원본 예외 메시지를 결과에 넣지 않는다.
- 혼합 구간 실패는 context 종료 전에 시각/경과 시간, 두 앱의 Hikari active/idle/waiting·listener·지표,
  HTTP 감사/Mock 집계/확인된 응답 수를 저장한다. 추가 DB 조회를 하지 않고 수집 오류가 원래 실패를 가리지 않게 했다.
- 주기 샘플에도 Hikari 상태와 MySQL memory.events/cpu.stat 카운터를 추가했다.
  첫 실패에는 이 자료가 없었으므로 뒤의 성공한 소규모 자료로 원인을 소급해 확정하지 않는다.
- 최초 보조 테스트 컴파일은 SimpleMeterRegistry의 AutoCloseable 사용 오류로 실패했다(5초).
  finally에서 close하도록 수정한 뒤 아래 검증을 실행했다. 이 실패를 테스트 통과로 세지 않는다.
- `caffeinate -i ./gradlew --no-daemon --console=plain test --tests '*CampaignDeliveryDiagnosticsTest' campaignDeliveryPilot -PdeliveryTargets=1000`:
  **단위4개 + 별도 HTTP 실험1개 통과**, BUILD SUCCESSFUL(1분3초), 종료 코드0.
  사전 저장2.658초/발송20.420초, 캠페인1000+실시간130=HTTP1130건과 DB/참조/offset/quota를 대조했다.
  [소규모 진단 원본](experiments/s7-delivery-million-2026-11-02-diagnostics-1000.json)을 보존했다.
  단위 timeout 검증은150ms 제한과 latch 서버이며 원래100만 건의 지연 원인을 재현한 것은 아니다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **기본 회귀33개 클래스/268개 통과, 실패·오류·스킵0**, BUILD SUCCESSFUL(12분26초), 종료 코드0.
  새 진단 단위4개는 이268개에 포함되고 별도 HTTP pilot은 포함되지 않는다.
  JUnit XML과 콘솔 합계를 대조했다. 별도100만 건 task의1개 실패를 기본 회귀 성공으로 덮어쓰지 않는다.
  운영 소스/의존성 변경이 없어 실행 JAR 생성은 UP-TO-DATE였고 기본 build가 성공했다.
- 실패 JSON이 build 원본과 동일한지 SHA-256으로 확인했다.
  원본 해시는0f2752898e43efdba1594d97c4ac76881efabbd7f22a0d9112cae1bf8dbab79b다.
  문서 링크/코드 블록/JSON 파싱/`git diff --check`도 확인했다.
- 모든 테스트 JVM이 종료된 뒤 이번 저장소의 실행 로그·JUnit 자료에서 생성이 확인된 잔존 Ryuk만 정리했다.
  기존 사용자 DB/.env/IntelliJ와 무관한 컨테이너·volume은 변경하지 않았다.

### 한계와 다음 단계

- 첫 실험은 실패이며 S7의100만 건 발송 완료 표시는 보류한다. 기본 회귀 통과와 별도 장시간 실험 실패를 구분한다.
- DB 메모리 근접과 낮은 Kafka lag/큰 Outbox 적체만으로 병목이나 OOM을 확정하지 않는다.
  다음은 Relay 발행·DB 트랜잭션·연결 풀 대기·실시간 API 지연을 좁혀 확인하고 작은 재현을 만드는 단계다.
  원인과 재현을 검증한 뒤100만 건 재실행 여부·조건을 결정한다. 원격 CI 재확인은 별도로 남아 있다.

## 2026-11-02 — S7 접수 timeout의 작은 진단

- 시작 커밋05a94c8, main의 기존4개 로컬 커밋을 보존했다. 푸시와100만 건 재실행을 하지 않았다.
- 완료 조건은 기존1만 건 HTTP를 새 계측으로 확인하고, 격리 MySQL의 작은 적체에서
  실제 Outbox 선점 SQL과 집계 계획/비용을 관측해 다음 가설을 좁히는 것이다.
  이전5초 timeout의 재현·원인 확정과 S7 전체 완료를 이번 작은 실험의 성공 조건으로 대체하지 않는다.
- `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot -PdeliveryTargets=10000`:
  **BUILD SUCCESSFUL2분53초, 종료 코드0, 별도 테스트1개 통과/실패·오류·스킵0**.
  사전 저장24.895초/발송109.671초/91.182건·초, 캠페인10000+실시간544=HTTP10544건을 전수 대조했다.
  혼합 API 응답p95 24.756ms/최대112.488ms, 단독p95 22.901ms였다.
  DB 완료p95는 단독498.399ms/혼합491.728ms로 별도 경계다. 이전1m 실패는 재현되지 않았다.
- Hikari/cgroup 진단51개 샘플에서 대기 최대0, active 최대 캠페인4/실시간2,
  MySQL 메모리 최대477.40MiB, 관측 시작~끝 oom/oom_kill/max/CPU throttle 카운터0이었다.
  순간 샘플과 이번 실행의 범위이며 과거1m의 OOM·대기 여부를 소급해 확정하지 않는다.
- 별도 outboxQueryProbe task를 추가했다. JUnit8분/task10분/JVM512MiB 상한과 기본 build 제외를 명시했다.
  MySQL8.4.8/2CPU/2GiB/buffer pool512MiB, 역할별 Hikari4로 SQL 사전 저장1만→10만 행을 구성한다.
  운영 OutboxStore 코드와 명시적 두 트랜잭션, 실제 SubmissionService의 DB 접수,
  PipelineMetrics SQL을 복사한 집계를 관측한다. Kafka/Worker/HTTP/단말 발송을 재현하지 않는다.
- 최초 compileTestJava는 AssertJ와 TransactionTemplate의 Boolean 타입 추론 충돌로 실패했다(10초, 종료 코드1).
  지역 변수로 타입을 명시한 뒤 다음 실제 task에서 컴파일과 실행을 검증했다.
  이 컴파일은1만 건 HTTP 실행 중 병행했으므로 해당 관측에는 추가 CPU 부하가 있다.
  DB 진단 task 자체는 HTTP 종료 후 실행했으며 회차 간 성능 개선을 주장하지 않는다.
- `caffeinate -i ./gradlew --no-daemon --console=plain outboxQueryProbe`:
  **BUILD SUCCESSFUL32초, 종료 코드0, 별도 테스트1개 통과/실패·오류·스킵0**.
  각 역할/작업20회, 동시 캠페인 선점100회/집계10회/실시간 접수40회를 크기별로 관측했다.
  기본 build나1m task가 이 진단을 자동 실행하지 않는다.
- 집계·PENDING/PROCESSING 선점은 역할별 복합 인덱스 대신 idx_outbox_status_available을 선택했다.
  rows 추정은 집계2/선점1이었고 특히 캠페인 집계2는 실제 약10만 행 적체와 달랐다.
  EXPLAIN 추정과 LIMIT1이 실제 읽은 행 수를 뜻하지 않는다.
  실시간 집계p95는1만17.291ms→10만79.304ms, 캠페인 집계는8.833→96.295ms였다.
  겹친 실시간 DB 접수 최대16.983/11.832ms였고 초 단위 지연은 관측하지 못했다.
- SQL UUID()·빠른 사전 저장·따뜻한 캐시·고정 실행 순서와 Worker 처리 부재가 있다.
  집계 간격200ms는 운영5초보다 촘촘하다. ANALYZE TABLE/인덱스 힌트/운영 인덱스·설정 변경은 하지 않았다.
  PUBLISHED 상태 갱신은 SQL 진단용이며 Kafka ACK나 실제 발송의 증거가 아니다.
- [HTTP 원본](experiments/s7-timeout-diagnosis-2026-11-02-http-10000.json)과
  [SQL 원본](experiments/s7-timeout-diagnosis-2026-11-02-outbox-query.json)을 보존했다.
  [측정 경계·결과·다음 가설](S7_TIMEOUT_DIAGNOSIS.md)에 표와 한계를 정리했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **기본 회귀33개 클래스/268개 통과, 실패·오류·스킵0**, BUILD SUCCESSFUL12분21초, 종료 코드0.
  JUnit XML/콘솔 합계를 대조했다. 별도 HTTP1개/SQL1개는268개에 포함되지 않는다.
  새 태그는 기본 build에서 제외됐고1m 재실행도 없었다. 운영 JAR 생성은 UP-TO-DATE였다.
- 문서 링크/코드 블록/JSON 파싱과 원본 동일성/수신자·ID 미포함/`git diff --check`를 확인했다.
  진단용 집계 SQL은 현재 PipelineMetrics.refresh와 공백을 제외하고 일치했다.
  이전1m 실패 JSON의 SHA-256도 그대로였다.
- 실행이 종료된 뒤 이번 로그·JUnit에서 생성이 확인된 잔존 Ryuk만 정리했다.
  사용자 로컬 DB/.env/IntelliJ 설정과 무관한 컨테이너·volume은 변경하지 않았다.
- 다음은 같은 적체에서 ANALYZE TABLE 전후 계획·실제 읽은 행 수·지연의 비교다.
  통계 갱신만으로 달라지는지 먼저 확인하고, 필요할 때 진단용 인덱스 힌트를 별도 조건으로 비교한다.
  이전1m의 당시 계획/통계가 없어 후속 재현만으로 과거 원인을 확정할 수 없다. S7의100만 건 검증은 미완료다.

## 2026-11-02 — S7 Outbox 통계 갱신 전후 비교

- 시작 커밋108debe, main의 기존5개 로컬 커밋을 보존했다. 새 브랜치/푸시/100만 건 재실행은 하지 않았다.
- 같은 적체에서 통계 갱신만 개입하고 실행 계획·실행 노드 행 수·지연이 달라지는지 확인하는 단계다.
  이전1m 장애 원인과 진단에서 확인한 메커니즘을 구분한다.
- 새 opt-in outboxStatisticsProbe task를 기본 build와 분리했다. JUnit8분/task10분/JVM512MiB 상한을 둔다.
  기존 쿼리 진단과 seed/container helper를 공유하고 클래스 태그를 메서드별 태그로 분리했다.
- MySQL8.4.8/2CPU/2GiB/buffer pool512MiB/Hikari4/연결 대기3초/쿼리30초로 고정했다.
  격리 outbox_event만 STATS_AUTO_RECALC=0으로 두고 빈 테이블 통계→캠페인100000+실시간100행 적재로 오래된 통계를 만들었다.
  전역 auto_recalc/persistent는 ON/sample_pages20이었다. 운영 기본 자동 갱신 조건과 같다고 주장하지 않는다.
- BEFORE/AFTER 사이에 ANALYZE TABLE을 한 번 실행했다. 인덱스 힌트·운영 앱/스키마/설정 변경은 없다.
  각 단계에서 같은 PENDING100100/시도0/lease NULL을 확인했다. 측정 중 업무 DML은 하지 않는다.
- 실제 OutboxStore의 두 SELECT를 DB 호출 없이 캡처한 뒤 실 DB에서 실행했다.
  SELECT는 별도 트랜잭션 후 rollback하며 선점 UPDATE/published/Kafka/HTTP/Worker는 실행하지 않는다.
  EXPLAIN/EXPLAIN ANALYZE와 같은 트랜잭션 연결의 Handler_read* 차이를 타이밍20회와 별도로 보존했다.
  트리 노드 행 수와 카운터 연산 수를 합산해 rows_examined로 표현하지 않는다.
- `caffeinate -i ./gradlew --no-daemon --console=plain outboxStatisticsProbe outboxQueryProbe`:
  **BUILD SUCCESSFUL55초, 종료 코드0. 별도 통계 비교1개+기존 쿼리 진단1개 통과, 실패·오류·스킵0**.
  기존 task도 재실행해 공통 helper와 메서드 태그 변경을 확인했다.
- 실시간 집계/PENDING이 상태 인덱스에서 역할별 복합 인덱스로 바뀌었다.
  집계 스캔 노드는100100→100행, PENDING은100001→1행이었다. 반환은 계속1건이었다.
  PENDING의 별도 읽기 연산 차이는 Handler_read_next100000→0이었다.
  집계p95 81.364→2.420ms/PENDING p95 119.378→2.273ms였고 JDBC 왕복·트랜잭션/rollback을 포함한다.
- 캠페인 집계는 상태 인덱스에서 테이블 스캔으로 바뀌고 스캔100100행을 유지했다(p95 88.099→22.527ms).
  PROCESSING은0행으로 상태 인덱스를 유지했다. 모든 쿼리에 같은 인덱스를 강제하는 결론을 내리지 않는다.
- [통계 비교 원본](experiments/s7-timeout-statistics-2026-11-02.json)과
  [기존 쿼리 회귀 원본](experiments/s7-timeout-statistics-2026-11-02-query-regression.json)을 보존했다.
  [측정 방법과 표·공식 문서](S7_TIMEOUT_DIAGNOSIS.md)에 경계와 한계를 기록했다.
- `caffeinate -i ./gradlew --no-daemon --console=plain build`:
  **기본 회귀33개 클래스/268개 통과, 실패·오류·스킵0**, BUILD SUCCESSFUL12분11초, 종료 코드0.
  JUnit XML/콘솔 합계를 대조했다. 통계 비교1개/기존 쿼리 진단1개는268개에 포함되지 않는다.
  새 태그와 모든 opt-in task는 기본 build에서 제외됐고 운영 JAR 생성은 UP-TO-DATE였다.
- 문서 링크/코드 블록/JSON 파싱·원본 동일성·실행 스캔 수·민감 값 미포함/`git diff --check`를 확인했다.
  첫1m 실패 JSON은 기존 SHA-256과 같고 FAIL 상태를 보존했다.
- 실행 종료 후 이번 로그·JUnit에서 생성이 확인된 잔존 Ryuk만 정리했다.
  사용자 DB/.env/IntelliJ와 무관한 컨테이너·volume은 변경하지 않았다.
- 오래된 통계가 과도한 스캔을 만들 수 있는 경로를 확인했지만, 원래1m는 기본 자동 통계 조건의43분 저장이었다.
  과거 계획/통계/잠금 자료가 없고 이번에는 Worker·동시 쓰기·장시간 부하가 없어5초 timeout의 원인으로 확정하지 않는다.
  다음은 기본 자동 통계 조건의 선점 계획과 교차 역할 잠금 범위 확인이다. S7의100만 건 검증은 미완료다.

## 2026-11-02 — S7 교차 역할 선점 잠금 재현과 수정

- 시작 커밋3cb14fa, main의 기존6개 로컬 커밋을 보존했다. 브랜치 생성/푸시/100만 건 재실행은 하지 않았다.
- 기본 자동 통계 ON/MySQL8.4.8/2CPU·2GiB/buffer pool512MiB/SQL 사전 저장100000+100행에서 확인했다.
  실제 SELECT의 보유 잠금과 data_lock_waits를 연결하고 기존 행 갱신/새 실시간 접수/캠페인 선점을 구분했다.
  관측용 root는 격리 DB의 잠금·연결 메타데이터만 읽었으며 ID/LOCK_DATA/인증정보는 원본에 저장하지 않았다.
- 초기 EXPLAIN-only 계측은42초/종료 코드0이었으나 보유 잠금이 모두 비어 있어 부재 증거로 쓰지 않았다.
  실제 SELECT와 RECORD 잠금 존재 확인으로 보강했다. [초기 원본](experiments/s7-outbox-locks-2026-11-02-explain-only-preliminary.json)을 보존했다.
- 수정 전 실제 SELECT 계측과 기존 통계/쿼리 도구3개는1분27초/종료 코드0으로 통과했다.
  [수정 전 원본](experiments/s7-outbox-locks-2026-11-02-before.json)에서 적재 직후 상태 인덱스를 사용해
  PRIMARY 잠금100001건과 캠페인 기존 행 갱신 대기를 확인했다.20초 창 뒤 역할별 인덱스/PRIMARY1건으로 바뀌었다.
  두 인덱스 대조군도 같은 차이를 보였다. 새 실시간 접수의 해당 선점자 대기는 관측되지 않았다.
- 새 기본 회귀는32개 캠페인과1개 실시간, 오래된 통계를 고정해 다른 역할의 동시 선점 완료를 검사했다.
  최초 외부 트랜잭션 버전은20초/종료 코드1/테스트1개 실패였다(3초 Future timeout).
  역할별 인덱스만 명시한 뒤에도 같은 상한으로 실패했고, 실제 Spring interceptor와 생산 선언을 적용한 gate 버전도 실패했다.
- 인덱스만 고친 [중간 계측](experiments/s7-outbox-locks-2026-11-02-index-only.json)에서는
  캠페인 상태 변경에 X,GAP,INSERT_INTENTION 대기가 확인됐다. 상태 인덱스 음성 대조군의 빈 결과를 잘못 실패로 간주해
  task는42초/종료 코드1로 끝났다. 부분 관측을 보존하고 빈 결과도 기록하도록 계측을 고쳤다.
- 수정: 기존 V7 idx_outbox_traffic_status_available로 선점을 고정하고 OutboxStore.claim만 READ COMMITTED로 선언했다.
  반환1건=잠금1건이라는 잘못된 주석도 정정했다. 같은 행의 FOR UPDATE/lease token/시도 상한/조건부 기록은 유지한다.
  Relay는 바깥 DB 트랜잭션 없이 claim을 호출한다. 기존 외부 트랜잭션에 합류하는 REQUIRED 계약은 유지한다.
  API/Batch/Worker 전체 격리 수준이나 DB 전역 설정, ACK 후 PUBLISHED 경계는 바꾸지 않았다.
- 수정 후 선택 회귀1개+별도 잠금/통계/쿼리3개는 **BUILD SUCCESSFUL1분35초, 종료 코드0**, 실패·오류·스킵0.
  새 회귀는 실제 생산 선언의 READ-COMMITTED, 다른 역할의 선점 완료, 각각 lease/시도1과 이후 풀 연결의 REPEATABLE-READ를 확인했다.
  [실패→성공 요약](experiments/s7-outbox-locks-2026-11-02-regression.json)을 남겼다.
  [통계 도구](experiments/s7-outbox-locks-2026-11-02-statistics-after.json)/[쿼리 도구](experiments/s7-outbox-locks-2026-11-02-query-after.json)는 현재 강제된 선점 SQL을 캡처한다.
- 최종 v4 잠금 계측은 metadata/초기·최종 상태 기록을 정리한 버전이다.
  현재/20초 후/두 인덱스 대조군 모두 READ-COMMITTED/선택 행 RECORD 잠금을 확인하고,
  캠페인 갱신·선점·새 접수 대기 관계는 미관측, 각 probe는 holder 종료 전 완료였다.
  [최종 원본](experiments/s7-outbox-locks-2026-11-02-after.json)을 보존했다.
  범위는 짧은 SELECT를 의도적으로 유지한 SQL 진단이며1m HTTP 원인 재현이나 모든 부하의 무경합 보장이 아니다.
- `caffeinate -i ./gradlew --no-daemon --console=plain outboxLockProbe campaignDeliveryPilot -PdeliveryTargets=1000 build`:
  **BUILD SUCCESSFUL14분8초, 종료 코드0**, 기본33개 클래스/269개+별도 잠금1개/HTTP1개=합계271개 통과,
  실패·오류·스킵0. 새 교차 역할 회귀1개는269개에 포함된다. XML과 콘솔 합계를 대조했다.
  14분8초는 별도 실험을 포함한 전체 명령 시간이며 기본 test만의 시간으로 쓰지 않는다. 실행 JAR도 재생성했다.
- 수정 후 HTTP는 사전 저장2.251초/발송12.915초, 캠페인1000+실시간107=HTTP1107건을 전수 대조했다.
  중복·매핑 오류0, 혼합 APIp95 12.279ms/최대18.107ms(57개)였다.
  [HTTP 원본](experiments/s7-outbox-locks-2026-11-02-http-1000.json)을 보존했고 성능 개선/1m 검증으로 해석하지 않는다.
- 문서 링크/코드 블록/JSON 파싱·원본·민감 값 미포함/`git diff --check`를 확인했다.
  첫1m FAIL JSON의 SHA-256도 기존과 같았다. 종료된 실행 로그·JUnit과 컨테이너 상태를 대조했고 잔존 Ryuk는 없었다.
  사용자 DB/.env/IntelliJ와 무관한 컨테이너·volume은 변경하지 않았다.
- [설계 판단·위험·공식 문서·측정 경계](S7_OUTBOX_CLAIM_LOCKS.md)를 정리했다.
  다음은 수정된10만 건 HTTP 경로와 접수 지연 재검증이다. 원래5초 timeout과100만 건 완료 항목은 미완료다.

## 2026-11-02 — S7 선점 수정 후10만 건 HTTP 재검증

- 시작 커밋40f00e7/main, 기존7개 로컬 커밋을 보존했다. 다음 미완료 항목인10만 건 HTTP 재검증을 실행했다.
  이번에는 운영/테스트 소스·스키마·자원·예산·동시성·probe5초 대기를 추가 변경하지 않는다.
- 첫 샌드박스 실행은 Gradle wrapper 캐시 .lck 쓰기와 Docker 소켓 접근 권한에서 차단돼 시작되지 않았다.
  테스트 미실행이며 JUnit 실패가 아니다. 같은 격리 실험 명령에 필요한 추가 권한으로 다시 실행했다.
- 명령: `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryLoad`.
  격리 MySQL8.4.8/2CPU·2GiB/buffer pool512MiB/Kafka4.0.2/1CPU·1GiB/Redis7.4.11/256MiB,
  JVM512MiB/역할별 Worker3·HTTP3·Redis3·Hikari4/queue0/총1000/s 중 캠페인200/s 예산을 유지했다.
- 실제 부하 task는 **BUILD SUCCESSFUL34분49초, 종료 코드0, 테스트1개 통과/실패·오류·스킵0**이었다.
  원본 UTC 시작2026-11-02T01:07:06/종료01:41:49, 날짜는KST2026-11-02다.
  사전 저장201.748초/발송1840.512초(약30분41초)/54.333건·초/최종 대조7.338초였다.
- 캠페인100000+실시간7269(단독50+혼합7219)=HTTP107269건을 DB/참조/성공 시도1회/offset/quota와 전수 대조했다.
  중복·매핑 오류·Mock429/5xx/busy/영구실패0, 캠페인 참조100000개와PK JOIN 계획을 확인했다.
  [수정 후 원본](experiments/s7-delivery-load-2026-11-02-100k-after-claim-fix.json)은 build 출력과 동일하다.
  SHA-256은aeadb57242660c8fe03d215d4acf6c680986de2f2ecc662f3a667b67bf703be4다.
- 실시간 APIp95 단독37.636ms/혼합203.917ms, 혼합 최대1904.024ms였다.5초 timeout은 미재현이다.
  DB 완료p95는 단독536.310ms/혼합748.935ms로 다른 경계다. 공유 자원 간섭과 SLO 한계는 남아 있다.
- 809개 샘플에 결측·비유한 값0. heap최대101.36MiB/MySQL cgroup1328.40MiB/스레드98,
  Hikari active 최대양쪽4/waiting 캠페인1·실시간0이었다. max/oom/oom_kill0, CPU throttle17회/1.817초 증가였다.
  평균 CPU는 샘플 구간 JVM약0.251코어/MySQL약0.452코어 상당, GC 누적증가10.549초였다.
  CPU·메모리·풀의 순간 관측을 병목/잠금 부재/과거1m OOM의 확정 진단으로 쓰지 않는다.
- 이전10만 건은 발송1346.993초/74.239/s였다. 이번은 정합성을 통과했으나 처리량이 낮아지고 API최대도 커졌다.
  혼합 APIp95 334.452→203.917ms 감소만으로 성능 개선을 주장하지 않는다. 공유 호스트 각1회이며 계측/총 실시간량도 다르다.
- 운영/테스트 소스가40f00e7과 같아 이번에는 해당 load task만 실행했다.
  기본269개는 직전40f00e7의 실제 통과 기록이고, 이번에 재실행한 것으로 보고하지 않는다.
- 이번 부하의 잠금 관련 간접 관측은 Hikari 대기/진행 지표이며 직접 data_locks를 수집하지 않는다.
  cgroup OOM/CPU throttle 카운터는 별도로 읽는다. 과거1m 원인으로 소급하거나 잠금 부재를 보장하지 않는다.
- Docker 상태를 추가 권한으로 읽어 테스트 컨테이너가 정리됐고 기존 notification-lab-mysql-1이 healthy임을 확인했다.
  원격 main도 읽기 전용으로9cf1786임을 확인했고 push하지 않았다. 사용자 DB/.env/IntelliJ/volume은 변경하지 않았다.
- 100만 건 재실행은 시작하지 않았다. 다음에는 같은 자원/예산/5초 제한/상한을 유지하고 새 데이터로 실행한다.
  현재 속도 단순 외삽 발송약5시간7분+이전 사전 저장약44분으로 약6시간 규모이며 실제1m에서 더 느리거나 재실패할 수 있다.
  100만 건 원래5초 timeout의 원인과 S7 전체 완료는 계속 미완료다.


## 2026-11-02 — S7 Relay 계측과 선택적 완료 저장 묶음 비교

- 사용자 요청에 따라 속도 개선과 레퍼런스 검토를 진행했다. 시작은e6c7103/main/원격보다8개 앞선 깨끗한 상태였다.
  기존 커밋/파일/실패 원본을 보존하고 별도 브랜치·서브에이전트·푸시는 만들지 않는다.
- 9개 고정 stage timer를 추가했다. DB는 프록시 바깥에서 연결/격리 설정·SQL·commit·복원까지 포함한다.
  ACK는 send/future 대기, Worker handler는 offset commit 전 반환 경계다. 중첩/병렬 누적 시간을 wall time 비율로 합산하지 않는다.
- 첫1만 건의 Relay 누적 비용은 claim62.429초/완료 저장37.235초/ACK10.231초였다.
  ACK 비동기화나 Worker 증설 대신 ACK 성공분의 완료 저장만 선택적으로 최대10건/단일 조건부 UPDATE·commit으로 바꿨다.
  각 행은 PROCESSING+자기 lease token이 맞아야 하고 실제 변경 행 수만 카운터에 반영한다.
- 기본값1/범위1..10, 단건 선점/30초 lease/순차 send/ACK 확인/Worker offset/예산/자원은 유지한다.
  100ms는 blocking 호출 사이의 soft flush 기준이며 deadline 보장이 아니다.
  idle/오류/stop/loop 종료 시 남은 성공분을 flush하고 DB 실패/불확실한 commit은 lease 복구에 맡긴다.
  ACK 뒤 DB 저장 전 종료되면 재발행될 수 있는 묶음이 커진다. exactly-once를 주장하지 않는다.
- 격리 MySQL8.4.8/2CPU·2GiB/buffer pool512MiB/Kafka4.0.2/1CPU·1GiB/Redis7.4.11/256MiB,
  JVM512MiB/각 역할Worker3·HTTP3·Redis3·Hikari4/queue0/총1000/s 중 캠페인200/s·burst20/Mock1ms를 유지했다.
  캠페인 batch-size만1→10→1→10으로 변경하고 실시간은1을 유지했다. 각 실행은 새 JVM/새 격리 인프라다.
- 명령은 `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot -PdeliveryTargets=10000 -PpublishBatchSize=1`
  또는 마지막 값을10으로 지정했다. 최초 계측 실행은 옵션 추가 전이므로 해당 인자 없이 같은 단건 경로였다.
  네 task 모두 BUILD SUCCESSFUL/종료 코드0/각1개 테스트 통과, 실패·오류·스킵0.
- 단건1차131.447초/76.076/s→최대10건1차100.122초/99.878/s,
  같은 최종 운영 소스의 단건2차109.349초/91.451/s→최대10건2차93.949초/106.440/s였다.
  시간 감소23.83%/14.08%, 처리량 증가31.29%/16.39%로 편차가 있다. 순서 고정/각2회/공유 호스트 결과다.
- 완료 저장 호출은10000→1036/1022회, 누적 시간37.235→4.402초/28.333→3.726초였다.
  선점과Worker DB 비용은 남아 있다. 타이머 count는 행 수가 아닌 트랜잭션 호출 수다.
- 캠페인40000+실시간2160=HTTP42160건을 전체 대상 참조/DB 성공 시도/HTTP/offset/quota로 대조했다.
  중복·잘못된 참조·Mock 오류0. 혼합 APIp95는23.484→21.700ms/18.635→21.790ms이므로 지연 개선을 주장하지 않는다.
- 네 원본은 `docs/experiments/s7-delivery-profile-2026-11-02-10k-publish-batch-{1,10,1-repeat,10-repeat}.json`에 수정 없이 보존했다.
  UUID/비유한 값 미포함을 확인한다. [경계·전체 결과·트레이드오프·레퍼런스](S7_RELAY_PUBLISH_BATCH.md)에 설명했다.
- Spring Kafka3.3.16/Kafka clients3.9.2/Spring JDBC6.2.19/Micrometer1.15.12 실제 캐시와 해당 버전 공식 문서,
  Spring JDBC sources의 트랜잭션 시작/commit/연결 복원 경계도 대조했다.
  AWS Outbox/중복 멱등성, Debezium CDC/Outbox SMT 대안을 검토했지만 새로운 connector는 도입하지 않는다.
- 100만 건과10만 건 task는 이번에 실행하지 않았다. 해당 task에도 `-PpublishBatchSize`를 전달할 수 있게 준비했다.
  기본값을10으로 올리기 전에 같은 옵션의10만 건과실시간 지연을 재검증한다.
  원래100만 건5초 timeout 원인과S7 전체 완료는 여전히 미완료다.
- 추가한 실제 MySQL 회귀4개(ACK 실패/개별 token fencing/묶음 SQL 롤백 후 재발행/stop의 부분 묶음 저장)와
  설정 범위 검증1개를 포함해 `caffeinate -i ./gradlew --no-daemon --console=plain build`를 실행했다.
  **BUILD SUCCESSFUL12분39초/종료 코드0/기본33개 클래스274개 통과/실패·오류·스킵0**을 최종 JUnit XML과 콘솔로 대조했다.
  별도1만 건 실험4회는 이274개와 구분한다. 실행 JAR도 새로 생성했고 BOOT-INF/lib의 실제 의존성 버전도 확인했다.
- 네 실험 명령 전체 시간은 각각3분9초/2분35초/2분42초/2분26초였으며, 표의 발송 시간과 다른 경계다.
  204개 자원 샘플 모두 MySQL cgroup max/oom/oom_kill0, Hikari 상태 결측0이었다.
  네 JSON의 UUID/비유한 값0과 로컬 문서 링크/코드 블록/`git diff --check`를 확인했다.
- 원격main을 읽기 전용으로 확인해9cf1786 그대로임을 확인했고 푸시하지 않았다.
  Git 기존 author identity를 유지한다. Docker에는 기존 notification-lab-mysql-1만 healthy로 남아 있다.
  사용자 DB/.env/IntelliJ/volume과 기존100만 건 FAIL 원본은 변경하지 않았다.


## 2026-11-02 — S7 완료 저장10만 건 비교와 전체 스캔 잠금 수정

- 시작37d4d3c/main/원격 추적보다9개 앞선 깨끗한 상태. AGENTS/CONTRIBUTING/PLAN/README/기존 기록을 읽고,
  운영·Java 부하 코드는 그대로 단건→구 OR10건 각1회를 실행했다. 두 실행 전후37d4d3c와 Java/Gradle diff가 없음을 확인했다.
- 첫 실행 명령의 자동 권한 검토는 deadline으로 프로세스 생성 전에 실패했다. 테스트 미실행이며 JUnit 실패가 아니다.
  도구 안내에 따라 같은 명령을1회 재시도해 시작했다. 사용자 MySQL/볼륨/IntelliJ/.env는 변경하지 않는다.
- 명령: `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryLoad -PpublishBatchSize=1`, 이후값10.
  실시간은1을 유지하고 Worker/HTTP/Redis/Hikari/queue/CPU/메모리/예산/5초 probe/상한을 고정했다.
  두 task는 각각 BUILD SUCCESSFUL28분47초/21분59초, 종료 코드0/각1개 테스트 통과/실패·오류·스킵0이었다.
- 단건 사전 저장177.923초/발송1512.978초·66.095/s/대조2.554초,
  구 OR10건 사전 저장152.264초/발송1132.741초·88.281/s/대조2.095초였다.
  캠페인200000+실시간10611=HTTP210611건의 대상 참조/성공 시도1회/Outbox/HTTP/전체 offset/quota를 전수 대조했고 중복·매핑·Mock 오류0.
- 구 OR 처리량은33.57% 증가했지만 혼합 APIp95 297.106→334.034ms/최대1231.243→1731.628ms로 악화했다.
  DB 완료p95 853.201→913.679ms도 다른 경계다. 단독 APIp95도16.143/24.658ms로 달랐다.
  각1회/고정순서/공유 호스트/closed-loop probe의 한계와 성능·지연의 트레이드오프를 함께 남긴다.
- 완료 저장 호출100000→10462/누적520.225→121.232초, 선점729.639→750.444초/ACK55.817→50.676초였다.
  각 구간은 중첩/병렬 caller 시간이며 wall time 비율로 모두 합산하지 않는다.
- 자원샘플686/515개에서 heap최대101.407/104.356MiB, MySQL cgroup1324.871/1268.355MiB,
  스레드97/97/Hikari waiting최대 C1·RT0으로 관측됐다. max/oom/oom_kill0과 상태 결측0을 확인했다.
- 새 읽기 전용 Python 도구로 해당 로그의 Testcontainers MySQL만 검증해60초마다 전역 row lock/순간 wait edge를 관찰했다.
  28/21회·오류0, 마지막 누적값3회18ms·최대11ms/2회1ms·최대0ms였다. 순간 대기/edge는 관측값0이었다.
  마지막 샘플은98391/95165건 시점이라 이후 구간을 포함하지 않는다. 관찰 오버헤드와 전역 지표의 귀속 한계를 기록했다.
- [전체 조건·원본·레퍼런스](S7_RELAY_100K_COMPARISON.md)에 네 HTTP/관찰 원본을 수정 없이 보존했다.
  Python 대상 검증/오류 미노출/기존 파일 보존/종료 후 미접근/예상 밖 필드 거절5개는0.006초/종료 코드0으로 통과했다.
- 별도100100행 SQL 진단1차는19초/실패1이었다. 구 OR10건의 PRIMARY/index 전체 스캔·추정rows1과104103개 레코드 잠금,
  실시간 완료/접수 약1초 대기 및 SKIP LOCKED 선점의 빈 결과를 관측했다. [첫 FAIL 원본](experiments/s7-relay-100k-2026-11-02-publish-locks-before.json)을 보존했다.
- `published(List)`를 같은 트랜잭션의 기본키 단건 UPDATE최대10번으로 바꿨다. 단건 경로와ACK/token/시도/offset/기본값1은 유지했다.
  UPDATE 개수 대신 연결·트랜잭션 관리/commit 횟수를 줄이고, 각 접근을 기본키 조건으로 좁히는 선택이다.
- 수정 경로의1차 가드는17초/실패1이었다. RT세 경로는 진행했지만 물리 잠금11개를10행과 비교해 실패했다.
  당시 추가1개의 LOCK_DATA 분류는 미수집이라 정확한 의미를 확정하지 않는다. [가드 FAIL](experiments/s7-relay-100k-2026-11-02-publish-locks-initial-guard-failure.json)도 보존했다.
- v3는 EXPLAIN을 별도 autocommit 연결로 분리하고 supremum/unknown을 집계했다. 키/행/연결/트랜잭션 ID는 출력하지 않는다.
  현재 단건/10건과구 OR대조군을 같은 fixture에서 비교해19초/종료 코드0/테스트1개 PASS였다.
  [최종 원본](experiments/s7-relay-100k-2026-11-02-publish-locks-after.json)은 현재 실제 PRIMARY레코드1/10·대기edge0·RT선점1·세 경로 holder 종료 전 완료를 확인했다.
  구 OR대조군은 실제100100+supremum4003/edge2/RT선점0/완료·접수 대기를 다시 관측했다. 이는 실제 UPDATE만으로의 결함 재현이다.
- 새 SQL 회귀를 기본 테스트에 포함하고 `outboxLockProbe --tests '*OutboxPublishProbeTest'`로도 선택할 수 있게 했다.
  수정판의 전체 빌드 후 추가10만 건을 재검증한다. 기존두 실험을 수정판 수치로 사용하지 않으며,
  단건 경로 무변경으로 첫 기준선을 재사용하는 한계도 구분한다. 원래100만 건 timeout 원인은 계속 미확정이다.
- 수정판 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **BUILD SUCCESSFUL11분56초/종료 코드0**.
  최종 JUnit XML과 콘솔에서 **34개 클래스275개 통과/실패·오류·스킵0**을 대조했다. 신규 SQL회귀1개가275개에 포함된다.
  실행 JAR도 생성했다. 기본 회귀 안의 재실행에서도 현재 PRIMARY 실제레코드1/10과RT세 경로 진행,
  구 OR대조군의100100개 실제 레코드 잠금/실시간 선점0을 확인했고 [별도 원본](experiments/s7-relay-100k-2026-11-02-publish-locks-build.json)을 보존했다.
- 원격main은 읽기 전용 확인에서9cf1786 그대로였다. 기존 author identity를 유지한다.
  수정 코드와 기본 회귀를 로컬 커밋으로 고정한 뒤 해당 버전의 추가10만 건을 실행한다. 푸시는 하지 않는다.
- 구 OR결함은 과거100만 건 실패 뒤37d4d3c에서 추가한 최적화의 별도 문제다. 원래 접수timeout 원인으로 소급하지 않는다.


## 2026-11-02 — S7 잠금 수정판557b2cf의 추가10만 건 재검증

- 수정/회귀 증거를557b2cf로 로컬 커밋한 뒤 깨끗한 main에서 실행했다. 명령은
  `caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryLoad -PpublishBatchSize=10`.
  이후에도 Java/Gradle/scripts diff가 없음을 확인했다. Worker/연결/자원/예산/5초 제한과 실시간1을 유지했다.
- **BUILD SUCCESSFUL22분53초/종료 코드0/부하 테스트1개 통과/실패·오류·스킵0**이었다.
  원본 UTC2026-11-02T06:12:52~06:35:41. 사전 저장170.306초/발송1170.631초·85.424/s/최종 대조2.174초.
- 캠페인100000+실시간4639=HTTP104639건의 대상 매핑/DB 성공 시도1회/Outbox/HTTP/전체 offset/quota를 전수 대조했다.
  중복·매핑·Mock 오류0. [수정판 원본](experiments/s7-relay-100k-2026-11-02-point-batch-10.json)의 SHA-256은
  8a8c9b9f39571a35245edeac8504c409de7d9be66bcc8c62f61cd704ecc61c45다.
- 변경하지 않은 단건 경로의 첫 기준선1512.978초/66.095/s를 재사용하면 발송22.63% 감소/처리량29.24% 증가다.
  같은 최종 커밋으로 단건을 다시 실행한 결과와 구분한다. 구 OR10건보다는 시간3.34% 증가였다.
  각1회/순서 고정/공유 호스트/closed-loop 실시간 요청이라 통계적 유의성·운영 성능을 확정하지 않는다.
- 혼합 APIp95 364.875ms/최대1310.980ms는 기준선297.106/1231.243ms보다22.81%/6.48% 증가였다.
  단독 APIp95도21.338ms로 기준선16.143ms와 달랐다. DB 완료p95 936.484ms/최대2058.530ms는 다른 경계다.
  처리량 개선을 실시간 SLO 개선으로 표현하지 않고 기본값1/실시간1을 유지한다.
- 완료 저장 트랜잭션 호출10454회/누적156.363초, 선점753.411초/ACK52.936초였다.
  SQL UPDATE개수 대신 연결·트랜잭션 관리/commit을 묶는 구현이다. 중첩/병렬 시간은 wall time비율로 합산하지 않는다.
- 자원샘플528개/heap최대104.355MiB/MySQL cgroup1273.152MiB/스레드97/Hikari waiting최대 C1·RT0.
  max/oom/oom_kill0, Hikari 상태 결측0이었다. [외부 잠금 관찰](experiments/s7-relay-100k-2026-11-02-point-batch-10-locks.json)은22회/오류0,
  마지막 누적4회·5ms·최대2ms/순간대기·edge0을 관측했다. 마지막 샘플은96243건/1125.675초라 이후 구간은 포함하지 않는다.
- 이번 세100k 실험의 합계는 캠페인300000+실시간15250=HTTP315250건이며 연속30만 건 단일 부하가 아니다.
  전체275개 기본 회귀는557b2cf 직전 실제 통과 기록이다. 운영/테스트 코드가 같아 이번에는 부하 task만 실행했으며275개를 재실행한 것으로 기록하지 않는다.
- 세 실험/SQL 회귀의 성공·실패 원본을 모두 보존했다. UUID/비유한 값 미포함, 문서 링크/코드 블록과diff를 확인한다.
  Docker에는 기존 notification-lab-mysql-1만healthy로 남았고 사용자DB/.env/IntelliJ/volume은 변경하지 않았다.
  원래100만 건 FAIL 원본도 변경하지 않는다.100만 건 실행과 원래timeout 원인 항목은 계속 미완료이며 푸시하지 않는다.


## 2026-11-02 — S7 고정 자원에서 로컬 Relay1/2개 사전 비교

- 시작ada8b67/main/원격 추적보다11개 앞선 깨끗한 상태에서 AGENTS/CONTRIBUTING/PLAN/README/이전 기록을 확인했다.
  10만 건 선점 caller753.411초를 근거로 Worker 증설 전에 Relay 공급 경로의 병렬화 효과부터 확인한다.
- 운영 Java/resources와 기존 기본값은 변경하지 않았다. 테스트 전용 `relayScalingPilot`은 같은 앱의 OutboxStore/DB 풀/producer를
  공유하는 기존 Relay 루프를1..3개만 실행한다. 자동 캠페인 Relay bean을 끄고 중복 실행을 거부한다.
  1개 기준선도 같은 테스트 전용 스케줄러를 사용하므로 예전 자동 Relay 실험의 기준선을 재사용하지 않는다.
- 같은 루프는 겹치지 않으며 완료 뒤100ms마다 고정 작업만 등록한다. 개별 메시지 future/제출 대기열은 추가하지 않는다.
  예상 밖 주기 작업 종료를 감지하고 종료 시 신규 선점을 멈춰 실행 중 ACK/부분 완료 저장을 기다린다.
  정상30초+interrupt15초의 종료 상한을 두고 두 번 close해도 중복 stop하지 않는다.
- 첫1개 실행은44초/테스트1개 실패였다. KafkaTemplate의 Boot 제네릭 bean 조회 오류로 캠페인 Relay 시작 전에 실패했다.
  [원본](experiments/s7-relay-scaling-2026-11-02-initial-bean-failure.json)을 보존한 뒤 조회를 수정했다.
  이후 네 실행은 [동일 파일 SHA-256](experiments/s7-relay-scaling-2026-11-02-source.json)을 확인했다.
- 명령은 `caffeinate -i ./gradlew --no-daemon --console=plain relayScalingPilot -PcampaignRelays=N`이다.
  N을1→2→2→1로 바꾸고 매번 새 JVM/격리 MySQL/Kafka/Redis에서1만 건을 실행했다.
  완료 저장10건/실시간1건, Worker3/HTTP3/Redis3/Hikari4/queue0, 캠페인200/s·burst20, CPU/메모리와5초 접수 제한을 유지했다.
- 네 task는 BUILD SUCCESSFUL/종료 코드0/각1개 통과/실패·오류·스킵0이며 전체 시간2분7초/1분56초/2분30초/2분1초였다.
  발송82.887/72.809/101.600/76.114초, 처리량120.646/137.346/98.426/131.381/s였다.
  캠페인40000+실시간1711=HTTP41711건의 전체 매핑/성공 시도1회/PUBLISHED/HTTP/offset=end/quota를 대조했다. 중복·매핑·Mock 오류0.
- 혼합 APIp95는13.578/11.583/40.438/10.804ms, 최대29.703/22.956/1490.550/78.501ms였다.
  2개 조건이 일관되게 빠르지 않았고 원래100만 건 timeout 원인은 여전히 미확정이다. 앱 기본값과 배포 설정을 유지한다.
- 선점 호출10038/10554/10715/10048회·누적44.837/53.745/87.916/39.040초였다.
  병렬 타이머는 중첩되고 빈 폴링도 포함한다. 이 시간을 DB 내부 실행/잠금 대기로 단정하지 않는다.
  159개 자원샘플의 MySQL max/oom/oom_kill0, Hikari 결측0이었다. 캠페인 waiting최대0/2/1/0, 실시간0이었다.
  동시 루프1/2/2/1과 종료 후 active0/대기 주기 작업0/terminated=true를 확인했다.
- [문제·고정 조건·실제 수치·한계·버전별 공식 참고](S7_RELAY_SCALING_PILOT.md)에 네 PASS/첫 FAIL 원본을 보존했다.
  같은 JVM/공유 풀의 로컬 병렬 처리이며 여러 서버 자원 증가나 다중 프로세스 동시 강제 종료를 입증하지 않는다.
- 전체 기본 회귀 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **BUILD SUCCESSFUL12분8초/종료 코드0**이었다.
  최종35개 클래스 JUnit XML과 콘솔에서 **278개 통과/실패·오류·스킵0**을 대조했다. 기존275개+신규 실행기3개다.
  운영 코드가 같아 두 실행 JAR task는UP-TO-DATE였고 기본 회귀는 실제 재실행했다. 별도 발송4회와 구분한다.
- 실험/기본 회귀 뒤에도 소스 SHA-256과 원래100만 건 FAIL 원본이 같음을 확인했다. 새 JSON의 UUID/비유한 값/민감 필드가 없음을 확인했다.
  문서 링크/코드 블록/diff를 확인했다. Docker에는 기존 notification-lab-mysql-1만healthy로 남았고 사용자DB/.env/IntelliJ/volume은 변경하지 않았다.
- 원격main은 읽기 전용 확인에서9cf1786 그대로였다. Git identity를 유지하고 푸시는 하지 않는다.
  다음 작은 진단은 DB 연결 취득/SQL/commit과Kafka offset 저장 비용의 세분화다.100만 건과 유료/외부 서버 실행은 이번에 하지 않았다.


## 2026-11-02 — S7 JDBC와 Kafka offset 저장 비용 세분화

- 시작c64acf0/main/원격 추적보다12개 앞선 깨끗한 상태. AGENTS/CONTRIBUTING/PLAN/README/직전 결과를 확인했다.
  `deliveryTimingPilot`에서만 기존 Hikari/consumer를 감싸고 기존 트랜잭션 proxy 바깥에 계측 scope를 둔다.
  운영 Java/resources/DB 격리 수준/Worker/공유 예산/기본 RECORD ack는 변경하지 않는다.
- 역할별7개 scope×14개 고정 구간의 count/failures/total/mean/max만 저장한다. JDBC 연결 획득/prepare/execute/commit/rollback,
  autoCommit/격리 수준/read-only 확인·설정/반환과 실제 consumer.commitSync를 나눴다. SQL/인수/레코드/예외 메시지는 추가 저장하지 않는다.
  자체 offset 커밋·재시도나 무한 표본 버퍼를 만들지 않는다. JDBC 예외와 consumer 인수/예외를 그대로 전달한다.
- 첫 단위 검증은6초/8개 중7개 통과·1개 실패였다. 바인딩 인수 없는 update(String) 호출을 테스트 JDBC 대역에 맞는 PreparedStatement 경로로 수정했다.
  이후 단위/진단9개가4초/실패·오류·스킵0으로 통과했다. 기존 운영 코드 오류를 수정한 것으로 표현하지 않는다.
- 실제1천 건 v1/v2는42초/44초·각1개 테스트 통과/실패·오류·스킵0이었다.
  각각 캠페인1000+실시간97/98건을 전수 대조했다. v2는 연결 상태를 autoCommit/격리/read-only로 나누고 계측 count 가드를 추가했다.
- 후속 명령은 `caffeinate -i ./gradlew --no-daemon --console=plain deliveryTimingPilot -PcampaignRelays=N`이다.
  같은 [소스 SHA-256](experiments/s7-delivery-timing-2026-11-02-source.json)으로 N=1→2→2→1, 각1만 건을 새 JVM/격리 인프라에서 실행했다.
  완료 저장10/실시간1, Worker3/HTTP3/Redis3/Hikari4/queue0, 캠페인200/s·burst20, 자원과5초 probe 제한을 유지했다.
- 네 task는 BUILD SUCCESSFUL/종료 코드0/각1개 테스트 통과/실패·오류·스킵0이었다.
  task2분13초/2분19초/1분55초/2분1초, 발송83.733/93.196/71.916/78.354초·119.428/107.301/139.050/127.626/s였다.
  캠페인40000+실시간1717=HTTP41717건의 대상 매핑/성공 시도1회/PUBLISHED/HTTP/offset=end/quota를 전수 대조했고 중복·매핑·Mock 오류0.
- 혼합 APIp95 13.432/20.123/9.157/9.665ms, 최대57.451/145.725/22.851/69.546ms였다.
  조건별2회·공유 호스트·closed-loop 관찰이며 무계측 대비 개선/오버헤드와 운영 성능을 확정하지 않는다.
- 캠페인 Worker 각 단계의 call/acquire/commit은 각10000회, JDBC execute40000/80000/40000회였다.
  현재 permit 전후 claim을 쓰는 설정에서 **알림당 Worker JDBC16회/DB 커밋3회**다. 다른 프로필/재시도에 일반화하지 않는다.
  Kafka commitSync10000회씩/평균5.986/5.892/5.770/6.008ms, async0/계측 실패0이었다. 기존 handler 밖의 비용이다.
- Worker 세 단계의 연결 획득 합은 건당0.004/0.715/0.561/0.004ms, JDBC 실행 합8.232/10.055/6.796/7.124ms,
  DB 커밋 합3.639/4.338/2.981/3.020ms였다. caller 시간이며 DB 서버 CPU/잠금/fsync의 단일 원인으로 단정하지 않는다.
  Outbox 선점의 격리 상태 확인·설정/복원도 호출당1.033/1.344/1.114/0.910ms로 관측했고 기존 READ COMMITTED를 유지했다.
- 157개 자원 샘플의 Hikari 결측0/maximum4, MySQL max/oom/oom_kill0이었다.
  캠페인 waiting최대0/1/1/0·실시간0, 앱 종료 뒤 pool1개씩 종료/consumer3개 wrapping/activeCalls0을 확인했다.
  관찰 scope 밖의 API/지표 SQL과 구간 사이의 매핑/스케줄링/계측 오버헤드는 모두 귀속하지 않는다.
- [범위·수치·버전별 공식 소스·원본](S7_DELIVERY_TIMING.md)에1천 건2회와1만 건4회 원본을 수정 없이 보존했다.
  다음 후보는 DB 완료된 offset의 유한 개수·시간 기준 묶음 저장 비교다. 재소비 범위와 미완료 offset/오류/리밸런스 검증 전 기본값을 바꾸지 않는다.
- 전체 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **BUILD SUCCESSFUL11분36초/종료 코드0**이었다.
  최종36개 클래스 JUnit XML과 콘솔에서 **283개 통과/실패·오류·스킵0**을 대조했다. 기존278개와 신규 계측 검증5개다.
  두 실행 JAR task는UP-TO-DATE였고 기본 회귀는 실제 재실행했다. 별도1천/1만 건과 구분한다.
- 이후에도 계측 소스 해시와 원래100만 건 FAIL 원본이 같음을 확인했다. 새 원본의 UUID/비유한 값/민감 필드 미포함과 문서 링크/diff를 확인했다.
  Docker에는 기존 notification-lab-mysql-1만healthy로 남았고 사용자DB/.env/IntelliJ/volume은 변경하지 않았다.
  기존 Git identity를 유지하고 원격main은 읽기 전용 확인에서9cf1786이었다.
  100만 건 재실행/원래5초 timeout 원인 확정/다중 서버 배포/실제 공급자 호출/푸시는 하지 않았다.


## 2026-11-02 — S7 완료 offset의 COUNT_TIME 비교와 장애 경계

- 시작1029686/main/원격 추적보다13개 앞선 깨끗한 상태에서 AGENTS/CONTRIBUTING/PLAN/README/직전 진단을 확인했다.
  기본 RECORD와 운영 Java/resources를 유지하고 테스트에서만 COUNT_TIME(ackCount10/ackTime100ms)을 선택한다.
  동기 commit/asyncAcks=false/autoCommit=false/max.poll.records1/poll500ms와 기존 종료 customizer를 확인한다.
  시간 기준은 처리/poll 사이의 확인이며 강제100ms 마감이나 총 중복 횟수 상한이 아니다.
- 사전 정책/처리 중 offset/진입 timeout·큐 포화/DB 실패/종료·재시작/저유량 tail13개가1분8초에 통과했다.
  실제 프로세스 종료·재소비, 두 모드의7초 pause(5초 max.poll 초과)와 리밸런스·Worker/Relay 재시작6개도4분48초에 통과했다.
  최종 설정 가드를 보강한 소스는 전체 회귀에서 다시 확인한다. 사용자의 DB/volume을 초기화하지 않는다.
- [복수 완료 레코드의 사전 실제 JVM 종료](experiments/s7-offset-commit-2026-11-02-safety-pilot.json)는 warmup20+12건을 수동partition0에 발행했다.
  native commit RPC 전 broker22/DB 완료28에서 강제 종료했다. 완료6건을 재소비했으며 이6건의 공급자 재호출은0이었다.
  재시작 호출4건은 아직 처리 전인 작업이다. 전체32개 호출/성공 시도32개, 완료 행 fingerprint 불변/최종offset32를 확인했다.
  RPC 응답 유실 전체 시나리오나 공급자 성공 뒤 DB 저장 실패의 exactly-once를 증명하지 않는다.
- `offsetCommitPilot -PdeliveryTargets=1000 -PoffsetMode=COUNT_TIME`은1분1초/테스트1개 통과·실패/오류/스킵0이었다.
  캠페인1000+실시간98건 전수 대조, sync commit245회/누적1.921초였다. 이후 마지막 offset 관측을 보강했다.
- 명령은 `caffeinate -i ./gradlew --no-daemon --console=plain offsetCommitPilot -PoffsetMode=MODE`이다.
  [같은 최종 소스 SHA-256](experiments/s7-offset-commit-2026-11-02-source.json)으로 RECORD→COUNT_TIME→COUNT_TIME→RECORD, 각1만 건을 새 인프라에서 실행했다.
  캠페인Relay2/완료 저장10, 실시간Relay1/완료 저장1/RECORD, Worker3/HTTP3/Redis3/Hikari4/queue0과 캠페인200/s·burst20,
  CPU/메모리/Mock1ms/기존 계측/5초 probe 제한을 유지했다. 정책 외 독립 조건을 바꾸지 않는다.
- 네 task 모두 BUILD SUCCESSFUL/종료 코드0/각1개 통과/실패·오류·스킵0이었다. 전체2분38초/2분31초/2분16초/2분49초,
  캠페인 완료 관측101.078/86.897/81.048/111.512초·98.933/115.079/123.383/89.676건·초였다.
  캠페인40000+실시간1910=HTTP41910건을 전체 대상/성공 시도1회/PUBLISHED/HTTP/각partition offset=end/quota로 대조했다. 중복·매핑·Mock 오류0.
- commitSync10000/2163/2019/10000회·누적63.178/15.278/14.271/64.823초였다. 호출 수78.37%/79.81% 감소다.
  처리량 증가16.32%/37.59%를 관측했지만 각2회·공유 호스트·순차 probe이므로 통계적 유의성/운영 성능을 확정하지 않는다.
  캠페인 완료 관측→offset 확인0.294/0.410/0.403/0.274초에는 자원 샘플/실시간 완료 대기와 Admin 관측 비용이 포함된다.
- 혼합 APIp95는18.228/20.974/20.123/25.399ms, 최대55.399/115.243/184.559/264.187ms였다. 실시간 SLO 개선을 보장하지 않는다.
  COUNT_TIME b의 초기 read-only 확인3회 증가는 관측했으나 quota/재소비 분류 counter를 수집하지 않아 원인을 단정하지 않는다.
  시도 시작/완료/공급자 호출은각10000회였고 계측 실패와async commit은0이었다.
- [전체 조건/공식 레퍼런스/원본/한계](S7_OFFSET_COMMIT_PILOT.md)를 기록한다.178개 자원 표본의 Hikari 상태와 MySQL 자원 상한을 확인한다.
  기본 RECORD를 유지하고 다음은 같은 정책의10만 건/실시간 tail 검증과 적용 여부 판단이다.
- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **BUILD SUCCESSFUL15분22초/종료 코드0**이었다.
  최종37개 클래스 JUnit XML과 콘솔에서 **294개 통과/실패·오류·스킵0**을 대조했다. 기존283개+새 정책/모드11개다.
  최종 설정 가드와 새 모드 장애 경계를 실제 재실행했다. 두 실행 JAR task는UP-TO-DATE였고 운영 Java/resources diff0을 확인했다.
- [전체 회귀의 실제 중단 원본](experiments/s7-offset-commit-2026-11-02-safety-build.json)은 broker22/DB 완료27이었다.
  완료5건 재소비/해당5건 공급자 재호출0, 미처리5건 신규 호출/전체32건 호출32회, 완료 행 불변/최종offset32를 재검증했다.
- 이후 소스 해시/원래100만 건 FAIL 원본이 같고 새 원본에 UUID/비유한 값/민감 필드가 없음을 확인했다.
  문서 링크/diff를 확인한다. Docker에는 기존 notification-lab-mysql-1만healthy로 남았고 사용자DB/.env/IntelliJ/volume은 변경하지 않았다.
  기존 Git identity와 원격main9cf1786을 읽기 전용으로 확인했다.100만 건 재실행/유료 서버/실제 공급자/푸시는 하지 않았다.
  새 모드의 모든 HTTP 재시도/Retry·DLQ/commit RPC 장애 조합을 검증한 것은 아니며 후속 경계 보강과10만 건 확대 뒤 적용을 판단한다.


## 2026-11-02 — S7 COUNT_TIME HTTP/commit RPC 오류 경계와 10만 건 도구

- 시작651f8d7/main/원격 추적보다14개 앞선 상태. AGENTS/CONTRIBUTING/PLAN/README/직전 결과를 확인했다.
  운영 Java/resources/기본 RECORD를 유지하고 테스트 전용 검증을 보강한다. 새 브랜치/푸시는 하지 않는다.
- 실제 MySQL/Kafka/HTTP에서 성공·500·429·영구400·응답 timeout을 RECORD/COUNT_TIME 각각 검증한다.
  시도1/3/3/1/3회, Retry0/2/2/0/2개, DLQ0/1/1/1/1개와 DB 이력/Outbox PUBLISHED/각 partition offset=end를 대조했다.
  timeout은 Mock 수락3회/클라이언트 UNKNOWN이다. 외부 공급자의 exactly-once를 주장하지 않는다.
- 실제 native commitSync 전 미전송 오류와 실제 성공 후 호출자 응답 유실을 동일한 TimeoutException으로 주입했다.
  후속 commit을 계속 거절하고 consumer group 이탈 후 DB/브로커를 따로 읽는다. 물리 네트워크 단절 재현과 구분한다.
  동일 group/topic 새 JVM의 정상 재할당으로 복구하며 seek/reset/재발행을 하지 않는다.
- 사전 선택 실행21개는2분47초/종료 코드0/실패·오류·스킵0이었다.
  RPC 전 broker22/DB28/완료6건 재소비, RPC 후 broker29/DB29/재소비0, HOLD broker22/DB24/재소비2였다.
  각32건 공급자 호출/성공 시도32개, 완료 행 fingerprint 불변/최종offset32를 확인했다.
- 최종 전체 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **16분2초/종료 코드0**이었다.
  새37개 클래스 JUnit XML과 콘솔에서 **302개 통과/실패·오류·스킵0**을 대조했다. 기존294개+신규8개다.
  기본 회귀는 실제 재실행했고 두 실행 JAR task는UP-TO-DATE/운영 Java/resources diff0이었다.
  RPC 전 broker21/DB28/재소비7, RPC 후 broker27/DB27/재소비0, HOLD broker22/DB27/재소비5에서도 같은32건 불변 조건을 확인했다.
- [판단 기준/상세/실제 원본/공식 참고](S7_OFFSET_100K.md)를 보존했다. 코드15개 SHA-256을 고정했다.
  `offsetCommitLoad`는100000건만 허용하며 test/check/build와100만 건 task에 자동 연결하지 않는다.
  다음 실행은 같은 소스/자원/Relay2/Worker3/Hikari4/200/s/완료 저장10/5초 probe 제한의 RECORD→COUNT_TIME 각1회다.
  10만 건 발송 결과를 아직 완료로 기록하지 않는다.
- 기존 Git identity와 원격main9cf1786을 읽기 전용 확인했다. 원래100만 건 FAIL 원본 해시는 불변이다.
  사용자DB/.env/IntelliJ/volume, 기본 정책과 예산을 유지한다. 실제 공급자/유료 서버/100만 건/푸시는 실행하지 않는다.


## 2026-11-03 — S7 같은 코드의10만 건 offset 비교와 기본 정책 판단

- 직전 검증/도구를740d2ef로 로컬 커밋한 뒤 코드를 고정했다. 운영 Java/resources와 기본 RECORD는 바꾸지 않는다.
  같은 소스15개 SHA-256으로 새 JVM/격리 인프라에서 RECORD→COUNT_TIME 각1회 실행했다.
  원본/실행 명령/시각은UTC11월2일이며 한국 시간으로 첫 실행11월2~3일/둘째11월3일이다.
- 두 명령은 `caffeinate -i ./gradlew --no-daemon --console=plain offsetCommitLoad -PoffsetMode=RECORD` 및COUNT_TIME이다.
  두 task는 BUILD SUCCESSFUL/종료 코드0/각1개 통과/실패·오류·스킵0이었다. 전체25분45초/22분12초,
  사전 저장207.384/202.838초, 실제 발송1295.666/1083.862초·77.180/92.263건·초였다.
  사전 저장/단독50건/전수 대조 시간은 발송 처리량 계산에서 제외하고 캠페인 앱 기동은 포함한다.
- 캠페인Relay2/완료 저장10, 실시간Relay1/완료 저장1/RECORD, 역할별Worker3/HTTP3/Redis3/Hikari4/queue0,
  캠페인200/s·burst20/Mock1ms/기존 자원·세부 계측·5초 접수 제한을 고정했다. 정책 외 독립 조건을 바꾸지 않는다.
- 캠페인200000+실시간9563=HTTP209563건의 전체 대상 매핑/성공 시도1회/Outbox PUBLISHED/HTTP 감사/각partition offset=end/quota를 대조했다.
  HTTP 중복·매핑 오류·Mock 제한/오류0이었다. 두 독립10만 건이며 단일 연속20만 건이 아니다.
- 캠페인 commitSync100000→23891회(76.109% 감소), 누적625.088→162.836초/평균6.251→6.816ms였다.
  RPC가 빨라진 결과가 아니라 호출 횟수를 줄였다. 누적 병렬 시간과 wall time 감소를 동일시하지 않는다.
  마지막 완료 관측→offset 확인0.636/0.499초에는 자원 표본/실시간 대기/Admin polling이 포함된다.
- 처리량은19.54% 높고 발송시간은16.35% 짧게 관측됐다. 반면 실시간 접수p95가97.694→202.728ms,
  p99는657.172→746.529ms, 최대1410.648→1548.912ms, DB 완료p95는634.922→787.659ms로 높게 관측됐다.
  단독APIp95도21.292/23.440ms로 달랐고 조건별1회/공유 호스트/closed-loop/실시간 표본5219/4244개다.
  통계적 유의성/실시간 SLO 개선/지연 악화의 확정 원인을 주장하지 않는다. **기본 RECORD를 유지한다.**
- COUNT_TIME 초기 read-only 확인100001회 중 추가1회의 quota/재소비 원인은 분류하지 못했다.
  시도 시작/완료/공급자 호출은각100000회였다. 기존 Worker JDBC16회/DB 커밋3회의 비용도 남아 있다.
- 총1055개 자원 표본의 Hikari 결측0/maximum4/MySQL max·oom·oom_kill0, waiting 최대 C2/RT0을 확인했다.
  각 역할 pool1개 종료/consumer3개 wrapping/activeCalls0, Relay2개 종료/대기 작업0을 확인했다.
- [전체 수치·해석·공식 참고](S7_OFFSET_100K.md), 두 원본과 코드 커밋/해시를 담은 [실행 메타데이터](experiments/s7-offset-100k-2026-11-02-execution.json)를 기록했다.
  다음 작은 단계는 제한된 표본에서 실시간 지연의 공유 DB/연결/처리 구간을 분리 관찰하는 것이다.
  기본 정책 전환이나100만 건 재실행을 먼저 하지 않는다. 원래100만 건의5초 timeout은 이번에 재현되지 않았고 원인도 미확정이다.
- 소스15개와 원래100만 건 FAIL 원본 해시의 불변을 확인했다. 두 원본은 수정 없이 복사했다.
  실험 뒤 Docker에는 기존 notification-lab-mysql-1만healthy로 남았다. 사용자DB/.env/IntelliJ/volume을 변경하지 않았다.
  전체 기본 회귀302개 통과 이후 테스트 코드는 변경하지 않았다. 후속 변경은 실제 결과와 계획 문서뿐이다.
  실제 공급자/여러 서버/유료 자원/100만 건 재실행/푸시는 하지 않는다.


## 2026-11-03 — S7 실시간 접수 흐름과 요청별 JDBC 구간 진단

- 시작1e2307c/main/원격 추적보다16개 앞선 깨끗한 상태에서 AGENTS/CONTRIBUTING/PLAN/README/직전 결과를 확인했다.
  기본 비동기 POST는 NotificationService.send가 아니라 Controller→IdempotentSubmissionService.submit→SubmissionService.accept다.
  알림INSERT/역할UPDATE/작업INSERT/OutboxINSERT를한 연결/한 트랜잭션/SQL4회/DB commit1회로 처리한 뒤202를 반환한다.
  [호출 흐름·트랜잭션·측정 범위·학습 질문](S7_API_ADMISSION_TIMING.md)을 코드 링크와 함께 정리했다.
- 기존 계측에서 빠진 API 접수를 테스트 전용으로 보강했다. servlet 필터→accept 프록시 바깥→기존 DataSource 래퍼를 연결해
  같은 요청의 client/server/획득/prepare/개별SQL4회/commit/상태 확인·반환을 기록한다. 본문/수신자/ID/SQL/예외 메시지를 저장하지 않는다.
  순차 probe1개/trace최대5000행/고정 JDBC14구간/개별SQL4개/클라이언트5초/필터 완료 확인2초 상한을 둔다.
- apiAdmissionPilot은1000..10000건만 허용하며 기본build에 연결하지 않는다. 캠페인Relay2/완료 저장10,
  실시간Relay1/완료 저장1/RECORD, Worker3/Hikari4/HTTP3/Redis3/queue0/200/s와 기존CPU·메모리를 유지했다.
  운영 Java/resources/풀/격리 수준/기본 RECORD를 바꾸지 않는다.
- 첫 컴파일은 필터 제네릭 추론 오류로6초에 실패했다. 타입을 명시한 뒤 선택18개는5초/실패·오류·스킵0으로 통과했다.
  이후 개별SQL 시간과 상대시각을 보강하고 실험 소스9개 SHA-256을 고정했다.
- 1천 건COUNT_TIME 연결 검증은57초/종료 코드0/테스트1개 통과/실패·오류·스킵0이었다.
  캠페인1000+실시간94=HTTP1094건 전수 대조, 요청별SQL4회/획득·커밋·반환1회/rollback0과 구간 대응을 확인했다.
- 같은 소스로 새 JVM/격리 인프라에서1만 건RECORD→COUNT_TIME 각1회 실행했다. task2분36초/2분39초,
  사전 저장17.984/18.729초, 발송104.202/106.102초·95.968/94.249/s였다. 각1개 테스트 통과/실패·오류·스킵0/종료 코드0이었다.
  캠페인20000+실시간1034=HTTP21034건의 전체 대상 매핑/이력1회/Outbox PUBLISHED/HTTP 감사/각partition offset=end/quota를 대조했다.
  중복·매핑·Mock 제한/오류0, 실시간1034건 모두 요청별 계측이 대응됐다. 별도1천 건까지HTTP22128건이다.
- 혼합APIp95는21.373/26.318ms, 최대183.529/239.539ms, 서버 필터p95는18.939/22.439ms였다.
  commitSync10000→2612회로 줄었지만 이번1만 건의 처리량 개선은 미관측이다. 각1회/공유 호스트/새 계측 오버헤드가 있다.
  기존10만 건의97.694→202.728ms 수준의p95는 미재현이고 원래100만 건의5초 timeout 원인도 여전히 미확정이다.
- 혼합 응답 상위ceil(N×5%)24개씩의 같은 요청에서 평균SQL 합14.422/16.330ms·commit10.266/18.775ms,
  연결 획득2.578/0.254ms를 관측했다. 서로 다른p95를 빼서 원인을 계산하지 않는다.
  가장 느린COUNT_TIME 요청239.539ms에서는 SQL57.984ms/commit139.999ms/획득0.003ms였다.
  RECORD의다른 요청은획득59.933ms였지만실시간 pool waiting97개 표본은모두0이었다. 획득시간 전체를풀 대기로 단정하지 않는다.
- [원본·명령·시각·해시·가장 느린 요청 구간 요약](experiments/s7-api-admission-2026-11-03-analysis.json)을 보존했다.
  다음 작은 단계는 긴SQL/commit에서 DB 내부 잠금·I/O와 호출자 스케줄링을 구분할 증거를 제한적으로 수집하는 것이다.
  현재 증거만으로 풀/인덱스/격리 수준을 바꾸지 않고 기본 RECORD를 유지한다.
- 첫 전체 회귀는 새 테스트가 금지 문자열sql을 정상 숫자 필드sqlExecutionMillis에도 적용해1개 실패했다.
  156개 통과/1개 실패 확인 뒤중단/종료 코드130으로 보존했다. 전체 통과로 기록하지 않는다.
  검사식은실제SQL 원문 JSON 키로 좁혔다. 해당5개 테스트는4초/실패·오류·스킵0으로 통과했다.
  실험 소스와 최종 회귀 소스의차이는이테스트 검사식 한 줄뿐이다. 계측/운영 코드는변경하지 않았다.

- 최종 전체 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **16분58초/종료 코드0**이었다.
  새38개 클래스 JUnit XML과 콘솔에서 **308개 통과/실패·오류·스킵0**을 대조했다. 기존302개+신규6개다.
  기본 회귀는 실제 재실행했고 두 실행 JAR task는UP-TO-DATE/운영 Java/resources diff0이었다.
- 최종 소스 해시/원래100만 건 FAIL 원본 해시의 불변, 새 원본의 UUID·비유한 값·민감 필드 미포함과 문서 링크를 확인했다.
  기존 Git identity와 원격main9cf1786을 읽기 전용 확인했다. 사용자DB/.env/IntelliJ/volume과 기본 정책을 유지한다.
  실제 공급자/유료 자원/10만·100만 건 재실행/푸시는 하지 않았다.
- 최종 Docker에는 기존 notification-lab-mysql-1만healthy로 남았고 격리 검증 컨테이너는 정리됐다.


## 2026-11-03 — S7 DB 잠금과 커밋 후 호출자 대기 제어군 검증

- 시작3f4362b/main/원격 추적보다17개 앞선 깨끗한 상태에서 AGENTS/CONTRIBUTING/PLAN/README/직전 진단을 확인했다.
  이번에는 운영 SubmissionService/JdbcNotificationStore/DeliveryTaskStore와 실제 Spring 트랜잭션 프록시를 작은 별도context에서 실행한다.
  HTTP/Kafka/Relay/Worker/공급자 부하는 없으며 운영 Java/resources/기본 RECORD/풀·격리 설정을 변경하지 않는다.
- apiWaitProbe는 opt-in SQL 진단이다. MySQL8.4.8/2CPU/2GiB/buffer512MiB/JVM512MiB,
  앱풀4+별도blocker/observer 각1개, 단일 platform worker/큐1개, 워밍업3개+제어3개=접수6개로 제한했다.
  보류200ms/잠금5초/쿼리5초/관찰2초/gate3초/future8초 상한을 둔다. 본문·ID·SQL·예외 메시지는 결과에 저장하지 않는다.
- 정상 접수, 테스트 blocker의RR Outbox 기본키 전 범위 잠금, 실제native commit 반환 후 호출자 반환만 보류하는3조건을 비교했다.
  CPU시간은 ThreadMXBean의현재platform thread만 읽으며 DB 서버CPU나 순수스케줄링시간으로 해석하지 않는다.
- 첫 연결 검증은22초/종료 코드0/테스트1개 통과/실패·오류·스킵0이었다.
  테스트 설정을TestConfiguration으로 분리하고 연결proxy identity 처리를 보강한 뒤 최종6개 소스 해시를 고정했다.
  최종 새MySQL 재실행은 **17초/종료 코드0/테스트1개 통과/실패·오류·스킵0**이었다.
- 최종 정상 조건의wall12.210ms/threadCPU7.388ms/네번째SQL0.517ms/commit1.105ms였다.
  Outbox 잠금 조건은wall250.688ms/CPU3.050ms/네번째SQL240.601ms/commit3.796ms였고,
  실제Outbox 대기 관계1개와 미커밋 행의 비가시성을 확인했다. 해제 후 정상 완료했다.
- 커밋 후 호출자 보류 조건은wall216.580ms/CPU2.742ms/네번째SQL1.163ms/commit호출208.463ms였다.
  native commit이이미반환했고 별도연결에서 접수3개 테이블의새행이 보이지만future는미완료임을 확인했다.
  해당시점대기관계0/gate해제후정상완료였다. 호출자commit시간을DB fsync시간과같다고볼수없음을 확인했다.
- 각측정접수SQL4회/획득·commit·반환1회/rollback0, 전체알림·작업·Outbox각6개/시도이력0/공급자호출0을 확인했다.
  대기 관계0은 순간관찰이며 전체대기부재를 증명하지 않는다. latch는 합성 호출자 지연으로 실제OS선점/네트워크장애와 구분한다.
- [판단 기준·학습 질문·수치·공식 참고](S7_API_WAIT_CALIBRATION.md)와 두원본/소스해시/[실행 메타데이터](experiments/s7-api-wait-2026-11-03-execution.json)를 기록했다.
  제어군 구분은 통과했지만 기존10만 건p95악화/100만 건5초timeout 원인은 여전히 미확정이다.
  다음은 자연 발생 혼합 요청의 세션·시간과 별도DB관찰을 대응할 때의 정확성·오버헤드·상한을 검토하는 작은 단계다.
  풀/인덱스/격리 수준을 추측으로 바꾸거나10만·100만 건부하를 다시 실행하지 않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **16분10초/종료 코드0**이었다.
  새38개 클래스 JUnit XML과 콘솔에서 **308개 통과/실패·오류·스킵0**을 대조했다.
  기본 회귀는 실제 재실행했고 두 실행 JAR task는UP-TO-DATE였다. 별도SQL 제어1개 테스트/3조건과 구분한다.
- 고정소스6개 해시/운영Java·resources diff0/원래100만건FAIL원본 불변을 확인했다.
  기존Git identity와원격main9cf1786을읽기전용으로확인했다. 사용자DB/.env/IntelliJ/volume과기본정책을변경하지 않았다.
  10만·100만건/실제공급자/유료자원/푸시는 실행하지 않았다.
- 새 원본의비유한값/UUID/민감필드미포함과문서링크를확인했다. Docker에는기존notification-lab-mysql-1만healthy로남았다.


## 2026-11-03 — S7 접수 물리 세션과 유효 호출 구간의 DB 관찰 대응

- 시작cfdab26/main/원격추적보다18개앞선깨끗한상태에서AGENTS/CONTRIBUTING/PLAN/README/직전제어군결과를확인했다.
  API연결에진단SQL을추가하지않고 Connector/J9.7.0의캐시된getId를읽어별도observer연결에서대상세션만관찰한다.
  원본드라이버소스의session.getThreadId반환을로컬동일버전sources와공식소스에서대조했다.
- 각native execute/commit 호출의새구간객체를전후확인한다. 조회중구간이끝나거나연결이재사용되면결과를버린다.
  같은연결번호를다음요청이재사용해도이전결과를붙이지않는단위검증을추가했다.
  SQL원문·digest·수신자·ID·예외메시지는보관하지않고고정statement분류/실행중여부/대기관계수만보관한다.
- 샘플러는별도연결1개/스레드1개/20ms fixed delay, 전체조회512회/요청당8표본/최대5000요청,
  쿼리1초/network2초/오류3회후조회중단/종료3+2초상한이다. 미관찰/세션부재/OFF를대기0과구분한다.
  시작시statement consumer와기본3개instrument활성상태만읽고서버계측설정은변경하지않는다.
- 요청대응/관찰상한·오류/기존트랜잭션선택15개는6초/실패·오류·스킵0으로통과했다.
  apiSessionProbe는기존SQL3조건의제어군에세션관찰을붙인다. 초기21초통과후관찰비용·종료상태를추가했고,
  최종17초/종료코드0/테스트1개통과/실패·오류·스킵0이었다. 접수6건/공급자호출0이다.
- 최종세션제어군조회19회/오류0/늦은표본2개버림/잠금표본8개였다. 잠금구간의대상접수세션을확인했다.
  정상은NOT_OBSERVED, 잠금/커밋후보류는OBSERVED였다. 관찰호출44.888ms/최대8.200ms,
  종료후queuedTasks0/samplerTerminated=true/openRequests0을확인했다.
- 이후자연실험출력경로를분리하고소스7개해시를고정했다. apiDbObservationPilot은정확히1000건/COUNT_TIME만실행한다.
  같은코드/자원/기존발송예산·pool상한으로새인프라에서OFF→ON각1회실행했다. observer연결/설정검증은동일하고주기조회만다르다.
  두task는47초/39초·각1개통과/실패·오류·스킵0/종료코드0이었다. 캠페인발송8.743/8.450초,
  혼합접수p95 16.774/16.524ms·최대22.338/17.130ms·표본38/37개였다.
- 캠페인2000+실시간175=HTTP2175건의전체대상/시도이력1회/Outbox PUBLISHED/HTTP감사/각partition offset=end/quota를대조했다.
  중복·매핑·Mock제한/오류0이었다. API배열/관찰배열의175개요청수와window순서가일치했다.
  각역할pool종료/consumer3개wrapping/activeCalls0을확인했다. 운영Java/resources와기본RECORD는변경하지않았다.
- OFF88개요청은전부DISABLED였다. ON87개중OBSERVED4개/NOT_OBSERVED83개, 혼합37개중관측2개/미관측35개였다.
  ON조회22회중18개는늦어버렸고오류0/보관4개/쿼리예산초과0이었다. 4개모두대상연결의commit구간에서COMMIT실행중이었고순간대기관계0이었다.
  전체관찰호출44.055ms/최대5.274ms, 종료후스레드/대기작업0을확인했다. 현재statement는겹친연결구간의맥락이며개별서버이벤트완전추적이아니다.
- [설계·실제수치·관찰범위·질문·공식참고](S7_API_DB_OBSERVATION.md)와원본/소스해시/[실행메타데이터](experiments/s7-api-db-2026-11-03-execution.json)를기록했다.
  짧은요청대부분은미관측이었다. 4개시점의대기0을전체요청·과거10만건의대기부재로해석하지않는다.
  각1회/공유호스트/적은표본/공통계측비용이있어ON의p95감소를오버헤드0이나성능개선으로주장하지않는다.
  다음은긴호출우선관찰의예산·커버리지검증이다. 과거10만건p95/100만건timeout 원인은계속미확정이다.
  풀/인덱스/격리수준/기본발송정책변경,10만·100만건재실행/실제공급자/유료자원/푸시는하지않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **15분6초/종료코드0**이었다.
  새39개클래스JUnit XML과콘솔에서 **312개통과/실패·오류·스킵0**을대조했다. 기존308개+새단위4개다.
  기본회귀는실제재실행했고두실행JAR task는UP-TO-DATE였다. 별도세션제어/자연OFF·ON결과와구분한다.
- 고정소스7개해시와운영Java/resources diff0을확인했다. 드라이버캐시조회는CoreSession→NativeCapabilities.threadId반환까지대조했다.
  원래100만건FAIL원본불변과새원본의비유한값/UUID/민감필드미포함,문서링크를확인했다.
  기존Git identity와원격main9cf1786을읽기전용확인했다. 사용자DB/.env/IntelliJ/volume과기본정책을유지했다.
  10만·100만건/실제공급자/유료자원/푸시는실행하지않았다.
- 최종Docker에는기존notification-lab-mysql-1만healthy로남았고임시검증컨테이너는정리됐다.

## 2026-11-03 — S7 긴 호출 우선 관찰과 조회 예산 비교

- 시작03ac275/main에서테스트전용observer에호출나이문턱0/20ms를추가했다. 생략시기존0이며기본운영설정은그대로다.
  호출별단조시계기준을새로잡고20ms미만이면DB조회전건너뛴다. 기존동일호출객체재확인/늦은표본폐기와상한은유지한다.
  youngPollsSkipped, 설정별eligibleCalls/observedEligibleCalls, 공통20ms분모longCalls/observedLongCalls, 조회시작호출나이를기록한다.
  세션부재표본을관측성공분자에넣지않고, 주기없이끝난긴호출도분모에남긴다. 물리ID/SQL/메시지는보관하지않는다.
- 선택단위17개는6초/종료코드0/실패·오류·스킵0이었다. 새2개는가짜단조시계로600개짧은호출의조회0,
  정확히20ms경계의관찰, 표본없는긴호출분모, 다음호출나이초기화와동일세션재사용중늦은결과폐기를검증한다.
- 소스7개해시를고정하고새격리인프라에서즉시0→20ms를제어군/자연실험각1회씩순차비교했다.
  제어군apiSessionProbe각11초/테스트1개PASS/종료코드0/실패·오류·스킵0, 각각접수6건/공급자0이었다.
  양쪽모두20ms이상2호출/관측2호출, 잠금표본8개였다. 조회20→18회/짧은주기skip0→3/늦은폐기0→1,
  조회합계45.004→41.272ms/최대3.775→3.662ms였다. 독립잠금관계·미커밋행비가시성과commit후보류의행가시성을확인했다.
- 자연apiDbObservationPilot각1천건/COUNT_TIME/실시간RECORD는42초/45초, 각각테스트1개PASS/종료코드0/실패·오류·스킵0이었다.
  캠페인완료10.920/8.247초, 혼합접수p95 62.485/13.639ms·최대244.988/17.195ms·표본45/36개였다.
  캠페인2000+실시간181=HTTP2181건대상/시도이력1회/Outbox PUBLISHED/감사/partition별offset=end/quota를전수대조했다.
  중복/잘못된매핑/Mock제한·오류0, API·관찰행181개요청수/window순서일치, SQL4회/획득·commit·반환1회/rollback0을확인했다.
- 즉시방식95요청중관측6개, 조회27회중늦은폐기21개였다. 20ms방식86개는모두미관측이며짧은주기20개를skip하고조회0회였다.
  자연실험의20ms이상execute/commit은양쪽0개다. 0/0을100%커버리지나대기부재로표현하지않는다.
  조건밖조회예산은아꼈으나자연긴호출커버리지개선은미검증이다. 각1회/공유호스트/순차probe/관측편향으로p95차이의인과효과를주장하지않는다.
  observer오류0/열린요청0/대기작업0/스레드종료, 역할별pool종료/activeCalls0을확인했다.
- 즉시최대접수244.988ms는AUTOCOMMIT_STATE127.318ms(3회합계)/PREPARE32.544ms(4회합계),
  SQL각11.572/2.539/0.833/0.865ms/commit18.109ms였다. 집계항목만으로어떤상태변경호출/DB·네트워크·스케줄원인인지확정하지않는다.
  다음은상태변경을메서드·트랜잭션진입/복원별로분리하는작은검증이다. 기존10만건tail/100만건timeout원인은계속미확정이다.
- [설계·판단·원본수치](S7_API_SLOW_OBSERVATION.md)와[실행메타데이터](experiments/s7-api-db-slow-2026-11-03-execution.json)를기록했다.
  운영Java/resources/기본RECORD/풀·격리수준·예산, 사용자DB/.env/IntelliJ/volume을유지했다.
  10만·100만건재실행/실제공급자/유료자원/푸시는하지않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **14분18초/종료코드0**이었다.
  새39개클래스JUnit XML과콘솔에서 **314개통과/실패·오류·스킵0**을대조했다. 기존312개+새단위2개다.
  기본회귀는재실행했고bootJar는UP-TO-DATE였다. 원격CI의실행결과가아니다.
- 고정소스7개해시/운영Java·resources diff0/기존100만건FAIL원본SHA불변/원본JSON과문서링크를확인했다.
  Git identity를유지했고원격main9cf1786을읽기전용확인했다. 푸시는하지않았다.
- 최종Docker에는기존notification-lab-mysql-1만healthy로남았고임시검증컨테이너는정리됐다.

## 2026-11-03 — S7 연결 상태 변경 메서드·복원 경계 진단

- 시작6edb1b1/main. 테스트전용AUTOCOMMIT_STATE를getAutoCommit/setAutoCommit(false)/setAutoCommit(true)로분리했다.
  기존합계·호출횟수는유지하며상세순번/메서드/관찰경계/wall millis/실패여부만보관한다.
  BEFORE_FIRST_SQL/BEFORE_COMPLETION/AFTER_COMMIT/AFTER_ROLLBACK은JDBC proxy에서관찰한순서이며서버트랜잭션시각이아니다.
  savepoint rollback을완료경계로취급하지않고기존delegate를한번만호출한다. 상세조회/재시도/관찰스레드는추가하지않는다.
- 상세최대8개/요청, 기존API순차1개/최대5000요청을유지한다. 성공접수의3개메서드·경계·합계횟수와상세합계≤바깥합계를검증한다.
  물리ID/SQL/인자전체/드라이버오류메시지를보관하지않는다. OFF는기존요청별합계계측을유지하고상세만끈다.
- Spring6.2.19/DataSourceTransactionManager와Connector/J9.7.0의버전고정공식·로컬소스를대조했다.
  진입에서auto-commit해제/완료후복원, 드라이버get의캐시상태조회와set의조건부내부SET명령을확인했다.
  기존EXECUTE4회는애플리케이션DML이며드라이버내부제어명령을포함한서버전체SQL횟수가아니다. wall time은순수서버시간이아니다.
- 선택20개는6초/종료코드0/실패·오류·스킵0이었다. 정상3메서드/rollback후복원/상태변경실패원래예외보존과본체미실행,
  상세누락·잘못된완료경계·8개상한을검증했다. 기존17개+새3개다.
- 고정소스9개에서apiConnectionProbe11초/테스트1개PASS/종료코드0/실패·오류·스킵0, 접수6건/공급자0이었다.
  진입전합성보류는SET_FALSE206.024ms/BEFORE_FIRST_SQL/행증가없음, 복원반환후보류는SET_TRUE209.287ms/AFTER_COMMIT/3개테이블행증가를확인했다.
  두조건모두관찰순간잠금대기관계0/호출자미완료였다. 합성보류로자연OS·네트워크원인을추정하지않는다.
- 공유제어도구의기존apiSessionProbe(min20)도11초/1개PASS/종료코드0/실패·오류·스킵0이었다.
  기존실제잠금/commit후보류3조건, 조회17회/잠금표본8개/오류0, 종료후열린요청0/대기작업0/스레드종료를확인했다.
- 새인프라의자연apiConnectionPilot은같은소스/1천건/COUNT_TIME/실시간RECORD에서상세OFF→ON각1회비교했다.
  각41초/39초·테스트1개PASS/종료코드0/실패·오류·스킵0, 캠페인완료8.594/8.257초였다.
  혼합접수p95 11.962/13.744ms·최대12.730/14.392ms·표본38/36개였다.
  HTTP2174건(캠페인2000+실시간174)의대상/시도이력1회/PUBLISHED/감사/partition별offset=end/quota를전수대조했다.
  중복/잘못된매핑/Mock제한·오류0, SQL4회/획득·commit·반환1회/rollback0/상태호출3회, pool종료/consumer3개/activeCalls0을확인했다.
- ON86요청/상세258개모두3메서드·경계가일치했고상세합계≤바깥합계를확인했다.
  get/setfalse/settrue최대0.239/2.765/1.585ms, 상태합계최대OFF3.506/ON3.265ms로127.318ms는미재현이다.
  ON전체최대접수86.389ms는서버41.025ms/store7.907ms/상태합계1.090ms로다른구간시간을이번계측만으로분해하지않았다.
  각1회/공유호스트/순차probe/적은표본으로p95차이를계측비용의인과효과나개선으로해석하지않는다. 과거10만건tail/100만건timeout원인은미확정이다.
- [호출흐름·공식참고·실제결과](S7_API_CONNECTION_TIMING.md), [고정소스·원본·실행메타데이터](experiments/s7-api-connection-2026-11-03-execution.json)를기록했다.
  다음은고정계측의제한된1만건반복에서긴상태호출표본을확보할수있는지판단하는단계다.
  운영Java/resources/기본정책/풀·격리수준·예산과사용자DB/.env/IntelliJ/volume을유지한다.
  10만·100만건재실행/실제공급자/유료자원/푸시는하지않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **14분14초/종료코드0**이었다.
  새39개클래스JUnit XML과콘솔에서 **317개통과/실패·오류·스킵0**을대조했다. 기존314개+새단위3개다.
  기본회귀를재실행했고bootJar는UP-TO-DATE였다. 원격CI결과가아니다.
- 고정소스9개/운영Java·resources diff0/기존100만건FAIL원본SHA불변/원본JSON·문서링크를확인했다.
  기존Git identity와원격main9cf1786을읽기전용확인했다. 푸시는하지않았다.
- 최종Docker에는기존notification-lab-mysql-1만healthy로남았고임시검증컨테이너는정리됐다.

## 2026-11-03 — S7 고정 연결 상태 계측의1만 건2회 반복

- 시작bba081f/main. Java 계측·테스트8개 소스를 그대로 두고 apiConnectionPilot의대상 입력만1000/10000 두 값으로 제한했다.
  생략 시1000을 유지한다. 상세ON/캠페인COUNT_TIME/실시간RECORD, 기존pool·동시성·Relay·예산·infra·HTTP5초 제한을 유지했다.
  실행 전에새격리인프라에서1만 건2회/순차/실패원본보존/대형부하자동확대없음으로방법을고정했다.
- 동일소스각1회 task는1분54초/1분45초, 각테스트1개PASS/종료코드0/실패·오류·스킵0이었다.
  캠페인완료65.195/61.140초, 처리량153.387/163.560건/s, 혼합접수p95 11.759/11.485ms·최대23.911/22.582ms였다.
  API전체351/333개(혼합301/283개), 상태상세1053/999개를확인했다.
- 캠페인20000+실시간684=HTTP Mock 발송20684건을전수대조했다. 대상매핑/시도이력1회/Outbox PUBLISHED/감사/
  partition별offset=end/quota를검증했고중복/잘못된매핑/Mock제한·오류0이었다. 단말도착을검증한것은아니다.
  각접수의SQL4회/획득·commit·반환1회/rollback0/상태호출3회, 세메서드·경계·상세합계≤바깥합계를대조했다.
  pool종료/consumer3개/activeCalls0, Relay2 종료/대기작업0/활성실행0을확인했다.
- 상태합계최대5.358/5.681ms였다. get/setfalse/settrue최대는0.021/4.844/1.688ms와0.046/3.933/5.167ms였다.
  상세2052개에서20ms이상0개, 이전127.318ms 상태합계도0개였다. 과거10만건p95와100만건5초timeout의원인은계속미확정이다.
  전체최대API100.550/80.075ms는BASELINE이며서버43.453/40.409ms/store8.029/8.536ms/상태상세합계1.095/1.160ms였다.
  나머지구간의원인을이번계측으로분해하지않았다. 다른메서드최대를더해한요청의지연으로표현하지않는다.
- [실행방법·실제결과·판단](S7_API_CONNECTION_10K.md), [원본·실행메타데이터](experiments/s7-api-connection-10k-2026-11-03-execution.json),
  [요청대응분석](experiments/s7-api-connection-10k-2026-11-03-analysis.json)을보존했다. 메서드분위수는nearest rank이고API분위수는기존원본을사용했다.
  두실행/공유호스트/순차probe/짧은관찰로성능개선이나계측오버헤드의인과효과를주장하지않는다. 관측실패를해결이나대기부재로표현하지않는다.
- 계획한두번으로이번반복을마친다. 다음은장시간실행의실패직전구간에대한고정메모리관찰과중단기준을먼저정하는단계다.
  운영Java/resources/기본정책/풀·격리수준·예산, 사용자DB/.env/IntelliJ/volume과기존원본을유지한다.
  10만·100만건/실제공급자/유료자원/푸시는실행하지않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **14분23초/종료코드0**이었다.
  새39개클래스JUnit XML과콘솔에서 **317개통과/실패·오류·스킵0**을대조했다.
  Java/compileTestJava는변경없음/UP-TO-DATE였으나기본회귀는실제로재실행했다. bootJar는UP-TO-DATE였다. 원격CI결과가아니다.
- 고정소스9개와이전Java8개, 기존100만건FAIL SHA, 원본·분석SHA와문서링크를확인했다.
  기존Git identity와원격main9cf1786을읽기전용확인했다. 푸시는하지않았다.
- 범위밖100000 입력의dry-run은기대대로설정단계에서2초/종료코드1로거부됐다. 발송·컨테이너는시작하지않았다.
  이는상한검증의예상거부이며실험·회귀실패와구분한다. 최종Docker에는기존notification-lab-mysql-1만healthy로남았다.

## 2026-11-03 — S7 장시간 실패 관찰·중단 기준과 고정 용량 프로토타입

- 시작392b130/main. 별도테스트용ApiFailureWindow를추가했다. 최근완료32건+진행1건/호출중첩2단계/고정Part배열/
  SQL시간4개/상태상세8개/전체probe1..150000으로제한한다. 내부보관상한이며기존harness전체메모리O(1)을주장하지않는다.
- 완료합계와진행중activePart·경과시간을분리한다. commit/rollback정상반환은관찰표시이며HTTP미관찰이면결과UNKNOWN을유지한다.
  첫중단을불변Map/List로동결하고늦은callback·202·다른중단이유가바꾸지못하게했다. 중단후새probe는거부한다.
  JDBC/HTTP/추가연결/진단SQL/새스레드를생성하지않는다. 서버실행을취소하거나timeout을미접수로간주하지않는다.
- [설계·상한·중단표·미구현범위](S7_LONG_RUN_OBSERVATION.md)를정의했다. HTTP5초/최대probe150000/drain8h/JUnit11h/task12h는변경하지않았다.
  HTTP202외응답/불완전경계/상한중단은프로토타입이처리하며, I/O·인프라·실행상한의실제장시간연결은별도미구현으로구분했다.
  메모리freeze는디스크보존이나SIGKILL/OOM후생존을보장하지않는다. 다음은작은실제HTTP/MySQL pilot의opt-in연결·즉시파일보존검증이다.
- 최초선택31개는5초/종료코드0/실패·오류·스킵0이었다. SQL원래예외/rollback증거보존1개를추가한최종선택32개도5초/동일하게통과했다.
  합성접수5000개후최근32개/evicted4968/마지막ordinal5000, 가짜단조시계의진행중COMMIT5초와완료횟수0,
  commit반환후에도HTTP결과UNKNOWN, 첫중단후늦은완료불변, 겹침/다른서버스레드/중첩상한/불완전202를검증했다.
- 실제Spring TransactionTemplate+합성JDBC의정상DML4회/commit과원래SQL예외/rollback을확인했다. 추가드라이버호출과민감문자열보관은없었다.
  실제loopback HTTP는warmup후500ms timeout/합성COMMIT마커를사용했다. 총HTTP2건(단독warmup1+실패probe1), 늦은응답이첫증거를덮지않음을확인했다.
  이fixture에는DB가없으며실제MySQL·HTTP결합실험이나장시간원인의재현으로주장하지않는다.
- [최종고정소스](experiments/s7-api-failure-window-2026-11-03-source-final.json)와[실행메타데이터](experiments/s7-api-failure-window-2026-11-03-execution.json)를기록했다.
  기존ApiRequestTiming/CampaignDeliveryPilotTest와장시간task는바꾸지않았다. 기본정책/풀·격리수준·예산/사용자DB/.env/IntelliJ/volume을유지한다.
  10만·100만건실행/실제공급자/유료자원/푸시는하지않았다. 기존timeout원인은계속미확정이다.

- 응답관찰여부보완전첫 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **14분10초/종료코드0**이었다.
  새40개클래스JUnit XML과콘솔에서 **325개통과/실패·오류·스킵0**을대조했다. 기존317개+새8개다.
  기본회귀는실제로재실행했고bootJar는UP-TO-DATE였다. 원격CI결과가아니다.
- 고정소스8개/기존100만건FAIL SHA불변/운영Java·resources diff0을확인했다.
- 최종검토에서202외응답의responseObserved=false표시를발견해status/관찰여부와서버결과UNKNOWN을분리했다.
  실제503과불완전202는응답관찰true/status를보관하며, timeout은미관찰상태를유지하고늦은응답이덮지못한다.
  수정후선택32개는6초/종료코드0/실패·오류·스킵0이었다. 수정전소스·첫전체회귀는별도보존했고최종고정소스는source-final.json이다.
- 응답관찰보완후최종build는 **14분23초/종료코드0**이었다. 새40개클래스XML/콘솔에서 **325개통과/실패·오류·스킵0**을다시대조했다.
  기본회귀를실제로재실행했고bootJar는UP-TO-DATE였다. 수정전첫전체회귀와구분하며원격CI결과가아니다.
- 기존Git identity/원격main9cf1786을읽기전용확인했다. Docker는기존notification-lab-mysql-1만healthy이며임시검증컨테이너는정리됐다. 푸시는하지않았다.

## 2026-11-03 — S7 실제 HTTP/MySQL 접수의 첫 실패 파일 보존

- 시작99ce59d/main. FailureSnapshotStore와opt-in apiFailurePersistenceProbe를추가했다. 운영코드/기존혼합pilot/장시간task는변경하지않았다.
  실제NotificationController→IdempotentSubmissionService→SubmissionService와JDBC/MySQL을사용하고Kafka/Relay/Worker/공급자발송은제외했다.
- 첫snapshot동결→같은디렉터리temp전체쓰기→FileChannel.force(true)→기존이름을바꾸지않는새hard link공개→temp정리순서다.
  256KiB쓰기상한과기록기32+1구조를유지하며첫저장후재호출은기존결과를반환한다. 실패후자동재시도나unsafe move/copy우회는없다.
  parent directory fsync는하지않아전원장애보존을보장하지않는다. 정리실패시주된결과를바꾸지않고temp가남을수있다.
- 파일저장실패는report에종류만기록하고내용·경로없는suppressed예외를붙여원래timeout객체를유지한다.
  기존파일미덮어쓰기/실패후재시도없음/동시저장자중정확히하나성공/원래예외보존을검증했다.
- 선택24개는초기7초/최종4초, 모두종료코드0/실패·오류·스킵0이었다.
  HTTP/MySQL제어는초기16초/최종15초, 각테스트1개PASS/종료코드0/실패·오류·스킵0이었다.
  첫실행후Java·heap/실제connector상한·파일관찰시각을추가했고초기·최종소스와원본은분리보존했다.
- 최종Java Amazon.com Inc.21.0.6/heap512MiB, MySQL8.4.8 2CPU/2GiB/buffer512MiB/pool4/외부관찰1,
  실제Tomcat maxThreads4/maxConnections16을확인했다. 각조건HTTP202 40건뒤제어요청1건, 총HTTP82건이다.
  일반요청5초/fixture timeout1초/gate최대10초, 공급자호출은0이다. 기존장시간HTTP5초제한을바꾼결과가아니다.
- BEFORE_COMMIT은active COMMIT/commitReturned=false/DB행40, AFTER_RESTORE는active AUTOCOMMIT_STATE/commitReturned=true/DB행82였다.
  두조건모두클라이언트결과UNKNOWN이며기록기는최근32건/진행1건/완료40/evicted8을보관했다.
  앱과pool이살아있고서버가gate에서대기중인동안첫파일68289/68282bytes를저장했다.
  gate해제후DB행41/82와세테이블일치, 늦은처리/재저장후파일SHA불변/앱종료후파일존재를확인했다.
- 최종DB접수82건/관찰HTTP202 80건/timeout2건/provider0/delivery_attempt0, Outbox82개는PENDING이었다.
  접수제어이며발송완료나단말도착의검증이아니다. 실제장시간timeout이나127ms지연의원인은계속미확정이다.
  result=PASS는주입한예상timeout의검증이며실제부하실패를PASS로바꾼것이아니다.
- [순서·상한·공식참고·실제결과](S7_FAILURE_PERSISTENCE.md)와[원본/파일명대응/실행메타데이터](experiments/s7-api-failure-persistence-2026-11-03-execution.json)를기록했다.
  다음은작은기존Kafka캠페인혼합pilot의opt-in연결과보존실패처리검증이다. 운영설정과사용자DB/.env/IntelliJ/volume을유지했다.
  10만·100만건/실제공급자/유료자원/푸시는실행하지않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 **15분3초/종료코드0**이었다.
  새41개클래스JUnit XML과콘솔에서 **329개통과/실패·오류·스킵0**을대조했다. 기존325개+새단위4개다.
  기본회귀를실제로재실행했고bootJar는UP-TO-DATE였다. 별도opt-in제어와구분하며원격CI결과가아니다.
- 고정소스8개/운영Java·resources diff0/기존100만건FAIL SHA불변을확인했다.
- 기존Git identity/원격main9cf1786을읽기전용확인했다. Docker는기존notification-lab-mysql-1만healthy로남았고임시검증컨테이너는정리됐다. 푸시는하지않았다.


## 2026-11-03: S7 1천 건 Kafka 혼합 실험의 첫 실패 보존 연결

시작 cdf21d9/main. 직전 접수 전용 제어의 ApiFailureWindow/FailureSnapshotStore를 기존 혼합 harness에 opt-in 연결했다.

- 새 `apiFailurePilot`은 캠페인1000건만 허용하고 task5분/JUnit240초/JVM512MiB다.
  HTTP5초·연결2초/순차 요청/최근32건+진행1건/파일256KiB/기존probe5000개 상한을 유지한다.
  기본 test/build와 기존 pilot은 새 제어 tag/옵션을 사용하지 않는다. 100만 건 task는 미연결이다.
- 앱과pool을 닫거나 추가 진단하기 전에 첫 오류를 동결·파일 보존하고, 중첩된 실패 처리의 재저장을 막았다.
  AssertionError도 원래 객체를 유지한다. 저장 실패는 정제된 suppressed 오류1개이며 원래 HTTP 오류를 덮지 않는다.
- 초기 컴파일 오류3개(타입 추론/예외 생성자/지역 변수 중복)를 수정한 후 관련 단위27개가7초에 통과했다.
- NONE/TIMEOUT/STORAGE_FAILURE 각1회: Gradle40/35/38초·종료코드0, 제어 검증3개 모두통과.
  NONE은 캠페인1000+실시간87=1087건 HTTP·DB·전체 참조·offset 대조를 통과했다. 중복/잘못된 참조0이다.
  두 주입 조건의 원래 harness 결과는 FAIL/HttpTimeoutException이며 성공으로 바꾸지 않았다.
  첫MIXED(51번째) 요청이5초 timeout일 때 완료50/evicted18/최근32+진행1개가 남았다.
  active AUTOCOMMIT_STATE/commitReturned=true/responseObserved=false/클라이언트결과UNKNOWN이었다.
  앱active/pool open/gate 대기 중 저장을 확인했다. TIMEOUT은68422bytes 파일과 frozen snapshot이 정리 후 byte 일치했다.
  STORAGE_FAILURE는 기존35bytes 합성 증거를 보존하고 FileAlreadyExistsException/suppressed1개를 남겼다.
  중도 실패한 두 실행은 최종 발송 정합성 완료로 집계하지 않는다.
- 새옵션을 끈 기존 `apiConnectionPilot -PdeliveryTargets=1000 -PconnectionCalls=OFF`도39초에 통과했다.
  캠페인1000+실시간88=1088건 전수 대조/중복0을 확인했다. NONE과 합쳐 정상 HTTP2175건이다.
- [순서·상한·결과·한계](S7_FAILURE_MIXED_PILOT.md), [고정 소스](experiments/s7-api-failure-mixed-2026-11-03-source.json),
  [원본 SHA·실행 메타데이터](experiments/s7-api-failure-mixed-2026-11-03-execution.json)를 보존한다.
  이는 오류 보존 제어 실험이며 성능 개선 또는 기존100만 건 timeout 원인 확정이 아니다.
  장시간 도구 연결 검토와 실제 실행은 별도다. 10만/100만·실제공급자·유료자원·푸시는 실행하지 않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`: **14분45초/종료코드0**.
  새42개 클래스의 XML과 콘솔에서 **332개통과/실패·오류·스킵0**을 대조했다. 기존329개+새단위3개다.
  기본 회귀는 재실행했고bootJar는UP-TO-DATE였다. 별도pilot4회와 원격CI 결과를 구분한다.
  고정소스10개/보존원본10개의SHA 일치, 운영Java/resources diff0, 기존100만건FAIL SHA 불변을 확인했다.
- 기존 Git identity와 원격main9cf1786을 읽기 전용 확인했다. Docker에는 기존notification-lab-mysql-1만healthy로 남았다.
  사용자DB/.env/IntelliJ/volume을 유지했고 푸시는 하지 않았다.


## 2026-11-03: S7 장시간 도구의 선택적 첫 실패 보존과 1천 건 리허설

시작67269e3/main. `campaignDeliveryMillion -PfailureObservation=ON` 연결을 추가했으며 기본OFF를 유지한다.
이번에 실제10만/100만 건 발송은 실행하지 않았다.

- LONG_RUN은 대상100만/load=true/주입NONE만 허용한다. 전체 세부계측·Relay 병렬·offset비교·다른API계측과 혼용을 거절한다.
  RECORD/기본 Relay1/publishBatchSize1/Worker3/역할별Hikari4/예산을 유지하며 실시간 앱에만 기록용 계측을 붙인다.
  기존 publishBatchSize 옵션은 유지한다. 테스트 전용이며 운영Java/resources는 변경하지 않았다.
- 기존 상한 probe150000/drain8h/JUnit11h/task12h/JVM512MiB/페이지1000/자원표본14402개를 유지한다.
  기록기는최근32+진행1/첫파일256KiB다. 다른 전체 자료구조도 남아 있어 전체 프로세스 상수 메모리를 주장하지 않는다.
- 새 REHEARSAL은 기존 장시간 기본 구성의1천 건만 허용한다. 오류 주입은 이 작은 프로필에서 검증한다.
  관련 단위35개가6초에 실패·오류·스킵0으로 통과했다. 합성 callback5000/150000회 모두 최근32개 보관,
  상한 다음open 거절/PROBE_LIMIT 동결/직렬화 크기상한을 검증했다. 실제15만 건 HTTP 발송이 아니다.
- REHEARSAL NONE/TIMEOUT/STORAGE_FAILURE 각1회가45/36/36초·종료코드0으로 제어 검증을 통과했다.
  NONE은 캠페인1000+실시간104=1104건 HTTP·DB·전체 참조·offset 대조, 중복/잘못된참조0이었다.
  두 제어의 원래 harness는 FAIL/HttpTimeoutException을 유지한다. 첫MIXED(51번째)5초 timeout에서
  완료50/evicted18/최근32+진행1, active AUTOCOMMIT_STATE/commitReturned=true/응답미관찰/클라이언트UNKNOWN이었다.
  앱active/pool open/gate 대기 중 첫 저장을 확인했다. TIMEOUT 파일68395bytes는 정리 후 동결자료와 byte 일치했다.
  STORAGE_FAILURE는 FileAlreadyExistsException/suppressed1개, 기존35bytes 보존을 확인했다.
- 실제 장시간 task의 기본OFF/명시적ON 설정을 임시Gradle검사로 읽고 각각dry-run3/2초에 확인했다.
  대상100만/RECORD/주입NONE/전체세부계측OFF/병렬Relay OFF/heap512m/fork1/JUnit11h/task12h였고 task는SKIPPED다.
  실제 실행이나 장시간 보존 능력 검증이 아니다. 기존 PILOT도39초/1086건 전수대조를 통과했다.
- [구성·실제 결과·미보장 경계](S7_LONG_RUN_WIRING.md), [고정 소스](experiments/s7-long-observation-2026-11-03-source.json),
  [원본 SHA·명령](experiments/s7-long-observation-2026-11-03-execution.json)을 보존한다.
  기존100만 건 timeout 원인은 여전히 미확정이며 성능 개선 주장도 하지 않는다.
  초기화/preload/종료 중 오류·외부 강제종료의 종료 전 파일은 보장하지 않는다. 실제 장시간 실행은 별도다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`: **14분23초/종료코드0**.
  새43개 클래스 XML과 콘솔에서 **338개통과/실패·오류·스킵0**을 대조했다. 기존332개+프로필5개+가상15만 회1조건이다.
  기본회귀를 재실행했고bootJar는UP-TO-DATE였다. 별도pilot4회/설정확인2회와 원격CI 결과를 구분한다.
  고정소스12개/보존원본13개 SHA일치, 운영Java/resources diff0/기존100만 건FAIL 원본SHA 불변을 확인했다.
- 기존 Git identity/원격main9cf1786을 읽기 전용 확인했다. Docker에는 기존notification-lab-mysql-1만healthy로 남았다.
  사용자DB/.env/IntelliJ/volume을 유지했고 실제장시간·유료자원·실제공급자·푸시는 실행하지 않았다.


## 2026-11-03: S7 최종 보고서 실패의 원래 오류 보존

시작0b47a1c/main. 앞선 단계에서 남긴 finally의 최종 report 쓰기 오류가 원래 timeout을 가리는 결함을 보완했다.
실제100만 건/10만 건 발송은 시작하지 않았다.

- 바깥 catch의 원래 실패 객체를 보관하고 마지막 진단·report 처리를 PilotFinalization으로 감쌌다.
  마지막 Exception/AssertionError는 기존 실패에 정제된 suppressed IOException1개로 더한다.
  기존 실패가 없으면 마지막 오류 자체를 전파하고 메모리 결과를FAIL로 바꾼다. 자동 재시도나PASS 변환은 없다.
- 관련 단위20개가7초에 실패·오류·스킵0으로 통과했다. 새 단위3개는 실제 파일 쓰기 실패/원래 timeout 객체 동일성,
  기존 실패 없는 보고서 오류 전파, AssertionError와 기존 suppressed 오류 보존을 검증했다.
- 1천 건 REHEARSAL의 REPORT_FAILURE는37초/종료코드0으로 제어 검증을 통과했다.
  첫MIXED(51번째)5초 timeout에서 완료50/evicted18/최근32+진행1, active AUTOCOMMIT_STATE/commit반환true/응답미관찰이었다.
  앱active/pool open/gate 대기 중 첫파일68414bytes를 저장하고 정리 후 동결 snapshot과 byte 일치를 확인했다.
  그 뒤 result.json 경로의 제어 디렉터리 때문에 실제 마지막 쓰기가FileNotFoundException으로 실패했다.
  원래 harness는FAIL/HttpTimeoutException과 suppressed1개를 유지했으며 최종 report 파일은 생성되지 않았다.
  검증기만 별도 control-observed-report.json에 메모리 결과를 복사했다. 실제 자동복구/report 재시도가 아니다.
- NONE도45초/1105건(캠페인1000+실시간105) HTTP·DB·참조·offset 전수대조를 통과했다. 중복/잘못된참조0이다.
  실패 제어의 부분 발송은 최종 성공 집계에 넣지 않는다. LONG_RUN은 새 주입도 거절하며 운영Java/resources는 변경하지 않았다.
- [변경·실제 결과·미보장 경계](S7_FINAL_REPORT_FAILURE.md), [고정 소스](experiments/s7-final-report-2026-11-03-source.json),
  [원본 SHA·실행 메타데이터](experiments/s7-final-report-2026-11-03-execution.json)를 보존한다.
  강제종료/치명적VM Error/전원 장애의 파일 보존과 실제100만 건 timeout 원인 확정은 보장하지 않는다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`: **14분19초/종료코드0**.
  새44개 클래스 XML과 콘솔에서 **341개통과/실패·오류·스킵0**을 대조했다. 기존338개+새단위3개다.
  기본회귀를 재실행했고bootJar는UP-TO-DATE였다. 별도제어2회/원격CI와 구분한다.
  고정소스10개/보존원본7개 SHA일치, 운영Java/resources diff0/기존100만 건FAIL 원본SHA 불변을 확인했다.
  사용자 선택에 따라 이번 범위는 최종 보고서 저장 실패 보완까지다. 실제 장시간 실행과 푸시는 하지 않았다.
- 기존 Git identity/원격main9cf1786을 읽기 전용 확인했다. Docker에는 기존notification-lab-mysql-1만healthy로 남았다.
  사용자DB/.env/IntelliJ/volume을 유지했다.


## 2026-11-04: S7 관찰 실험의 예산 조회 실패 분석과 유한 복구

71688a8의승인된100만건관찰실험은11월3일21:46~23:13 KST/Gradle1시간27분50초에FAIL로종료했다.
사전저장2774.790초/발송실패관찰2448.709초, Mock 캠페인190131+실시간10438건 수락이었다.
quotaUnavailable/거절각1회와캠페인Worker정지를확인했다. API10438개는완료했고최근32개는202/최대483.995ms였다.
첫파일66708bytes와최종결과를보존했다. 종료코드1/JUnit1실패/자동재실행없음이며완료로표시하지않는다.

- 작은원인대조4개를31초에재실행해통과했다. 현재UNAVAILABLE는timeout/연결/상태오류를구분하지못하며,
  Worker의원문cause도보존하지않아당시의정확한저수준원인은미확정이다.
  MySQL상한접근max730/관측OOM0/일시적인풀대기는인과관계증거가아니다. [상세분석](S7_OBSERVED_MILLION_FAILURE.md)을남겼다.
- 사용자요청에따라진단과복구를보완했다. 고정FailureReason/단계/소요시간/실효timeout/pool을첫오류에만보존한다.
  키/주소/본문/원문예외는저장하지않고원인별counter는고정label이다. 정상허가는연결반환성공후에만집계한다.
- 새옵션은기본OFF다. ON은TIMEOUT/CONNECTION/SLOT_BUSY만250/500/1000ms로최대3번pause후새허가를얻는다.
  네번째실패·상태오류·닫힌pool·미분류오류는중단한다. 허가전발송/offset처리/token환불·재사용은없다.
  예산은공유부모컨테이너의topic/partition/offset별최대6개,예약3개/스케줄러스레드1개로제한한다.
- 초기집중검증은정리용admin연결timeout으로46초에실패했다. 제어연결만15초로조정하고서비스설정은유지했다.
  후속Redis/Worker/진단41개가51초에통과했다. 공유부모로인한예산상쇄를고쳐파티션분리후Worker14개도55초에통과했다.
  일시정지복구/지속장애시유한중단/상태오류즉시중단/두record와명시적재시작의예산초기화/3Consumer3파티션을검증했다.
- 복구ON의1천건REHEARSAL은54초/1116건(캠페인1000+실시간116) 전수대조를통과했다. 중복/잘못된참조0이었다.
  양쪽실효Redis timeout250ms/연결3개를확인했다. 기본RECORD/Relay1/Worker3/완료저장1과역할별예산은유지했다.
- [복구계약·참고자료](S7_QUOTA_RECOVERY.md)와[고정소스](experiments/s7-quota-recovery-2026-11-04-source.json),
  [검증원본](experiments/s7-quota-recovery-2026-11-04-validation.json)을보존한다. 전체회귀후수정커밋에서승인된100만건을재실행한다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`: **16분34초/종료코드0**.
  새44개 클래스 XML과 콘솔에서 **347개통과/실패·오류·스킵0**을대조했다. 기존341개+새6개다.
  기본회귀를재실행하고실행JAR도생성했다. 별도1천건/집중검증과구분하며원격CI결과가아니다.
  고정소스160개SHA일치를확인했다. 수정커밋과실제재실험시각은새실행기록에남긴다.
- 재실행 전dry-run에서복구ON/관찰ON/RECORD/Relay기본1/완료저장1/최대12h를읽어확인했다.
  기존Git identity/원격main9cf1786을읽기전용확인했고기존사용자MySQL만healthy로남았다. 푸시는하지않았다.


## 2026-11-04: S7 100만 건 HTTP Mock 검증 PASS와 결과 보존

e5e5b01의승인된재실험이02:06:26~06:25:37 KST에완료됐다. Gradle4시간19분16초/종료코드0/JUnit1개PASS, 실패·오류·스킵0이다.
- 캠페인1000000+실시간54124=1054124건 HTTP Mock 요청/수락과DB·대상매핑·offset 전수대조를 통과했다. 중복/잘못된참조0이다.
- 사전저장2678.243초/발송12698.848초/캠페인78.747건·초였다. 혼합API 접수p95 36.827/p99 472.229/최대3439.614ms였다.
- RECORD/Relay1/Worker3/DB4/Redis3·250ms/완료저장1/기존역할별예산, 관찰ON·유한복구ON이었다.
  Redis조회오류0회로장시간실험중복구가발동한사례는아니다. 원래실패원인해결이나복구효과를이성공만으로확정하지않는다.
- 시작소스160개SHA/20MB원본SHA/두이전FAIL 원본불변/종료및JUnit판정을대조했다.
  [결과와한계](S7_DELIVERY_MILLION_SUCCESS.md), [작은요약](experiments/s7-delivery-million-2026-11-04-recovery-attempt-3-summary.json)을남겼다.
  첫API timeout조사항목은미완료를유지하고100만건발송검증만완료로표시했다.
- 이단계는문서와원본보존이며소스변경이없어전체회귀·장시간실험을재실행하지않았다. 기존전체347개통과와별도장시간1개PASS를구분한다.
- 문서반영후 `./gradlew --no-daemon --console=plain test`는4초/종료코드0이었다. test는UP-TO-DATE로기존347개결과를재사용했으며새회귀실행으로계산하지않는다.

## 2026-11-04: S8 캠페인 동시처리수 1·2·3 반복 비교

- `consumerScalingPilot -PcampaignConsumers=1|2|3`을 추가했다. 대상은 1만 건 고정이며, 기본 회귀에서는 실행하지 않는다.
  실행별 새 인프라/결과 디렉터리, JVM 512MiB, task 10분/JUnit 8분, probe 5000/샘플 452/페이지 1000행 상한을 유지한다.
- 초기 Consumer=1/maxActive=3은 기존 설정 검증에 걸려 27초에 실패했다. 유효한 성능 표본 0개인 그룹 1의 소스/실패를 보존했다.
  운영 검증을 바꾸지 않고 캠페인 Consumer=N/maxActive=N으로 맞췄다. 두 설정의 개별 효과를 분리하지 않는다.
- 수정한 같은 소스 160개 SHA를 고정하고 1→2→3→3→2→1 순서로 6회 실행했다. 각 JUnit 1개 PASS, 종료코드 0이었다.
  실시간 3/3, DB 4/Redis 3·250ms/HTTP 3, 토픽별 파티션 3, Relay 1/완료 저장 1/동기 RECORD와 역할별 예산은 고정했다.
- 캠페인 60000+실시간 4558=64558건의 HTTP·DB·시도 이력·전체 대상 매핑·offset 대조를 통과했다. 중복/잘못된 참조 0이었다.
  평균 캠페인 처리량은 동시처리수 1/2/3에서 47.324/67.566/94.154건/초였다. 3은 1의 약 1.99배였다.
  캠페인 lag 관측 최대는 각각 5669~5698/2226~2315/114~118로 줄었다.
- 평균 JVM CPU는 28.35/35.68/45.24%, MySQL CPU는 31.93/42.58/59.35%였다(100%=한 코어, 표본 구간 전체 역할 합계).
  DB active 관측 최대는 2/3/4로 증가했다. 양쪽 DB 대기자 관측 최대는 0이지만 순간 대기를 배제하지 않는다.
  실시간 접수 p95는 1에서 13.069~13.773ms, 3에서 15.451~17.116ms였다. 처리량과 비용/응답의 상충을 함께 기록했다.
- 양쪽 Redis 조회 오류는 모든 실행 0회였다. 복구 발동 효과를 측정한 실험이 아니다.
  공유 호스트/조건별 2회/순차 probe/서로 다른 UUID 분포이며 일반적인 최적값이나 100만 건 대비 개선율을 확정하지 않는다.
  운영 Java/resources와 기본값은 바꾸지 않았다. 최초 API timeout 원인은 계속 미확정이다.
- [설계·실제 결과·실행·한계](S8_CONSUMER_SCALING.md), [고정 소스](experiments/s8-consumer-scaling-2026-11-04-group-2-source.json),
  [6개 원본 SHA와 요약](experiments/s8-consumer-scaling-2026-11-04-group-2-summary.json)을 보존했다.
  수정 후 경계/진단 집중 테스트 14개는 6초에 통과했다. 성능 측정이 끝난 뒤 전체 build 회귀를 별도로 시작했다.
  다음 미완료 항목은 파티션 수 변경의 key mapping/순서/offset 영향 검증이며 이번에는 실행하지 않았다.

- 최종 `caffeinate -i ./gradlew --no-daemon --console=plain build`: **18분 18초/종료코드 0**.
  기본 test를 새로 실행했고 콘솔과 JUnit XML 44개 클래스에서 **349개 통과, 실패·오류·스킵 0**을 대조했다.
  bootJar는 UP-TO-DATE로 기존 산출물을 재사용했다. 별도 실험 6회와 원격 CI 결과를 구분한다.
  고정 소스 160개 SHA/운영 소스 변경 없음/기존 100만 건 실패 2개·성공 원본 불변/새 JSON 유한값·민감 필드 검사를 확인했다.
  [최종 검증](experiments/s8-consumer-scaling-2026-11-04-validation.json)과 [누적 푸시 검토 자료](PUSH_REVIEW_2026_11_04.md)를 남겼다.
  Git identity와 인증 계정을 유지했고 원격 main은 9cf1786이었다. 푸시나 원격 CI 실행은 하지 않았다.

## 2026-11-04: README 현재 구현 아키텍처와 stack-diagram 설치

- 사용자 제안에 따라 caru-ini/stack-diagram의 `1ed53e3e9525364ae5d82e0430f2bb3f7ef4c838`을 로컬 Codex 스킬로 설치했다.
  앱/Gradle 의존성에는 추가하지 않았다. 생성 템플릿, 아이콘 출처와 라이선스 notice를 문서에 보존했다.
- 기준 소스 76c4042의 접수 트랜잭션/Batch 명령/Writer/Relay/Worker/역할 라우팅을 읽고 현재 구현 그림을 만들었다.
  역할 분리·Redis quota·HTTP Mock 옵션을 켠 로컬 실험 구성임을 표시했다. 기본 단일 REALTIME/인메모리 Mock과 구분한다.
  캠페인 시작 API가 Batch를 자동 실행하지 않으며 Batch COMPLETED는 DB 인계 완료임을 명시했다.
  ACK 뒤 PUBLISHED/DB 완료 뒤 offset/Retry와 자동 소비 없는 DLQ/외부 호출의 트랜잭션 경계를 설명했다.
- README에 밝은/어두운 테마 PNG를 연결하고 [구성요소·코드 근거·실행 경계](ARCHITECTURE.md)를 추가했다.
  같은 HTML에서 Chromium으로 두 PNG(각 2400×1880)를 만들고 직접 열어 한글·로고·라벨·화살표·잘림을 확인했다.
  [원본 템플릿](architecture/notification-lab.template.html)과 폰트/로고 내장 HTML, 재생성 방법도 남겼다.
- 오프라인 Chromium 검증: 이미지 12개 정상 로드, 노드 10개와 모든 그룹/주석이 canvas 내부, 테마 버튼 정상,
  실행 중 외부 네트워크 요청 0회. 문서 로컬 링크 37개를 확인했다. [검증 기록](architecture/validation.json)을 보존했다.
- `./gradlew --no-daemon --console=plain test`: 5초/종료코드 0, 모든 task UP-TO-DATE.
  기존 349개 결과 재사용이며 새 회귀 통과로 계산하지 않는다. 운영 소스와 부하 실험 조건은 변경하지 않았다.
  S8 파티션 수 변경 검증은 다음 미완료 단계로 유지한다. 이번 문서는 로컬 검토/커밋이며 푸시는 별도다.

## 2026-11-04: S8 파티션 증가의 key·순서·offset·live 할당 계약

- 사용자 요청으로 아키텍처 커밋 c6cccc1을 확인했다. 원격 main도 c6cccc1이어서 fetch로 origin/main을 갱신했다.
  이전 76c4042 CI는 cancelled, 새 c6cccc1 CI는 확인 시점 in_progress였으며 통과로 추정하지 않았다.
- 다음 미완료 계획의 첫 단계로 KafkaPartitionExpansionTest를 추가했다. 실제 Kafka 4.0.2/클라이언트 3.9.2의
  독립 토픽/group에서 3→6 변경을 검증한다. 앱·DB·HTTP 공급자 호출·기존 사용자 토픽은 사용하지 않는다.
- 60개 합성 key의 변경 전/후 각 2건, 총 240건을 실제 ACK metadata와 소비 결과로 대조했다.
  27개 key 이동/33개 유지였고 기존 레코드는 원래 위치에 남았다. 파티션 내부 append 순서를 함께 확인했다.
- 이전 파티션을 의도적으로 pause한 같은 key의 제어군에서 2→3→1 처리 순서를 만들었다.
  이전 commit은 pause 동안 0, 완료 뒤 1이었다. 미완료 파티션을 건너뛰지 않고도 다른 파티션의 새 레코드가 먼저 처리될 수 있다.
- offset 제어군 두 개는 기존 3개 파티션 각 1건 처리/커밋을 유지한 채 새 파티션을 발견한다.
  earliest는 전체 15건 처리, latest는 신규 파티션 사전 기록 6건을 건너뛰어 9건 처리였다.
  두 경우 최종 commit [2,2,2,3,3,3]은 각 파티션의 기록 수와 일치했다. lag 0만으로 전수 처리를 증명할 수 없다.
  latest는 의도적인 위험 제어군이며 성공 발송으로 세지 않고 앱의 earliest 설정을 유지했다.
- poll 중인 Consumer 2개의 소유 개수가 [1,2]→[3,3]으로 바뀌었다. 중복 소유 0, 기존 commit 보존과 전체 9건 처리를 확인했다.
- 첫 compile은 fixture Map.of 항목 상한을 넘겨 6초에 실패했다(실행 테스트 0). 초기화 방식 수정 후 집중 테스트 5개는 22초/종료코드 0이었다.
  스레드/대기/데이터 상한과 합성 식별자 미기록을 유지하고, [고정 소스 161개와 원본 SHA](experiments/s8-partition-expansion-2026-11-04-source.json)를 보존했다.
- [실행·실제 결과·적용 판단·공식 자료](S8_PARTITION_EXPANSION.md)를 정리했다. 기본 앱 토픽/Consumer/quota/처리 정책은 그대로다.
  브로커 계약 항목만 완료로 표시하고 1만 건 HTTP Mock 경로의 파티션 3/6 반복 비교를 다음 별도 항목으로 명시했다.
  집중 검증 후 전체 build 회귀를 별도로 실행하고 있다.
- 코드 점검에서 일시 복구 budget의 고정 상한 6이 요청·Retry 각각 3개 파티션을 전제함을 확인했다.
  토픽별 6개 구성의 소비 대상은 12개이므로, 앱 확대 실험 전에 이 상한과 오류 경계의 호환성을 검증하는 항목을 계획에 추가했다.
  현재 데이터 유실을 관측한 것이 아니며 운영 cap을 자동 확대하지 않았다.
- 최종 전체 build는 **16분 39초/종료코드 0**, 기본 회귀 새 실행 **45개 클래스/354개 통과, 실패·오류·스킵 0**이었다.
  새 브로커 5개를 전체 회귀에서도 재검증했고 bootJar는 UP-TO-DATE다. 고정 소스 161개 SHA와 운영 소스 변경 없음을 확인했다.
  [최종 검증/추가 원본 SHA](experiments/s8-partition-expansion-2026-11-04-validation.json)를 남겼다.
- 별도 c6cccc1 원격 CI는 20분 6초에 실패했다. 349개 중 WorkerConcurrencyTest의 RECORD 1개가
  active HTTP=2 관찰(line 78)에서 ConditionTimeoutException이었다. 로컬 전체는 통과했지만 원격 실패는 그대로 기록한다.
  기존 fixture의 1500ms 응답 창에 의존하는 관찰을 별도 수정/검증한다. 원격 CI 성공이나 푸시를 주장하지 않는다.

## 2026-11-04: 원격 Worker 동시성 fixture의 시간 창 의존성 보완

- c6cccc1의 원격 CI 실패는 기존 WorkerConcurrencyTest RECORD 조건의 active HTTP=2 관찰 timeout 1개였다(349개 중 1개, 20분 6초).
  원격 상세 active 시계열은 없어 정확한 스케줄링 원인은 미확정이며, 1500ms 응답 중첩에 의존한 fixture 구조를 확인했다.
- 문제 조건에만 test-only primary PushProvider를 명시 등록해 실제 Worker/DB 선점 후 HTTP 위임 전에 작업을 유지했다.
  첫 작업을 1700ms 동안 유지하고 provider 동시성 2/queue 1, 대기·후속 작업 미선점과 offset 0을 확인한 뒤 finally로 해제한다.
  실제 HTTP 네 호출/DB 완료/offset [2,1,1]/queue 0을 검증한다. gate는 20초 상한이며 추가 스레드/대기열이 없다.
- 정확히 두 작업의 provider 진입을 검증하고 실제 HTTP peak는 1~2로 확인한다. 실제 HTTP active=2의 순간 관찰을 그대로 보장한다고 표현하지 않는다.
  운영 timeout/한도/처리 코드는 바꾸지 않았다. 다른 fixture와 S8 실험 조건도 유지한다.
- 집중 WorkerConcurrencyTest 11개가 1분 1초/종료코드 0에 통과했다. RECORD/COUNT_TIME 두 기록의 1700ms 제어를 확인했다.
  [분석·변경 계약](CI_WORKER_CONCURRENCY.md), [원격 실패·집중 결과·고정 소스 161개](experiments/ci-worker-overlap-2026-11-04-source.json)를 보존했다.
  실제 변경 후 전체 build를 새로 실행 중이며 원격 CI 성공으로 대체하지 않는다.
- 최종 전체 build는 **17분 45초/종료코드 0**이었다. 기본 test를 새로 실행했고
  콘솔/JUnit XML 45개 클래스에서 **354개 통과, 실패·오류·스킵 0**을 대조했다.
  Worker 11개와 RECORD/COUNT_TIME의 gate 기록 2개도 전체 회귀에서 확인했다. bootJar는 UP-TO-DATE다.
  고정 소스 161개 SHA 불변과 운영 소스 diff 0을 확인했다. [최종 로컬 검증](experiments/ci-worker-overlap-2026-11-04-validation.json)을 남겼다.
  원격의 이전 실패를 수정 후 CI 성공으로 바꾸어 기록하지 않는다. 다음 푸시 후 새 CI 결과를 별도로 확인해야 한다.

## 2026-11-04: S8 토픽별 파티션 6개의 앱 복구 예산과 오류 경계

- 이전 고정 이력 용량 6을 실제 요청·Retry 6+6 구성에서 검증했다. 수정 전 34초 비교는 기본 6 안전 중단 PASS,
  요구한 용량 12 경로 FAIL이었다. 일곱 번째 파티션에서 추가 발송/offset 없이 중단함을 확인했다.
  [수정 전 결과](experiments/s8-partition-recovery-2026-11-04-before.json)를 보존했다.
- handler에 `app.rate-limit.transient-recovery-max-records`를 추가했다. 기본 6/허용 1~12이며 metadata로 자동 확대하지 않는다.
  같은 record의 pause 최대 3회(250/500/1000ms), scheduler 1개/예약 3개와 기존 기본 복구 OFF를 유지한다.
  고정 capacity gauge와 capacity 소진 counter를 추가해 record 횟수 소진과 구분한다. ID/key를 label에 넣지 않는다.
- 실제 Worker/DB/Redis/HTTP에서 Consumer/활성 상한 3/3, RECORD·동기 commit을 확인했다.
  명시적 12에서 요청 6+정상 Retry 이벤트 6개를 일시 오류 후 처리했다. 이력 12개, 용량/횟수 소진 0이었다.
  HTTP 500을 의도적으로 반환하고 테스트용 attempt 상한 2로 최종 실패·DLQ Outbox까지 검증했으므로 공급자 수락은 0이다.
- 13번째 파티션 제어군은 12개 처리 뒤 중단했고 막힌 Retry의 기존 attempt=1을 유지했다. 명시적 재시작 뒤 attempt=2, HTTP/offset 합 13으로 이어졌다.
  기본 용량 6의 중단·재시작, 6+6에서 지속 장애의 3회 제한과 상태 오류 즉시 중단도 검증했다.
  Relay OFF의 수동 Kafka 발행이므로 Outbox PUBLISHED/DLQ ACK를 완료했다고 표현하지 않는다.
- 첫 compile은 테스트 Admin 호출의 checked exception 누락으로 6초에 실패했다(실행 테스트 0).
  초기 PAUSE ALL fixture는 제어 UNPAUSE가 9670/9768ms 지연되어 지속 장애로 중단됐다. 두 번의 2개 실패(각 1분16초)는 용량 결과로 쓰지 않는다.
  [fixture 실패](experiments/s8-partition-recovery-2026-11-04-fixture-failure.json)를 보존하고 공식 Redis 문서를 확인해 PAUSE WRITE/명시적 해제로 수정했다.
  수정 전 비교의 해제 관측은 0~11ms였다. 그 뒤 구현 보완 후 집중 7개가 **1분8초/종료코드 0/실패·오류·스킵 0**에 통과했다.
- [계약·결과·범위·공식 참고](S8_PARTITION_RECOVERY.md), [고정 소스 162개와 원본 SHA](experiments/s8-partition-recovery-2026-11-04-source.json)를 기록했다.
  기존 사용자 토픽/DB와 앱의 기본 토픽 선언 3, Consumer/HTTP/quota는 유지한다. 전체 build는 집중 검증 뒤 별도로 실행 중이다.
  다음은 복구 용량 12를 양쪽에 고정한 1만 건 HTTP Mock 파티션 3/6 반복 비교다.
- 최종 전체 build는 **18분 14초/종료코드 0**, 기본 test 새 실행 **46개 클래스/361개 통과, 실패·오류·스킵 0**이었다.
  기존 354개+새 7개이며 다섯 앱 통합 시나리오도 다시 통과했다. 알림 앱 bootJar를 새로 생성했다.
  고정 소스 162개 SHA 불변, 집중/회귀 원본 SHA, JSON 민감 필드·비유한값 검사와 문서 링크를 확인했다.
  [최종 로컬 검증](experiments/s8-partition-recovery-2026-11-04-validation.json)을 보존한다.
  기존 사용자 MySQL은 healthy로 유지됐다. 이번 변경은 로컬 커밋 대상이며 새 원격 CI 통과나 푸시를 주장하지 않는다.

## 2026-11-04: S8 고정 Consumer에서 캠페인 파티션 3/6 반복 비교

- 테스트 전용 `partitionScalingPilot -PcampaignPartitions=3|6`을 추가했다. 새 격리 브로커에 두 역할의 요청·Retry·DLQ 6개 토픽을
  어떤 앱보다 먼저 만들고 초기 end=0을 확인한다. 실시간/양쪽 DLQ는 3, 캠페인 요청·Retry만 N으로 변경한다.
  운영 토픽 선언/Java/resources는 변경하지 않는다. 실제 metadata·Consumer 할당 [2,2,2]/[4,4,4]를 대조한다.
- 양쪽 Consumer/Worker 활성 상한 3, DB4/Redis3·250ms/HTTP3, 복구 ON·이력 용량12, RECORD 동기 commit,
  Relay1/완료저장1건, 전체1000/s·캠페인200/s를 고정했다. Mock은 SUCCESS·1ms, 실행마다 새 인프라와 캠페인1만 건이다.
  단일 JVM의 역할별 context/공유 호스트로 다중 서버 성능을 검증한 것이 아니다.
- 경계/진단 집중 16개가 **10초/종료코드0**에 통과했다. 파티션12 옵션은 dry-run에서 실행 전 거절됐다.
  [고정 소스162개·순서·설정](experiments/s8-partition-scaling-2026-11-04-group-1-source.json)을 보존하고 3→6→6→3 순서로 실행했다.
- 네 번 모두 PASS다. 캠페인40000+실시간2938=HTTP42938건의 수락·DB 완료/시도·대상 매핑·전체 committed=end를 대조했고,
  관측 중복/잘못된 참조0, Retry/DLQ0이었다. Redis quota 오류6종도 두 역할·모든 실행0이므로 복구 효과의 비교는 아니다.
- 실행 순서의 처리량은 **65.509 / 69.712 / 67.071 / 45.989건/초**, 혼합 APIp95는 **37.564 / 28.868 / 31.747 / 84.348ms**였다.
  평균 처리량은 3개55.749건/초, 6개68.392건/초(+22.68%)지만 동일3개 조건의 큰 변동과 마지막 사전 저장 증가를 함께 기록한다.
  마지막에는 DB 관련 단계와 ACK 평균도 함께 길어졌고 Mock 공급자 평균은2.032→2.157ms였다. 특정 SQL/lock/호스트 원인은 확정하지 않는다.
- [실제 결과·자원·분포·해석 한계](S8_PARTITION_SCALING.md), [원본4개 SHA와 요약](experiments/s8-partition-scaling-2026-11-04-group-1-summary.json)을 기록했다.
  느린 실행을 제외하지 않았으며 통계적/인과적 개선율이나 운영 최적값을 확정하지 않는다. 기본 파티션3은 유지한다.
  다음 항목은 producer batching/압축의 적용 경계와 비교 설계다.
- 측정 그룹 종료 뒤 전체 build를 별도로 실행했다. **20분6초/종료코드0**, 기본 test 새 실행 **46개 클래스/363개 통과,
  실패·오류·스킵0**이었다. 이전361개+경계2개이며 WorkerConcurrencyTest 11개도 다시 통과했다.
  bootJar는 UP-TO-DATE다. 고정 소스162개 불변·운영 소스 diff0과 원본4개/새 JUnit XML의 SHA를 확인했다.
  [최종 로컬 검증](experiments/s8-partition-scaling-2026-11-04-group-1-validation.json)을 보존한다.
  기존 사용자 MySQL은 healthy였으며 원격 main은c6cccc1/이전CI는실패 상태였다. 이번 작업은 로컬 커밋이며 푸시/새 원격CI 통과를 주장하지 않는다.

## 2026-11-04: 승인된 4개 커밋 푸시와 새 CI 의존성 해석 보완

- 사용자 승인 후 0a7d6be/9a4ceec/9445fbd/790a02b를 main에 정상 fast-forward 푸시했다.
  원격 HEAD 790a02b를 확인했고 브랜치/force push/병합/이력 재작성은 없었다. 기존 Git 작성자도 유지했다.
- 이전 c6cccc1 CI의 WorkerConcurrencyTest 실패 보완은9a4ceec에 포함돼 있다. 로컬 해당11개/전체363개는 통과했지만
  새 [790a02b CI](https://github.com/tiemo0708/Notification-Lab/actions/runs/41780973224)는 테스트에 도달하지 못했다.
  build12초/실행테스트0개이며 Plugin Portal에서 Boot 하위 의존성2개/commons-compress/spring-core의 POM을 찾지 못했다.
  이전 동시성 실패의 재발이나 원격 수정 성공으로 세지 않는다.
- 플러그인용 `settings.gradle`에 Central 우선/Portal 후속 저장소를 명시했다. 버전/운영 소스/CI 명령은 변경하지 않는다.
  이후 로컬 HEAD 조회는 두 경로 모두200이었으므로 원격 실패 당시 upstream 원인은 미확정이다.
- 별도 빈 Gradle user home의 buildEnvironment가14초/종료코드0이었다. 문제4개 모듈의 Central 직접 다운로드를 확인했다.
  같은 새 환경의 compileTestJava/bootJar --rerun-tasks도28초/종료코드0/7개 task 실제 실행이었다.
  [분석·범위·공식 자료](CI_PLUGIN_RESOLUTION.md)와 [실패 단계·정확한 좌표·로그 SHA](experiments/ci-plugin-resolution-2026-11-04.json)를 보존한다.
  producer 사전 실험 뒤 작업 트리의 전체 build를 별도로 실행했다. **19분59초/종료코드0**, 기본 test 새 실행
  **46개 클래스/363개 통과, 실패·오류·스킵0**이었다. WorkerConcurrencyTest 11개도 모두 통과했고 bootJar는 UP-TO-DATE다.
  추가 보완 커밋의 원격 CI는 미실행이며 기존 실패 실행을 성공으로 바꾸어 기록하지 않는다.

## 2026-11-04: S8 producer 단건 ACK·제출 창·LZ4 사전 비교

- 현재 Relay가 단건 send의 ACK를 기다린 뒤 다음 건을 제출함을 확인했다. 기존 publish-batch-size는 ACK 후 DB 완료 저장 묶음이며
  producer record batch와 구분한다. 운영 Java/resources/producer 기본값/토픽/Worker/quota는 변경하지 않는다.
- 별도 `producerBatchingPilot`에 단건/linger0/none(A), 단건/linger5/none(B), 제출창10/linger5/none(C),
  제출창10/linger5/LZ4(D)를 추가해 A→B→C→D→D→C→B→A로 실행했다. 인접 조건은 한 요인만 바뀐다.
  client3.9.2/broker4.0.2, 파티션3/복제1, acks=all/idempotence/max.in.flight1, 버퍼1MiB/배치16384를 고정했다.
  heap512MiB/JUnit180초/task4분, future1~10개/공통ACK12초/검증poll100개/고정 배열1650개로 제한했다.
- 첫 실행34초는 새 토픽의 리더 준비 재시도에서 record-send-total1501을 고유1500으로 단정해 실패했다.
  준비150건을 추가한 두 번째35초도 준비 전송 counter157을 고유150으로 단정해 실패했다.
  [원본과 당시 소스](S8_PRODUCER_BATCHING.md)를 모두 보존하고 Kafka3.9.2 Sender에서 재전송 포함 계측을 확인했다.
  준비/본 측정 counter 차이를 분리하고 고유 개수는 ACK·실제 내용/순서/offset으로 검증하도록 보완했다.
- 보완 후 **55초/종료코드0/opt-in 테스트1개 통과**였다. 조건8회에서 **13200건(준비1200+본 측정12000)**을 전수 대조했다.
  각 실행의 실제 committed=end는[550,550,550]이며 본 측정 retry/error0이었다. 준비 retry0/1/0/0/3/3/1/0도 기록했다.
- A/B/C/D 평균은1249.438/122.879/1263.513/1208.564건/초였다. 이 값은 Kafka 전송~마지막ACK 경계이며 알림 완료 처리량이 아니다.
  단건에서 linger5는 대기만 늘었고 C가 원래 A보다 일관되게 빠르지는 않았다.
  C→D의 본 측정 outgoing byte counter는548300→176020(-67.90%)이지만 평균 처리량은 낮고 클라이언트 CPU 평균은 높았다.
  평균 metric은 준비 구간도 포함하고 outgoing bytes는 프로토콜 트래픽도 포함한다. CPU 범위는 겹치며 각2회의 효과를 일반화하지 않는다.
- [프로토콜·실패 보존·실제 결과·측정 한계·공식 참고](S8_PRODUCER_BATCHING.md),
  [소스163개](experiments/s8-producer-batching-2026-11-04-source.json), [성공 원본](experiments/s8-producer-batching-2026-11-04-result.json),
  [요약](experiments/s8-producer-batching-2026-11-04-summary.json)을 남겼다. DB/Outbox/Worker/HTTP 호출은0이다.
  앱 경로의 producer 비교는 미완료이며 다음은 기존 순차ACK/linger0의 실제 HTTP 경로 none/LZ4 비교를 검토한다.
  앱 동시 제출은 부분실패·중단·lease fencing 등 오류 경계를 먼저 검증한 뒤 결정한다.
- 실험 종료 뒤 전체 build **19분59초/종료코드0**, 새 기본 회귀 **46개 클래스/363개 통과, 실패·오류·스킵0**이었다.
  WorkerConcurrencyTest11개도 통과했고 bootJar는 UP-TO-DATE다. opt-in 실험은 기본 build에서 제외됐다.
  소스163개 불변·운영 소스 diff0·JSON 민감 필드/비유한값·링크/원본·JUnit SHA를 대조하고 [최종 검증](experiments/s8-producer-batching-2026-11-04-validation.json)을 보존했다.
  기존 사용자 MySQL은 healthy로 유지됐다. 새 CI 저장소 보완과 이 실험은 로컬 커밋이며 추가 푸시/원격CI 성공을 주장하지 않는다.

## 2026-11-05: S8 순차 ACK의 실제 HTTP Mock 경로 none/LZ4 비교

- 시작 시 원격 main=d0685b6과 [해당 CI 성공](https://github.com/tiemo0708/Notification-Lab/actions/runs/41791853619)을 확인했다.
  이전 요청으로 두 보완 커밋도 푸시된 상태이며 원격 기본363개/Worker 동시성11개 통과가 확인됐다. 이번 변경의 새 CI 결과와 구분한다.
- 별도 `compressionDeliveryPilot -PcampaignCompression=none|lz4`를 추가했다. 캠페인 압축만 바꾸고 실시간none, 순차ACK/linger0,
  batch.size16384/acks=all/idempotence/max.in.flight1, Relay1/완료저장1건, Consumer/활성3/3·queue0을 고정했다.
  요청/Retry/DLQ각3·broker compression=producer와 실제 ProducerFactory11개 설정을 읽어 검증했다. 운영 Java/resources는 변경하지 않는다.
- 대상1만/none·lz4만 허용하고 다른 비교 모드와 혼용을 거절한다. heap512MiB/task10분/JUnit8분,
  probe5000/샘플452/검증 페이지1000행 상한을 유지한다. DB4/Redis3·250ms/HTTP3, 복구ON·용량12, quota1000/s·캠페인200/s는 양쪽 동일하다.
- 경계/진단/관측 집중 **21개가6초/종료코드0/실패·오류·스킵0**이었다. gzip --dry-run은 실행 전 거절됐다.
  타입이 다른 Boot 설정, 안전 설정 변경 거절, metric whitelist/비유한 counter/누락/시간 창 평균null을 검증했다.
- [고정 소스165개](experiments/s8-compression-delivery-2026-11-05-group-1-source.json)로 none→lz4→lz4→none을 실행했고4회 모두PASS였다.
  캠페인40000+실시간2352=HTTP42352건의 수락/DB 완료·시도/대상 매핑/전체committed=end를 전수 대조했다.
  관측 중복·잘못된 참조0, Retry/DLQ0, 양쪽 producer 재시도/오류와 Redis quota 오류6종도0이었다.
- 실행 순서의 처리량은70.064/71.878/78.062/109.973건/초, 혼합 APIp95는28.477/31.133/55.880/11.144ms였다.
  평균 처리량은 none90.019건/초, LZ4 74.970건/초(-16.72%)지만 동일none과 발송 전 저장/여러 DB·ACK 단계의 변동도 컸다.
  빠른/느린 실행을 제외하지 않았고 압축의 인과적 처리량 저하나 지연 효과로 확정하지 않는다.
- 캠페인 producer outgoing counter 평균은3800313→3618446바이트(-4.79%)였다. 시간 창 records/request는모두1.0,
  compression-rate는none1.0/lz4약0.9188이었다. 전체 시스템 네트워크/과금량이나 전체10000건의 평균으로 해석하지 않는다.
  앞선67.90% 결과와는 묶음·payload·경로가 달라 직접 비교하지 않는다.
- [프로토콜·실제 결과·단계별 관측·해석 한계](S8_COMPRESSION_DELIVERY.md)와 [원본4개 SHA·요약](experiments/s8-compression-delivery-2026-11-05-group-1-summary.json)을 보존했다.
  개선 근거가 부족해 운영 기본none/순차ACK/linger0을 유지한다. 다음은 유한 제출 창의 오류 경계이며 실제 batching 비교는 그 뒤 별도 단계다.
  측정이 모두 끝난 뒤 전체 build를 별도로 실행했다. **17분26초/종료코드0**, 새 기본 회귀
  **47개 클래스/368개 통과, 실패·오류·스킵0**이었다. 기존363개+경계2개/관측3개이고 WorkerConcurrencyTest11개도 모두 통과했다.
  bootJar는 UP-TO-DATE이며 opt-in 비교는 기본 build에서 제외됐다. 원본4개와 새 JUnit XML의 SHA,
  소스165개 불변·운영 소스 diff0·JSON 민감 필드/비유한값/링크를 대조하고 [최종 검증](experiments/s8-compression-delivery-2026-11-05-group-1-validation.json)을 남겼다.
  기존 사용자 MySQL은 healthy로 유지됐다. 새 변경은 로컬 커밋이며 추가 푸시/새 원격 CI 통과를 주장하지 않는다.

## 2026-11-05: S8 Relay 유한 제출 창의 ACK·실패·복구 경계

- 시작 main=b352571/작업 트리 clean이었다. S8의 다음 미완료 항목인 유한 제출 창 오류 경계를 진행했다.
  선택 설정 `app.async.relay.submission-window-size`를 추가했다. 기본1/허용1~10이고 완료 DB 저장 묶음과 분리한다.
  기본 순차 ACK·producer linger0/none/max.in.flight1, 토픽·Worker·quota·기존 사용자 인프라는 유지한다.
- 선택 창은 최대N개 future를 제출한 뒤 공통12초 예산으로 drain한다. 추가 executor/무한 queue/DB 콜백 쓰기는 없다.
  ACK 확인 전 PUBLISHED 금지, 부분 실패 뒤 같은 호출의 새 창 금지, 한 호출 최대50건과 token fencing을 유지한다.
  timeout/interrupt는 전송 취소로 간주하지 않고 lease를 보존한다. DB/send의 이미 진행 중인 동기 호출까지12초로 강제 종료하는 것은 아니다.
- 설정 생성자 호환성 변경 후 첫 집중11개 실행은27초에9개가 기동 단계에서 실패했다. 암묵적 record constructor binding이 선택되지 않은 문제였다.
  canonical `@ConstructorBinding`을 명시하고 실제 기본1/1·완료1/제출10·잘못된0/11 기동 거절을 검증했다.
  [첫 실패 목록·당시 소스/로그/XML SHA](experiments/s8-relay-window-2026-11-05-binding-failure.json)를 보존했다.
- 11개32초 및 상한/claim 실패를 추가한13개31초 통과 뒤 전체 회귀를 시작했다. 코드 검토에서 timeout 뒤 주기가 바뀌어도
  이전 미완료 전송을 보존해야 함을 확인해208개PASS/실패0을 관측한 시점에 그 회귀를 의도적으로 중단했다.
  [중단 경위](experiments/s8-relay-window-2026-11-05-interrupted-build.json)와 [보강 전 집중 소스](experiments/s8-relay-window-2026-11-05-focused-before-unresolved-guard.json)를 보존한다.
  중단한 전체 실행을 성공으로 기록하지 않는다.
- 최종 구현은 미완료 future를 최대 한 창만 다음 주기에도 보관하고 해소 전 새 선점/제출을 차단한다.
  늦은 완료 관찰은 참조 해제만 하며 DB를 갱신하지 않는다. 겹친 수동/예약 실행도 대기열 없이 반환한다.
  timeout·interrupt 후 재진입 차단과 늦은 완료 뒤 미선점 작업의 재개를 보강했고 **집중13개가31초/종료코드0/실패·오류·스킵0**이었다.
- 실제 MySQL의 합성 future 오류9건에서 ACK 전 상태·역순/부분 실패·동기 send/claim 예외·공통 deadline·종료·interrupt·lease fencing·50건 상한을 확인했다.
  실제 Kafka1건은 ACK 후 DB 완료 저장 오류를 주입했다. lease 만료 제어/새 Relay 뒤 기록3→6개, DB 완료3개/attempt2,
  Worker Mock 공급자 수락3개·시도3개·committed offset 합6을 대조했다. 합성 ACK와 실제 Kafka 수락을 구분한다.
- [계약·실제 결과·한계·공식 참고](S8_RELAY_WINDOW.md), [최종 집중 결과·소스165개 SHA](experiments/s8-relay-window-2026-11-05-focused.json)를 남겼다.
  실제 HTTP 성능 비교·제출 중 강제 프로세스 종료·대형 부하·클라우드/LB 배포는 실행하지 않았다.
  S9에는 S8 이후 로컬 프록시/API2·Worker2 검증과 필요 시 별도 머신 대조 순서를 구체화했다. 유료 자원을 만들지 않았다.
  집중 검증 뒤 전체 build를 별도로 시작했다. 중단·보강 후의 최종 결과는 아래에 구분한다.
- 이후331개PASS/실패0을 관측한 회귀에서 설정 바인딩 helper의 `@Configuration`이 다른 앱 탐색에 섞일 수 있는 점을 분리했다.
  회귀를 중단하고 helper의 stereotype을 제거했다. runner의 명시적 import는 유지하고 앱 통합 테스트에서 helper 부재를 확인한다.
  [중단 경위](experiments/s8-relay-window-2026-11-05-fixture-isolation-interrupted-build.json)와 [분리 전 집중 소스](experiments/s8-relay-window-2026-11-05-focused-before-fixture-isolation.json)를 보존한다.
  운영 소스는 같고 설정/앱 테스트만 보강했다. 분리 후 최종 집중13개도 **32초/종료코드0/실패·오류·스킵0**에 통과했으며 최종 전체 build를 새로 실행했다.
- 최종 전체 build는 **16분30초/종료코드0**, 기본 test 새 실행 **47개 클래스/379개 통과, 실패·오류·스킵0**이었다.
  기존368개+설정1개/Relay10개이며 WorkerConcurrencyTest11개도 다시 통과했다. 최종 집중의 소스165개 SHA가 같음을 대조했다.
  알림/HTTP Mock0.3.0 실행 JAR task는 UP-TO-DATE이며 SHA를 남겼다. 기존0.2.0 산출물은 보존하고 검증 대상에서 구분했다.
  [최종 검증·JUnit/소스/JAR SHA](experiments/s8-relay-window-2026-11-05-validation.json)를 보존한다.
  다음은 실제 HTTP 경로의 제출창1/10 비교다. 기본1은 유지하며 성능 개선·새 원격 CI·푸시·서버 배포를 주장하지 않는다.

## 2026-11-06: S8 실제 HTTP Mock 경로의 제출 창1/10 반복 비교

- 시작 main=a61a1ee/작업 트리 clean이었다. `relayWindowDeliveryPilot -PcampaignWindow=1|10`을 추가했다.
  캠페인 제출 창만 바꾸고 실시간1·완료 저장1·linger0/none·acks/idempotence/max.in.flight1·Consumer/활성3/3·queue0을 고정했다.
  DB4/Redis3·250ms/HTTP3, 복구ON·용량12, quota1000/s·캠페인200/s, 요청/Retry/DLQ각3과 새 인프라도 동일하다.
  운영 Java/resources는 변경하지 않는다.
- 1만 건/창1·10만 허용하며 다른 비교 모드와 혼용을 거절한다. heap512MiB/task10분/JUnit8분,
  probe5000/자원 표본452/검증 페이지1000행 상한을 유지한다. 실제 RelayProperties·ProducerFactory11개 설정·Topic/Consumer를 읽어 대조한다.
  Worker/offset 완료와 Relay의 마지막 ACK→PUBLISHED가 다를 수 있어 양쪽 성공 counter와 ACK 관측까지 맞춘 뒤 최종 전수 대조를 시작한다.
  publish failure·unconfirmed ACK가 있으면 정상 비교로 통과시키지 않는다. ACK timer의 의미 차이도 역할별 v2로 기록한다.
- 초기 두 compileTestJava는 기존 API 사용 오류로 실패했다. SimpleMeterRegistry의 명시적 finally close와 전용 counter 조회로 보완했다.
  실행 테스트0개/HTTP 실험0회이며 [컴파일 실패·당시 소스·로그 SHA](experiments/s8-relay-window-delivery-2026-11-06-compile-failure.json)를 보존했다.
  보완 후 경계·진단·Producer/Relay 관측 집중 **26개가6초/종료코드0/실패·오류·스킵0**이었다. 창11 dry-run은 실행 전 거절됐다.
- [고정 소스167개·프로토콜·실행 순서](experiments/s8-relay-window-delivery-2026-11-06-group-1-source.json)로1→10→10→1을 실행했다.
  4회 모두PASS였고 캠페인 알림40000+실시간2217=HTTP42217건의 수락/DB·시도/매핑/전체 offset과 ACK·PUBLISHED를 대조했다.
  관측 중복·잘못된 참조0, Retry/DLQ0, 양쪽 producer retry/error와 Relay failure/unconfirmed ACK·Redis quota 오류6종도0이었다.
- 실행 순서 처리량은 **80.757 / 94.700 / 87.522 / 92.610건/초**, 혼합 APIp95는 **20.579 / 16.189 / 19.332 / 14.222ms**였다.
  주 비교는 각 조건20000건/두 발송 시간 합으로 **86.279→90.969건/초(+5.44% 관측)**다. 개별 처리량 산술평균86.684/91.111과 구분한다.
  동일 제출1의 첫/마지막 차이14.68%와 조건별 범위 겹침을 남기며, 인과적 성능 효과·지연 개선·운영 최적값을 확정하지 않는다.
- 제출10의 producer records/request 시간 창 평균은1.000828/1.001093이었다. 평균 outgoing counter는3800290→3797860바이트(-0.064%)로,
  큰 묶음 전송이나 시스템 전체 네트워크 절감을 주장하지 않는다. 타이머는 호출/관찰 경계가 달라 ACK 평균의 직접 개선율을 계산하지 않는다.
  개별 API·생성→DB 완료 percentile과 CPU/lag/pool·단계 시간을 함께 기록했다. p95/p99를 합치거나 평균해 전체값으로 쓰지 않는다.
- [실제 결과·선택 판단·측정 한계](S8_RELAY_WINDOW_DELIVERY.md), [원본4개 SHA·합산/산술평균·검산 요약](experiments/s8-relay-window-delivery-2026-11-06-group-1-summary.json),
  실행 순서별 정적 그래프를 보존했다. 원본 distinct 캠페인 수/발송 초를 Decimal로 재계산하고 config·HTTP/매핑·9개 offset 행과 source SHA를 대조했다.
  그래프는 Markdown용 PNG로 생성해 표시 값·0 시작 축·한글 라벨을 실제 이미지에서 확인했다.
  기본 제출1/완료 저장1/linger0/none을 유지한다. 외부 I/O 주병목 근거가 부족해 가상 스레드는 조건부 후보로 남긴다.
  측정 그룹 종료 후 고정 소스의 전체 build를 별도로 실행했다. 새 푸시/원격 CI·클라우드/LB 배포는 미실행이다.
- 최종 전체 build는 **16분23초/종료코드0**, 기본 test 새 실행 **48개 클래스/384개 통과, 실패·오류·스킵0**이었다.
  기존379개+경계2개/Relay 관측3개이며 WorkerConcurrencyTest11개도 다시 통과했다. 별도4회 측정은 기본384개에 포함되지 않는다.
  소스167개와 빌드 설정이 고정 스냅샷과 같고 운영 Java/resources diff0임을 대조했다. 알림/HTTP Mock JAR task는 UP-TO-DATE다.
  [최종 로컬 검증·JUnit/원본/소스/JAR/그림 SHA](experiments/s8-relay-window-delivery-2026-11-06-group-1-validation.json)를 보존한다.
  다음은 미완료 offset 보존 추가 검증과 Grafana/환경별 반복 측정이다. 가상 스레드 비교는 외부 I/O 주병목 근거가 확보될 때 진행한다.

## 2026-11-06: S8 파티션 간 완료 순서와 미완료 offset 보존

- 시작 main=925f184/작업 트리 clean이었다. 현재 Worker는 Consumer 스레드에서 동기 처리하며 파티션 내부 비동기 ACK를 도입하지 않았다.
  S8의 다음 미완료 항목을 파티션 간 완료 순서 역전으로 구체화하고 WorkerConcurrencyTest에 두 시나리오×두 offset 모드=4개를 추가했다.
- 실제 MySQL8.4.8/Kafka4.0.2/HTTP Mock, Consumer3/활성2/queue0/max.poll.records1을 고정했다.
  테스트 전용 RECORD/COUNT_TIME10건·100ms, poll500ms/sync commit/auto commit OFF/async ACK OFF를 실제 factory에서 대조한다.
  Relay는 끄고 API가 만든 네 합성 작업을 요청 파티션[0,0,1,1]로 직접 발행했다. Outbox PUBLISHED나 Relay 성능 검증은 아니다.
- 첫 파티션0 작업을 HTTP 호출 전 latch로 유지한 동안 파티션1의 두 작업은 DB 완료/committed2였다.
  1200ms 연속으로 파티션0 PROCESSING·시도1, 다음 작업 QUEUED·시도0/HTTP2회를 대조했다.
  실제 저장 offset은 파티션0/2에 없었으며 원본은 null/commitPresent=false로 보존한다. 논리적0을 실제 커밋0으로 오인하지 않는다.
- 정상 해제는 네 작업/HTTP4회/최종offset[2,2,없음]이었다. 완료 실패는 첫 작업의 성공 UPDATE만 MySQL trigger로 거절한다.
  HTTP3회 수락 뒤 DB 완료가 롤백되고 Consumer 중단·그룹 멤버0/활성0/대기0, 파티션0 미커밋과 파티션1 committed2를 확인했다.
  trigger 제거/기존 앱 종료 뒤 DB SQL로 worker lease를 과거로 옮기고 같은 토픽/그룹의 새 앱에서 복구했다.
  실제 만료 시간 대기나 SIGKILL 실험은 아니며, 복구 후 네 작업 수락/HTTP5회/실패 작업 시도2·UNKNOWN1/나머지 시도1/offset 대조를 통과했다.
  외부 호출이 이미 수락된 뒤 DB 실패가 발생하면 재호출될 수 있음을 보여 준다. 단말 도착·외부 exactly-once를 주장하지 않는다.
- gate는 선택한 작업만 최대45초 유지하고 finally에서 해제한다. 시나리오 JUnit 상한120초/추가 무제한 큐·스레드0이며 DB 트랜잭션 밖인지도 확인한다.
  단계별 집계 JSON은 고유 폴더에 저장한다. 실패·정리·보고서 쓰기 오류를 원래 오류와 함께 전파하고 ID/본문/수신자를 내보내지 않는다.
- 새4개 집중은 **34초/실패0**, 공용 gate의 기존 사례를 포함한 클래스15개는 **1분10초/종료코드0/실패·오류·스킵0**이었다.
  [설계·실제 결과·적용 한계](S8_OFFSET_ORDER.md), [고정 소스167개·프로토콜](experiments/s8-offset-order-2026-11-06-source.json),
  [집중 검증·원본4개 SHA](experiments/s8-offset-order-2026-11-06-focused.json)를 남겼다. 운영 Java/resources와 기본 정책은 변경하지 않았다.
  이후 같은 소스로 전체 build를 실행했으며 최종 결과는 아래에 별도로 기록한다. 새 푸시/원격 CI·클라우드/LB 배포는 미실행이다.
- 최종 전체 build는 **16분30초/종료코드0**, 기본 test 새 실행 **48개 클래스/388개 통과, 실패·오류·스킵0**이었다.
  기존384개+새4개이며 WorkerConcurrencyTest15개도 다시 통과했다. 소스167개와 빌드 설정이 집중 시점과 같은 SHA이고 운영 소스 diff0임을 대조했다.
  전체 회귀의 새4개 단계 원본도 offset/수락/이력 요약으로 대조하고 JUnit·집중 원본4개·소스·JAR SHA를 보존했다.
  알림/HTTP Mock0.3.0 실행 JAR task는 UP-TO-DATE이며 기존0.2.0 산출물은 검증 대상과 구분해 보존했다.
  [최종 로컬 검증](experiments/s8-offset-order-2026-11-06-validation.json)을 남겼다. 다음 작은 단계는 Grafana 대시보드와 기존 메트릭 연결·회귀 점검이다.
  가상 스레드는 외부 I/O 주병목 근거가 있을 때의 조건부 후보이며 환경별 반복/S9 로컬 LB 검증은 별도 항목으로 남긴다.

## 2026-11-06: S8 Prometheus/Grafana의 실제 수집·표시·회귀

- 시작 main=f8c7f95/작업 트리 clean이었다. 앱의 메트릭 노출은 있었지만 수집 서버·Grafana 파일은 없었다.
  선택 compose.monitoring.yml과 Prometheus3.13.5 LTS/Grafana OSS13.3.0 provisioning을 추가했다.
  기존 앱 compose/DB 볼륨/.env/운영 소스·정책을 바꾸지 않았다. localhost19090/13000의 별도 프로젝트·볼륨이다.
- 5초 scrape/3초 timeout, 메모리384/512MiB·보관24시간/256MB·쿼리10초/동시4/100만 표본 상한을 두었다.
  TSDB 보관 크기가 전체 디스크 하드 쿼터가 아님을 명시했다. 익명 Viewer/관리자 자동 생성OFF의 로컬 읽기 구성이며 외부 공개 배포가 아니다.
- 22개 패널/27개 쿼리에서 역할별 적체·표본 신선도·Worker·시도/최종 결과·처리 p95/구간 평균·CPU/heap/pool을 표시한다.
  같은 DB/그룹을 관찰한 lag/Outbox를 합산하지 않고 역할별 최대값으로 구분한다. 표본 경과는 인스턴스별로 보며 누락/NaN을0으로 채우지 않는다.
  상태별 histogram p95와 접수 HTTP 평균의 범위를 설명하고 단말 도착/클라이언트 p95/전체 서버 자원으로 오인하지 않게 했다.
- 대상 연결/DB·Kafka 표본/Worker 정지의 로컬 경고를 추가했다. 최근 성공 시각이 있어도 현재 lag/DB 값이NaN이면 정상으로 보지 않도록 보완했다.
  정상0·누락·오래된 표본·NaN·대상 종료·Worker 정지·중복 관찰·현재 값NaN의 promtool 제어8개가 통과했다. Alertmanager/외부 전송은 연결하지 않았다.
- 새 MonitoringIntegrationTest는 Compose의 실제 이미지/환경/명령/메모리와 원본 provisioning을 읽고 임시 주소만 바꾼다.
  MySQL/Kafka/Redis/HTTP Mock·두 역할 앱과 실제 Prometheus/Grafana를 사용한다. 계정/토큰/수신자/본문을 관측 JSON에 넣지 않는다.
  캠페인 pause 중 실시간4개 수락/캠페인lag3·running1, 재개 뒤 DB/시도8개·HTTP8회·역할별완료4개/lag0을 대조했다.
  캠페인 앱 종료 뒤 실시간up1/캠페인up0·캠페인lag빈시계열을 확인했다. Grafana의 22개 패널 쿼리/설명/배치/옵션과 datasource proxy도 확인했다.
- 초기 compileTestJava는 같은 이름의 유틸리티/애너테이션 import 충돌로6초/종료1/실행테스트0이었다.
  다음 실행은 Mock 시작 helper를 우회해 기본 설정이 누락된 새 테스트 구성 오류로15초/종료1/테스트1개 실패·HTTP0이었다.
  기존 MockServerApplication.start로 보완했다. [실패/당시 소스·로그 SHA](experiments/s8-monitoring-2026-11-06-failures.json)와 실패 원본을 보존한다.
- 최종 집중은 **48초/종료코드0/통합1개 통과·실패/오류/스킵0**이며 내부 규칙8개/패널쿼리27개를 확인했다.
  초기 보완 후 중간 집중도56초/47초에 통과했으나 최종 고정 소스와 구분한다. 기본 test 입력에 모니터링 파일을 등록해 JSON/YAML 변경도 회귀 대상이다.
  [실행·해석·한계](S8_MONITORING.md), [고정 소스168개/구성·집중 검증](experiments/s8-monitoring-2026-11-06-focused.json),
  [관측 원본](experiments/s8-monitoring-2026-11-06-observation.json)을 남겼다.
- 이 Mac의 Docker Desktop→host.docker.internal→127.0.0.1 전용 임시 HTTP 연결을 확인하고 임시 서버를 닫았다.
  별도 로컬 모니터링도 실행해 UI에서 대상0·업무 데이터 없음과 중립색을 확인하고 화면을 보존했다. 이 화면은 통합 실험 데이터가 아니다.
  8080/8082의 사용자 앱을 자동 실행하지 않았다. 별도 볼륨/모니터링은 유지했고 정지 명령을 문서화했다.
  이후 같은 고정 소스·설정의 전체 build를 실행했다. 원격 CI/푸시·S9 LB/클라우드 배포·대량 부하 재실행은 미실행이다.
- 최종 전체 build는 **17분30초/종료코드0**, 기본 test 새 실행 **49개 클래스/389개 통과, 실패·오류·스킵0**이었다.
  기존388개+새 통합1개이며 내부 promtool8개를 JUnit 수에 합산하지 않는다. WorkerConcurrencyTest15개도 다시 통과했다.
  소스168개/설정10개와 source inventory가 고정 시점과 같은지 대조했다. 운영 Java/resources/기존 compose.yml diff0이다.
  전체 회귀의 새 관측도 up/역할별lag/완료카운터4+4/HTTP8개를 대조하고 JUnit·집중/전체 원본·구성·소스·JAR SHA를 남겼다.
  알림/HTTP Mock0.3.0 JAR task는 UP-TO-DATE이며 기존0.2.0 산출물은 보존하고 검증 대상에서 구분했다.
  [최종 로컬 검증](experiments/s8-monitoring-2026-11-06-validation.json)을 보존한다. 로컬 두 모니터링 서버는 health200으로 확인했다.
  다음은 S8 실험별 반복 조건·원본과 기본값 선택 근거의 종합 대조이며, 가상 스레드는 조건부 보류/S9는 별도다.

## 2026-11-06: S8 반복 실험의 원본 종합 대조와 기본값 설명 정정

- 시작 main=0bf380b/작업 트리 clean이었다. 이전 단계가 남긴 S8 실험별 조건·원본·기본값 선택 근거 대조를 진행했다.
  기존 repository Markdown 형식을 유지하고 [종합 기록](S8_REVIEW.md)과 원본 검산 JSON/정적 그림·재현 스크립트를 추가했다.
- Consumer6회·파티션4회·앱 압축4회·앱 제출 창4회의 HTTP18개 원본과 Kafka 단독8개 행을 확인했다.
  기준 커밋/순서/원본 SHA/환경·settings·bounds/실제 Consumer·할당·커밋 설정, 매핑/HTTP/quota/offset 합계와 producer/ACK 경계를 대조했다.
  실행별 처리량과 과거 요약 산술평균을 Decimal로 다시 계산했다. 역사적 소스 freeze는 기존 validation의 보고이며 이번 재실행 증거로 바꾸지 않는다.
- HTTP 합계는 캠페인180000+실시간12065=192065회 수락(기준선900개 포함)이다. 전체 고유 고객 수나 단말 도착이 아니다.
  Kafka 단독13200개(준비1200+본 측정12000)는 별도이며 HTTP에 합산하지 않았다. 새 HTTP/대형 부하 실행0회다.
- 합산 처리량과 산술평균을 분리했다. 파티션3→6은 산술평균55.749→68.392(+22.68%), 합산54.041→68.366(+26.51%)다.
  none→LZ4는 산술평균90.019→74.970(-16.72%), 합산85.595→74.843(-12.56%)였다. 기존 수치의 계산 오류로 간주하지 않는다.
  제출1→10 합산86.279→90.969(+5.44%)는 범위 겹침/기준선 변동과 함께 기록했다. 개별p95를 평균·합산하지 않는다.
- 현재 application.yml과 Consumer 실험 당시 f8bf1c0의 설정 바이트/SHA를 대조해 실제 기본1/1·대기2를 확인했다.
  S8_CONSUMER_SCALING의 “운영 기본값은 이미3”을 실험 도구의3과 구분해 정정했다. 당시/현재 운영 설정과 역사적 결과 JSON은 변경하지 않았다.
  기본 Mock100ms/pool/quota도 실험과 달라 측정47건/초를 기본 앱 용량으로 쓰지 않도록 설명했다.
- 43개 근거 파일 SHA를 보존했다. 초기 Consumer 설정 실패와 Kafka 단독 두 계측 실패는 그대로 남기고 보완 후 측정과 구분한다.
  누적 bytes/측정 차분, 샘플 최대/순간 최대, 그룹별 코드·복구·계측 버전·UUID 차이를 명시했다. 관측 비교는 가능하지만 인과 효과/운영 최적값은 미확정이다.
- 오프라인 검산 스크립트의 매핑/설정/offset/중복/잘못된 분모/과거 평균/미확인ACK/producer retry/SHA 오류와
  기존 파일 덮어쓰기/변형 결과 수용을 막는 제어11개를 확인했다. 변형은 메모리/임시 디렉터리에서만 수행하고 원본을 유지했다.
  기본 `./gradlew --no-daemon --console=plain test`는 **6초/종료0, test UP-TO-DATE**였다. 새 JUnit 실행0개이며 이전389개를 새 통과로 주장하지 않는다.
  운영 소스·Gradle·모니터링 설정 불변과 이전49개 클래스/389개 JUnit 결과 SHA는 최종 검증 기록에서 대조한다.
- 그림은 Matplotlib3.9.2/AppleGothic의 Markdown용 정적 PNG다. 원본 18개 점/조건별 합산9개 표시·0 시작 축/다른 y축 범위·한글 라벨을 실제 이미지에서 확인했다.
  최종 그리기 스크립트로 임시 파일을 재생성해 PNG SHA가 같음을 대조했다. 저장소 기본값은 유지하고 가상 스레드 비교는 조건부 미실행으로 남겼다.
  다음은 S9 결과 설명과 로컬 프록시/LB·API2/Worker2 검증이다. 새 푸시/원격CI·서버/LB·클라우드 배포는 미실행이다.


## 2026-11-06: S9 로컬 HAProxy와 API2개·Worker2개 JVM의 정합성

- 시작 main=6f148e0/작업 트리 clean이었다. S8 종합 대조 이후 S9의 로컬 다중 프로세스 항목을 진행했다.
  새 `compose.topology.yml`은 HAProxy3.4.7만 실행하는 선택 구성이다. 기존 compose/사용자 DB·볼륨/.env는 변경하지 않았다.
- 실제 네 JVM에서 API는 Worker/Relay를 끄고, Worker 두 개는 같은 REALTIME group·Redis v2 예산으로 소비하며 각자 Relay를 실행했다.
  HTTP Mock은 기존 구현을 부모 테스트 JVM에서 실제 HTTP로 실행하고 요청·응답별 ID/수신자/제목/본문/공급자 ID를 전수 대조했다.
  감사 Map은 최대181개이며 집계 JSON에 요청 식별자·수신자·본문을 내보내지 않는다.
- HAProxy round-robin/health200·실패2회 제외/성공1회 복귀를 검증했다. POST 자동 재시도는0이며
  전체 maxconn64, backend별 동시/큐16, connect/check500ms·client/server5s·queue1s 상한이다.
  localhost18000/18404의 선택 수동 LB는 native API18010/18011가 별도로 필요하다. 자동 테스트는 동적 주소만 바꿔 같은 cfg를 쓴다.
- API 간 동일 key/본문의202→200·동일ID, 완료 후 API1 강제 종료/DOWN 확인·API2 재접수/본문 충돌409를 검증했다.
  Worker2는 작업과 offset이 모두 정리된 뒤 종료했다. 살아 있는 Worker/Relay가 요청·retry 총6파티션을 인수하고 새 작업을 완료했다.
  모든 완료 단계에서 고유 작업·HTTP 수락/매핑·DB 결과/작업 attempt1/완료 이력1/Outbox PUBLISHED와 개별 requested end=committed,
  retry/DLQ end0을 확인했다. 없는 offset은 존재 여부와-1로 분리했다.
- 공식 Lua로 새 예산을 초기화한 뒤 테스트에서만 refill을30초 고정하고 토큰2개를 넣었다.
  두 Worker pause 동안 전체 수락/시도/커밋2개와 나머지 QUEUED/attempt0이1.2초 유지됨을 확인하고 실제 레코드별 미완료 offset도 대조했다.
  이후 fixture clock만 해제하며 운영 초기화/실제 rate 처리량 측정과 구분한다. Worker 종료 후 예산을 재초기화하지 않는다.
- 개발 중 import 충돌은 실행 테스트0의 컴파일 실패였다. 감사 Bean 이름 충돌과 임의 provider ID를 잘못 가정한 assertion은 새 테스트 구성 오류였다.
  별도 실제 실행에서는 timed commit의 WakeupException으로 살아 있는 Worker가 멈췄다. 공식 Spring Kafka 소스/이슈를 대조했다.
  완료 offset snapshot의 timed commit만 같은 deadline의 남은 시간 안에1회 재시도하도록 보완했다.
  두 번째 실패·시간 소진·일반 오류는 기존 중단 정책에 전달한다. poll/리스너/공급자/implicit-position/async commit은 재시도하지 않는다.
  Consumer의 equals/hashCode 객체 계약도 보완했다. 새 counter는 식별자 label 없이 커밋 Wakeup 재시도만 센다.
- 보완 중 집중8개는2분4초에 통과했고, 최종 Object 계약까지 포함한 어댑터 집중7개는9초에 통과했다.
  첫 전체 실행은 기존 Batch CLI 두 번째 실행의 종료 코드 검증 실패로 중단했다. 기존 helper가 로그를 지워 최초 원인은 미확정이다.
  예상 밖 종료/timeout의 자식 로그를 보존하도록 테스트를 고쳤다. 단독 재검증1개는39초에 통과했고 최종 전체에서도 통과했다.
  두 번째 전체는 테스트 실패 없이 진행 중 어댑터 객체 계약 검토로 중단했다. 중단한 실행을 전체 통과로 합산하지 않는다.
- 최종 전체 `./gradlew --no-daemon --console=plain build`는 **25분53초/종료0**, **51개 클래스/397개 통과·실패·오류·스킵0**이었다.
  기존389개+새7개 단위/1개 통합이며 test를 새 실행했다. 소스172개/구성15개의 SHA 불변을 대조했다.
  전체 회귀 안의 토폴로지는 고유21개/중복·잘못된 매핑0, 실제 커밋 Wakeup 재시도1회 후 신규 작업과 전체 offset까지 통과했다.
  알림 JAR의 retry class는 compiled class와 같고 테스트 진입점은 제외됐다. HTTP Mock JAR는 기존 산출물을 재사용했다.
- 전체 회귀 후 테스트 표본 하한만 파티션당2→3으로 강화했다. 토큰2개를 한 Worker가 모두 써도 두 Worker에 대기 작업이 남도록 보장한다.
  다른171개 소스/구성15개/JAR가 전체 회귀 시점과 같음을 검산했다. 마지막 집중은 **1분33초/종료0/1개 통과·실패·오류·스킵0**이었다.
  고유27개·HTTP/이력27개·중복/매핑 오류0, 실제 커밋 Wakeup 재시도0회다. 전체397개와 합산하지 않는다.
  원래 전체 JUnit51개/HTML은 build/reports/s9-topology-validation에 보존하고 최종1개 결과와 구분했다.
- [구성·판단·실행·한계](S9_LOCAL_TOPOLOGY.md), [실패와 성공 단계 집계](experiments/s9-topology-2026-11-06-observation.json),
  [실행·소스/JUnit/JAR SHA와 최종 테스트 한 줄 차이](experiments/s9-topology-2026-11-06-validation.json)를 남겼다.
  초기 Batch 실패 원인이 해결됐다고 주장하지 않는다. 원격 CI·푸시·호스트 장애·실제 FCM·AWS는 미실행이다.
  새 S9 토폴로지에서의 처리 중 종료·캠페인 동시 lane은 미실행이며 기존 S5/S8 경계 테스트의 전체 회귀와 구분한다.
  S9 로컬 항목을 완료했고 다음은 외부 API 보호/유실·중복/병렬 처리·배포의 세 주제에 따른 결과·의사결정·한계 정리다.
- 커밋은 논리 단위로 분리했다. 커밋 Wakeup 보완은 `8eab7aa`, Batch 진단 보존은 `18bf566`이며
  토폴로지·설정·검증 기록은 별도 로컬 커밋으로 보존한다. 사용자 검토 전 푸시는 하지 않았다.


## 2026-11-06: S9 세 주제별 문제·대안·설계 판단·증거 정리

- 시작 main=45c7245/작업 트리 clean이었다. [S9 설계 판단](S9_DECISIONS.md)을 추가하고 README/PLAN에 연결했다.
  외부 API 보호, 유실·중복 대응, 병렬 처리·배포마다 문제·대안의 장단점·선택 이유·전후 증거·한계를 정리했다.
- 연결 풀/Worker 자리/quota/Circuit/retry의 책임, DB 후보 확인→허가→재선점, 역할별 예약 예산의 유휴 몫 비용을 설명했다.
  접수 멱등성/이벤트 재전달/lease fencing/외부 수락 중복을 분리하고4개 작업에 HTTP 수락5회인 실패 복구도 보존했다.
- 공유 DB 선점의 PRIMARY 잠금 레코드100001→1과 인덱스만 명시했을 때 남은 gap 대기, 선점 경계만 READ COMMITTED로 바꾼 이유를 연결했다.
  중간 index-only 전체 FAIL과 그 이전에 수집한 관측, 최종4조건 PASS를 구분했다. 실행 시간의 배수나 최초 API timeout 원인으로 확대하지 않는다.
- S8의 합산 처리량/실행별 산술평균, 고정 조건·반복·분모와 기본1/1/2의 차이를 정리했다.
  100만 건 성공과 최초 API5초 timeout 원인 미확정, S9의 완료 이후 제외/인수와 실제 호스트 HA 미검증도 구분했다.
- S8 검산 스크립트는 HTTP18회/Kafka 단독8회·설정·카운터·offset·처리량·기본값·근거 SHA 대조를 통과했다.
  S7/S9의 보존 집계와 소스172개/구성15개도 다시 대조했다. 새 부하·장시간 실험·DB 재조회는0회다.
- `./gradlew --no-daemon --console=plain test --tests '*LocalTopologyIntegrationTest'`는 **7초/종료0·test UP-TO-DATE**였다.
  새 JUnit 실행0개이며 이전397개/최종1개를 새 통과로 집계하지 않는다. 런타임·빌드·배포·모니터링 설정은 변경하지 않았다.
  [이번 정리의 수치·링크·원본 SHA·검증 기록](experiments/s9-decisions-2026-11-06-validation.json)을 보존한다.
- PLAN의 S9 세 주제/문제→변경 이유→증거→한계 항목을 완료했다. 필수 로컬 학습 범위의 결과 정리는 완료다.
  별도 머신·AWS·실제 FCM은 선택 항목으로 남긴다. 최초 timeout/Batch CLI 간헐 실패의 원인 해결을 주장하지 않는다.
  원격 CI·푸시는 미실행이다. 다음은 사용자 검토/푸시 승인 후 원격 반영과 CI 확인이다.


## 2026-11-06: 원격 CI 실패 확인과 Worker 시작 준비 조건 보완

- 사용자 승인으로 기존10개 커밋을 `d0685b6`→`70fe60f`까지 fast-forward 푸시했고 로컬/원격 SHA 일치를 확인했다.
  [원격 CI 42152219576](https://github.com/tiemo0708/Notification-Lab/actions/runs/42152219576)은
  **397개 중394개 통과/3개 실패/스킵0**, Gradle **24분48초**로 실패했다.
  실패는 WorkerConcurrencyTest의 활성2개 대기 RECORD와 독립 파티션 완료 대기 RECORD/COUNT_TIME이었다.
  같은 실행의 S9 토폴로지1개/CommitWakeupRetryTest7개는 통과했으며 전체 CI 성공과 구분한다.
- 수정 전 원격 실패 대상 두 메서드/두 ACK 모드의 **4개는44초/종료0/실패·오류·스킵0**이었다.
  이 Mac에서 과거 원격 실패는 재현되지 않았다. 원격 로그에는 당시 멤버별 할당이 없어 역사적 원인을 확정하지 않는다.
- 기존 준비 조건은 부모 컨테이너의 할당 합계6개만 확인했다. 실제 독립 요청 파티션 소유자3개를 확인하지 못한다.
  테스트 helper에 자식 실행/각 요청 소유/전체6개 중복·누락 없음/브로커 STABLE/멤버 수/로컬·브로커 할당 집합 일치를 추가했다.
  시작 대기20초와 처리·HTTP·ACK 제한, 기존 업무 assertion, 운영 코드/앱 기본값/의존성/CI 구성은 유지했다.
- 실제 MySQL/Kafka/HTTP Mock 제어 테스트1개를 추가했다. 소비자1개가6파티션을 소유하면 기존 합계 조건은 통과하지만
  새3개 소유자 조건은 거부했다. 파티션0 유지 동안 파티션1은1.2초간 QUEUED/시도0/HTTP0/커밋0이었다.
  해제 후2개 완료·HTTP2회·커밋2, 같은 그룹을 새 앱/소비자3개로 시작해 각2파티션과 STABLE/추가 HTTP0을 검증했다.
  실제3개 소비자 시작을 지연시킨 실험이나 과거 CI 원인 재현으로 확대하지 않는다.
- 개발 중 제어 테스트의 consumers1/maxActive2 설정은 기존 유효성 검사에 거부됐다.
  **1분24초/종료1/16개 중기존15개 통과·새1개 실패**였으며 운영 검사를 완화하지 않고 제어 설정만1/1로 고쳤다.
  최종 클래스 집중은 **1분26초/종료0/16개 통과·실패·오류·스킵0**이었다.
- CI와 같은 전체 `./gradlew --no-daemon --console=plain build`는 **22분10초/종료0/51개 클래스·398개 통과·실패·오류·스킵0**이었다.
  기존397개+새 제어1개이며 test task 실제 실행/콘솔398개 PASS/JUnit 집계를 대조했다. 집중16개와 합산하지 않는다.
  원격 실패 대상3개와 새 제어, S9 토폴로지1개/커밋 Wakeup7개/Batch CLI 재실행도 이번 전체 안에서 통과했다.
  소스172개 중테스트1개 외171개가 기준70fe60f와 같고, 전체 전후소스172개/구성23개의 SHA가 불변이었다.
  이전S9 구성15개도 그대로다. 집중/전체의 제어관측2개와 단계별 JUnit/로그/JAR SHA를
  [검증 원본](experiments/worker-readiness-2026-11-06-validation.json)에 기록하고 전체 JUnit/HTML 원본은 build 아래 보존했다.
  [진단·변경·검증·한계](CI_WORKER_READINESS.md)에 원격 실패, 준비 조건 반례와 로컬 결과를 구분했다.
  이번 보완의 원격 CI는 미실행이며 사용자 검토 전 푸시하지 않는다. 새 장시간 부하/AWS/FCM/별도 호스트 실행은 없다.


## 2026-11-06: 보완 커밋 원격 CI 통과와 별도 머신 준비 계획

- 사용자 승인으로 `70fe60f`→`b8f5043`을 fast-forward 푸시하고 로컬/원격 main SHA 일치를 확인했다.
  [원격 CI 42173414421](https://github.com/tiemo0708/Notification-Lab/actions/runs/42173414421)은
  **success/398개 통과·실패·스킵0**, Gradle **24분16초**였다.
  WorkerConcurrencyTest16개에 과거 실패3개와 새 제어가 포함된다. S9 토폴로지1개/커밋 Wakeup7개/Batch13개/재할당2개도 통과했다.
  감시 연결의 reset/timeout은 새 API 연결로 실제 실행 상태를 확인했으며 테스트 실패로 집계하지 않았다.
- [CI 후속 기록](CI_WORKER_READINESS.md)과 README/PLAN을 실제 결과로 갱신했다.
  이전 로컬/실패/전체 검증 JSON은 수정하지 않았다. 과거 실패 당시의 파티션 할당과 정확한 원인은 여전히 미확정이다.
- [별도 머신 준비 계획](S9_SEPARATE_HOST_PREPARATION.md)을 추가했다.
  별도 PC가 있으면 AWS는 필수가 아니며, 장비가 없을 때 Mac 부하 발생기+EC2 한 대의 첫 배포부터 시작하는 계획이다.
  한 서버의 여러 JVM 재현, 앱 호스트 분리, 공유 인프라 장애 범위를 구분했다.
  loopback/SSH 터널, Linux용 LB 미검증, Kafka advertised listener와 native JVM 가정을 명시했다.
  계정/리전/규격/예산/접속 범위는 미정이고 AWS 자원 생성·원격 배포·외부 smoke 도구 구현/실행은 하지 않았다.
- 원격398개 PASS와 원본 로그 SHA를 대조하고 소스172개/구성23개 불변을 확인했다.
  기존 Compose2개를 임시 가상 환경값으로 해석했으며 서비스를 만들지 않았다. SSH 예시는 `-G` 옵션 해석/쉘 문법만 확인했다.
  초기 로컬 검사기는 SSH IPv4 출력에 대괄호가 없다고 가정해 실패했다. 대괄호 표기만 정규화하고 같은 주소/포트를 정확히 검사하도록 고쳤다.
  실제 SSH 설정/연결/서버를 바꾼 오류가 아니다. 최종 설정 해석 검사는 통과했다.
- `./gradlew --no-daemon --console=plain test`는 **7초/종료0/test UP-TO-DATE**, 새 JUnit 실행은0개였다.
  원격398개를 이번 문서 작업의 새 테스트 실행으로 합산하지 않는다.
  [원격 SHA·집계·로그 SHA·준비 검사 기록](experiments/s9-remote-ci-and-deployment-preparation-2026-11-06.json)을 보존했다.
  다음은 AWS를 선택할 경우 리전·예산·접속 범위를 정하고 A단계의 원격 실행 구성/작은 외부 smoke 도구를 구현하는 것이다.


## 2026-11-07: 클래스별 학습 안내와 실제 중첩 타입 정리

- [클래스별 학습 안내](CLASS_GUIDE.md)에 앱 Java71개/별도 HTTP Mock4개의 역할·주요 메서드·협력 객체와 읽는 순서를 정리했다.
  패키지 안의 별도 클래스와 실제 중첩 타입40개를 구분하고, record 결과 값과 비정적 내부 클래스 Permit의 차이를 설명했다.
  접수/Outbox/Worker/Batch의 실제 코드5곳, 트랜잭션 경계, 장애 시 남는 상태와 관련 테스트를 소스에 연결했다.
- README에서 학습 안내로 연결했다. 기존 아키텍처 설명의 Grafana 계획 문구는 완료된 선택 로컬 S8 구성으로 고치고,
  이후 S9의 같은 PC/별도 JVM 검증 범위를 보충했다. AWS·실제 공급자·단말 도착·캠페인 자동 정각 실행의 완료를 주장하지 않는다.
- 소스75개/중첩 선언40개/메서드 이름/연속 코드 발췌5개/로컬 링크280개를 대조했다.
  기존 Graphify 인덱스는 검색 보조로만 사용했고, 참조 끝점 미연결238개·같은 끝점 관계 축약165개·자기 참조4개의 한계를 명시했다.
  외부 모델 호출은 없으며 역할·프로필·트랜잭션 설명은 실제 소스를 확인했다.
- `./gradlew --no-daemon --console=plain test`는 **8초/종료0/test UP-TO-DATE**, 새 JUnit 실행은0개였다.
  기존 원격398개 통과를 이번 실행에 합산하지 않는다. 기준13a3663 및 앞선 검증 원본과 소스172개/구성23개의 불변을 확인했다.
  [문서 검증 기록](experiments/class-guide-2026-11-07-validation.json)을 보존했다.
  실행 코드/설정 변경과 신규 부하·외부 서버 실행은 없고, 이번 문서의 원격 CI·푸시는 미실행이다.

## 2026-11-17 첫 원격 실험 도구 준비와 로컬 검증

- [실행 절차](S9_SEPARATE_HOST_PREPARATION.md)에 전용 Compose 프로젝트, 앱과 HTTP Mock JAR 기동, SSH 포트 전달, Kafka 오프셋 대조 명령을 추가했다.
- [검증 도구](../scripts/remote_smoke.py)는 가상 요청을 순차 접수하고 동일 키 재응답, 다른 본문 충돌, 결과·시도 이력과 Mock 집계를 확인한다. 첫 실행 20건과 후속 100건을 지원한다.
- Mac의 새 MySQL·Kafka 컨테이너와 두 JVM에서 20건은 4.817초, 100건은 13.381초로 통과했다. 각 실행에서 DB 완료와 Mock 요청·수락 건수가 일치했다. Kafka를 별도로 조회해 각 실행에서 요청 토픽 증가량이 각각 20·100이고, 요청 파티션의 커밋과 끝 오프셋이 일치하며 Retry/DLQ 끝 오프셋은 0임을 확인했다.
- Mock 포트가 닫혀 있으면 접수 0건으로 실패 보고서를 남겼다. 기존 보고서를 덮어쓰려는 실행도 거부했다. 확인 후 이번 실험의 JVM·컨테이너·볼륨을 정리했다. 로컬 결과는 `build/reports/remote-smoke/local-20261117-114839`에 보관했다.
- Python 구문, 문서 셸 구문과 SSH 포트 전달 옵션을 확인했다. Gradle `test bootJar mockServerJar`는 6초에 성공했고 기존 산출물을 사용해 새 JUnit 실행은 0개였다. EC2 기동과 터널을 경유한 실측은 다음 단계다.

## 2026-11-17 서울 EC2 가상 알림 20건 검증

- 사용자 요청으로 서울 리전 EC2 한 대를 시작했다. Ubuntu 24.04 LTS, `m7i-flex.large`, gp3 20GiB의 조건에서 Java 21과 Docker Compose로 실행했다. 앱과 Mock JAR·Compose 파일의 SHA-256을 배포 전후 대조했다.
- 첫 SSH 접속은 시간 초과였다. 브라우저와 Mac 터미널이 보여 준 공인 IPv4가 달라 보안 그룹의 SSH 소스를 터미널 주소 한 개로 수정했다. 첫 JAR 전송이 끊긴 뒤 전송량과 동시 요청을 제한해 재시도했고 체크섬을 확인했다.
- 빈 MySQL과 Kafka에서 SSH 터널을 거쳐 20건을 검증했다. **6.491초에 접수·DB 완료·Mock 수락 각 20건**, 단일 시도 이력 20건, 중복 Mock 수락 0건이었다. 같은 키 재응답 200과 본문 충돌 409, Outbox 발행 완료 20건과 Kafka 미처리 0건을 확인했다. [실행 조건과 결과](S9_SEPARATE_HOST_PREPARATION.md)
- 보고서, 전후 DB·Kafka 상태, 실행 환경과 서비스 로그는 `build/reports/remote-smoke/aws-20-xk7FUi`에 보존했다. 앱·Mock·Compose 서비스와 터널을 종료했고 EC2와 두 데이터 볼륨은 보존했다.
- `./gradlew --no-daemon --console=plain test`는 5초에 성공했다. Gradle 결과는 `UP-TO-DATE`여서 새 JUnit 실행은 0개다. 원격 100건·부하·장애 실험은 범위 밖이었다.

## 2026-11-17 Codex 작업 진입점과 검증 설정

- `docs/CURRENT_STATE.md`를 짧은 작업 진입점으로 추가하고 AGENTS에서 관련 계획/최신 기록만 찾아 읽도록 연결했다. 상세 실험 이력과 완료 기준은 기존 문서에 유지한다.
- 저장소 전용 `notification-reliability` 스킬에 접수·Outbox ACK·Worker offset·재시도·공급자 보호의 실패 경계와 검증 선택 기준을 정리했다.
- `.codex/environments/environment.toml`에 기본 테스트와 CI 빌드 Actions를 추가했다. 자동 setup은 비어 있으며 원격/부하 실행을 추가하지 않았다.
- 스킬 validator, Codex `skills/list`의 저장소 범위 검색, TOML 구조, Action 셸 문법과 현재 요약의 로컬 링크 검사를 통과했다. `git diff --check`도 통과했다.
- `./gradlew --no-daemon --console=plain test`는 3초에 성공했다. 6개 task가 모두 `UP-TO-DATE`로 새 JUnit 실행은 0개다. 이번 변경은 지침·스킬·실행 바로가기이며 앱 코드/의존성/기본값을 변경하지 않았다. 원격 CI·부하·실제 공급자 검증은 실행하지 않았다.

## 2026-11-17 서울 EC2 가상 알림 100건 후속 검증

- 기존 EC2와 DB·Kafka 볼륨을 재사용했다. 서버에 있는 JAR와 Compose 파일의 체크섬을 확인했고, 실행 전 DB 20건과 요청 오프셋 3·10·7을 직전 결과와 대조했다.
- SSH 터널을 통한 후속 100건 검증은 **31.373초에 통과**했다. HTTP 접수·DB 완료·발행 완료 Outbox·Mock 수락이 각각 100건 증가했다. 같은 키 재응답 200·본문 충돌 409, 건별 성공 시도 1회와 Mock 중복 수락 0건을 확인했다.
- Kafka 요청 끝 오프셋은 34·48·38로 모두 커밋값과 일치했다. 미처리·재시도·DLQ는 0건이다. 전후 스냅샷과 원본 결과를 보관했다. [실행 조건과 결과](S9_SEPARATE_HOST_PREPARATION.md)
- 테스트 서비스와 터널은 종료했고 EC2와 데이터 볼륨을 보존했다. Gradle test는 3초에 성공했으며 `UP-TO-DATE`로 새 JUnit 실행은 0개다.

## 2026-11-17 서울 EC2 SSH 터널 단절·재연결 정합성 검증

- 기존 DB 120건과 Kafka 오프셋 34·48·38에서 시작했다. 합성 알림 3건은 클라이언트가 202를 확인했고 4건은 시험용 중계기가 서버의 202를 보류한 상태에서 SSH 터널을 끊었다. 나머지 3건은 단절 중 연결이 거절됐다.
- API·Mock의 접속 복구 확인까지 5.534초가 걸렸다. 같은 키와 본문을 다시 보내 기존 접수 7건은 동일 ID로 200, 연결 거절 3건은 신규 202를 받았다. 본문 변경 재요청 1건은 409였다.
- DB 완료·단일 성공 시도·발행 완료 Outbox 각각 10건 증가, Mock 요청·수락 각각 10건, 유실·중복 수락 관측 0건이었다. Kafka 요청 끝 오프셋 증가량은 2·5·3이고 미처리·Retry·DLQ는 0건이었다. [실험 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#ssh-터널-단절과-재연결-검증)
- 결과와 로그를 보존하고 실험 서비스와 터널을 종료했다. EC2와 데이터 볼륨은 보존했다. Gradle test는 3초에 성공했고 `UP-TO-DATE`로 새 JUnit 실행은 0개였다.

## 2026-11-17 서울 EC2 앱 JVM 강제 종료 및 복구 검증

- 기존 완료 130건에서 시작했다. 미발행 Outbox 5건을 둔 JVM과, Kafka 발행 뒤 Mock 수락 결과를 DB에 쓰기 전의 JVM을 각각 `SIGKILL`로 종료했다. 두 경우 모두 종료 신호 9와 새 PID를 확인했다.
- 미발행 5건은 정상 설정으로 재시작한 뒤 각 한 번씩 Mock이 수락했다. 두 번째 실험은 미커밋 3건을 확인하고 DB 작업 소유권 만료 뒤 재시작했다. 모두 복구됐고 Mock이 먼저 수락했던 1건에는 중복 수락과 `UNKNOWN → PROVIDER_ACCEPTED` 이력이 남았다.
- 전체 신규 8건 완료, 유실 0건, Mock 수락 9건이었다. 최종 Kafka 오프셋은 37·55·46로 모두 커밋됐고 미처리·Retry·DLQ는 0건이었다. [실험 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#앱-프로세스-강제-종료와-재시작-검증)
- 결과와 로그를 보존하고 실험 서비스를 종료했다. EC2와 데이터 볼륨은 보존했다. Gradle test는 3초에 성공했고 `UP-TO-DATE`로 새 JUnit 실행은 0개였다.

## 2026-11-17 서울 EC2 인스턴스 중지·시작 후 복구 검증

- 완료 138건을 기준선으로 미발행 Outbox 4건과 Kafka 미커밋 4건을 준비했다. 중지 전 신규 8건의 DB 상태는 모두 `QUEUED`였고 발송 시도와 Mock 수락은 0건이었다.
- EC2 콘솔의 기본 중지로 `중지됨`을 확인한 뒤 같은 인스턴스를 시작했다. 루트 EBS와 파일시스템 UUID는 같았고, Linux 부팅 ID와 공인 IPv4는 바뀌었다. 앱을 켜기 전에 8건의 상태·ID와 오프셋 보존을 대조했다.
- 정상 설정으로 앱을 기동한 뒤 8건이 각각 한 번 완료됐고, Mock 요청·수락도 8건이었다. 유실·중복 수락·Kafka 미처리·Retry·DLQ는 0건이었다. [실험 결과](S9_SEPARATE_HOST_PREPARATION.md#ec2-인스턴스-중지와-시작-검증)
- 실행 증거를 보존한 뒤 실험 서비스를 종료했다. EC2는 실행 상태로 뒀고 데이터 볼륨은 보존했다. Gradle test는 3초에 성공했고 `UP-TO-DATE`로 새 JUnit 실행은 0개였다.

## 2026-11-17 서울 EC2 두 대의 앱 호스트 인계 검증

- 같은 배포 SHA의 앱 두 개를 별도 EC2에 올리고 A의 MySQL·Kafka·HTTP Mock을 공유했다. 같은 Worker 그룹에 A와 B가 참여해 대조군 10건을 각각 3건과 7건 처리했다.
- B의 JVM을 잠시 멈춰 B가 소유한 Kafka 파티션 0·1에 발송 시도 0회인 알림 6건을 남겼다. A가 소유한 파티션 2의 6건은 먼저 완료했다. 그 상태에서 B EC2를 중지했고 SSH 단절 후에도 미처리 6건이 남아 있었다.
- B 중지 확인 후 Kafka가 heartbeat 만료로 B를 제외하고 같은 A 소비자에 파티션 0·1을 재할당했다. A가 6건을 인계하고 신규 3건도 처리했다. 누적 신규 25건에 DB 완료·Mock 요청·수락 각각 25건, 관측한 유실·중복 수락·Kafka 미처리·Retry·DLQ 각 0건이었다.
- 첫 검증 스크립트의 85초 대기 한도가 이번 실험의 Kafka 세션 제한 120초보다 짧았다. 후속 스크립트로 같은 실행을 대조했다. B는 중지 상태로 뒀고 A의 실험 서비스와 터널은 종료했다. 공유 인프라 자체의 장애는 미검증이다. [실험 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#두-ec2-앱-호스트의-처리-인계-검증)

## 2026-11-17 서울 EC2 공유 MySQL과 Kafka의 개별 중단·복구

- MySQL 중단 중 두 Worker가 소비를 멈췄고 미처리 7건의 오프셋이 유지됐다. MySQL만 복구했을 때 두 앱의 헬스 체크는 200이었지만 Worker는 중지 상태였다. 두 앱을 재시작한 후 같은 7건을 복구했다.
- Kafka 중단 중 양쪽 API가 4건씩 DB에 접수했다. Outbox에 남은 8건은 Kafka만 다시 시작해 처리됐다. 첫 Kafka 실행의 Outbox 상태 판정 오류를 고쳐 실험을 반복했다.
- MySQL 실험과 Kafka 두 실행의 합성 요청 총 26건에 DB 완료와 Mock 수락이 각각 26건이었다. 관측한 유실·중복 수락·Kafka 미처리·Retry·DLQ는 0건이었다. MySQL 복구 후 Worker 자동 재개는 후속 항목이다. [실험 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#공유-mysql과-kafka-중단-및-복구-검증)

## 2026-11-18 MySQL 복구 후 Worker 자동 재개

- 발송 선점 중 JDBC 연결 오류가 발생하면 미커밋 Kafka 레코드를 보존하고 `SELECT 1` 성공 후 자동 재개하도록 구현했다.
- 로컬 JVM 두 개에서 MySQL 컨테이너만 중단·복구했다. 남겨 둔 7건을 같은 JVM·Kafka 소비자에서 완료했다. 이번 요청 10건에 DB 완료와 Mock 수락이 각각 10건으로 일치했고 유실·중복 관측은 0건이었다.
- Gradle의 Worker 관련 43개 테스트가 통과했다. 서울 EC2 두 대에서도 MySQL만 중단·복구해 같은 JVM과 Kafka 소비자가 미커밋 5건을 자동 처리했다. 합성 요청 10건에서 DB 완료·Mock 수락 각 10건, 유실·중복 수락·최종 Kafka 미처리 각각 0건이었다. 원격 서비스와 터널을 종료한 뒤 임시 SSH 허용 주소를 이전 단일 주소로 되돌렸다. [실험 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-재검증)

## 2026-11-18 HTTP Mock 수락 후 MySQL 완료 저장 실패

- 로컬에서 Mock 수락 1회와 DB `STARTED`를 확인한 뒤 MySQL 응답을 중단했다. 완료 결과를 저장할 때 Worker가 정지했고 MySQL만 복구해서는 소비가 재개되지 않았다.
- 선점 기한 만료 뒤 앱을 재시작하자 3건 모두 완료됐다. 먼저 수락된 알림의 이력은 `UNKNOWN → PROVIDER_ACCEPTED`였고 총 Mock 수락 4회 중 1회가 중복이었다.
- 서울 EC2에서도 같은 장애 시점과 결과를 관측했다. MySQL 복구만으로 Worker가 재개되지 않았고, 앱 재시작 뒤 알림 3건에 Mock 수락 4회, 중복 1회, 유실·미처리 0건이었다. 실험 서비스를 종료하고 기존 SSH 규칙을 복원했다. [서울 EC2 실험 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2의-수락-후-mysql-장애)

## 2026-11-18 HTTP Mock 멱등성 적용과 서울 EC2 재검증

- HTTP 어댑터가 알림 UUID를 멱등성 키로 보내도록 했다. Mock은 같은 키와 본문에 최초 수락 ID를 반환하며, 저장 상한에 도달하면 새 키만 거부한다.
- 같은 서울 EC2 장애를 재현한 뒤 앱을 재시작했다. 알림 3건에 HTTP 요청 4회, 최초 수락 3회, 기존 결과 재응답 1회를 관측했다. 중복 수락·유실·Kafka 미처리·Retry·DLQ는 모두 0건이었다.
- 로컬 관련 테스트 54개가 통과했다. 원격 실험 서비스를 종료하고 SSH 규칙을 기존 주소로 복원했다. [조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#http-mock-멱등성-적용-후-서울-ec2-재검증)

## 2026-11-18 HTTP Mock 재시작 후 멱등성 기록 복구

- Mock의 수락 기록을 로컬 H2 파일에 저장하고 동기화한 뒤 수락하도록 변경했다. MySQL이 응답하지 않는 동안 Mock을 강제 종료한 로컬 실험에서 새 프로세스가 앞서 수락한 1건을 복구했다.
- 최종 합성 알림 3건이 완료됐고, HTTP 요청 4회에서 최초 수락 3회와 기존 결과 재응답 1회를 관측했다. 중복 수락과 유실은 0건이었다. 관련 테스트 56개가 통과했다.
- 서울 EC2에서도 MySQL이 응답하지 않는 동안 Mock을 강제 종료했다. 새 Mock이 이전 수락 1건을 읽었고, 전체 최초 수락 3회·기존 결과 재응답 1회·중복 수락 0회를 관측했다. Kafka 미처리와 유실은 0건이었다. 실험 서비스를 종료하고 임시 SSH 규칙을 원복했다. [서울 EC2 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2에서-mock-재시작-검증)

## 2026-11-19 서울 EC2 중지·시작 후 EBS 멱등성 기록 검증

- 합성 알림 3건 중 첫 건이 Mock에 수락됐고 DB 결과가 아직 저장되지 않았을 때 MySQL을 일시 중지했다. Mock이 실행 중이고 Kafka 요청 3건이 미커밋인 상태에서 EC2를 기본 중지한 뒤 다시 시작했다.
- 부팅 ID가 바뀌고 루트 EBS 및 파일시스템 UUID가 유지됐다. 앱 기동 전에 H2의 기존 수락 ID를 읽었고, Worker 재처리 후 MySQL에 같은 공급자 ID가 저장됐다. 전체 HTTP 요청 4회 중 최초 수락은 3회, 기존 결과 재응답은 1회였다. 알림 3건 완료, 유실·중복 수락·Kafka 미처리·Retry·DLQ 각각 0건이었다.
- 실험 서비스를 종료했고 데이터 볼륨과 H2 파일을 보존했다. 임시 핫스팟 주소를 제거해 SSH 규칙을 기존 단일 `/32`로 복원했다. [실험 조건과 근거](S9_SEPARATE_HOST_PREPARATION.md#ec2-중지시작-후-ebs-수락-기록-검증)

## 2026-11-19 정합성 변경 전체 회귀 검증

- Mac의 Java 21과 Docker 29.9.2에서 `./gradlew --no-daemon --console=plain build --rerun-tasks`를 실행했다. 18분 34초에 완료했고 새 JUnit 테스트 403개 통과, 실패·오류·건너뜀 각각 0개였다. 앱과 HTTP Mock 실행 JAR를 새로 생성했다.
- 실제 MySQL·Kafka를 쓴 Worker 재개 테스트에서 미커밋 작업이 같은 소비자로 처리됐다. HTTP 타임아웃 뒤 재요청과 H2 파일을 다시 열었을 때의 동일 수락 ID 반환도 통과했다.
- 첫 전체 실행은 403개 중 2개가 실패했다. 로그에 사용한 `umask 077`이 테스트에 상속돼 Prometheus·HAProxy 설정 파일이 소유자만 읽을 수 있는 모드로 생성됐다. Prometheus의 설정 읽기 거부를 컨테이너 로그로 확인했다. Gradle을 기본 `umask 022`로 다시 실행하자 두 통합 테스트도 통과했다.

## 2026-11-19 Android FCM 단건 수신 시험 준비

- Android 앱 한 인스턴스가 `smokeId`를 수신하면 ID·UTC 시각·같은 ID의 수신 횟수를 앱 화면에 표시한다. 별도 발송 도구는 기본값으로 FCM 요청 검증을 수행하며 `--send`를 지정하면 한 번만 발송한다. 서버 응답과 앱 콜백은 각각 기록한다.
- Android 디버그 APK 빌드와 lint를 통과했다. 합성 설정 파일에서 Firebase 앱 ID 리소스가 생성되는 것도 확인했다. 기존 Android API 34 기본 이미지로 새 로컬 에뮬레이터를 만들어 APK 설치와 연결 대기 화면을 확인했다. Python 모의 테스트 7개와 ADC가 없을 때 토큰을 출력하지 않고 중단되는 경로를 확인했다.
- Firebase 콘솔은 현재 계정의 2단계 인증을 요구했다. FCM 수신용 Google APIs 에뮬레이터 이미지는 Android SDK 약관 동의가 필요했다. 전용 Firebase 프로젝트 연결과 실제 FCM 수락·Android 콜백 관측은 대기 중이다. [실행 절차](FCM_DEVICE_SMOKE.md)

## 2026-11-19 FCM 시험용 Google APIs 에뮬레이터 준비

- Android SDK 약관 동의 후 API 34 Google APIs ARM64 이미지를 설치했다. 전용 에뮬레이터를 부팅해 Google Play 서비스 패키지와 앱 설치·실행을 확인했다. 앱의 Firebase 연결 대기 화면을 로컬 증거로 보관했다.
- Google 계정의 2단계 인증을 마쳐 Firebase 콘솔에 접근했다. 전용 프로젝트를 만드는 최초 화면에서 별도의 Firebase 이용 약관 동의가 필요해 실제 FCM 발송·수신은 대기 중이다. [실행 절차](FCM_DEVICE_SMOKE.md)

## 2026-11-19 Android 에뮬레이터에서 실제 FCM 수신 확인

- Firebase 약관 동의 후 Spark 시험 프로젝트를 만들고 Android 패키지 `dev.jinhyeon.notificationlab.fcmsmoke`를 등록했다. `google-services.json`을 로컬 앱에 연결하고 구성된 APK 빌드와 lint를 통과했다. 기존 설치와 같은 디버그 서명으로 앱을 갱신했다. 에뮬레이터가 자동으로 DNS를 찾지 못해 실행 옵션에 DNS를 지정한 뒤 Firebase 기기 등록을 확인했다.
- 11:56:31 KST에 Firebase 콘솔의 기기 테스트에서 전용 에뮬레이터 한 대를 선택하고 발송 버튼을 한 번 눌렀다. 알림 제목에 넣은 `smokeId` `4df21f11-d3f2-40fc-9c5f-0fe300f91ff3`과 11:56:33 KST 앱 콜백의 ID가 일치했다. 화면과 앱 저장 기록에서 수신 횟수 1회를 대조했다.
- 콘솔 발송을 사용했으며 HTTP v1 검증 요청과 공급자 메시지 ID는 관측 범위에 포함되지 않았다. 앱의 실제 콜백을 확인한 실험이며 Notification-Lab의 Worker 발송과 OS 알림 배너는 별도 범위다. 실행 후 전용 에뮬레이터를 종료했고, `build/reports/fcm-smoke/emulator-console.Fu80M8/`에 `console-send.json`, `reconciliation.json`, `received.png`를 보관했다. [실험 방법](FCM_DEVICE_SMOKE.md#firebase-콘솔에서-에뮬레이터-한-대로-보내기)

## 2026-11-19 Notification-Lab Worker의 실제 FCM HTTP v1 실험

- 루프백 비동기 실험용 `FCM` 공급자를 추가했다. 등록 토큰 하나를 파일로 받고 `fcm-smoke-emulator`의 합성 알림 UUID만 전달한다. DB 최대 시도는 1회이며 동일 경로의 신규 마커를 만들 수 있는 실행만 FCM에 POST한다. 응답을 잃어도 마커를 유지한다.
- 새 로컬 Gradle 테스트 25개가 실패·오류·건너뜀 없이 통과했다. 실제 MySQL·Kafka와 합성 FCM 응답으로 접수, 요청 ID, MySQL 완료 기록, Kafka 오프셋과 접수 재응답을 검증했다. 연결 끊김 뒤 공급자 재호출을 막는 테스트도 포함했다.
- 전용 Firebase 프로젝트의 임시 역할에는 `cloudmessaging.messages.create`만 넣었다. `firebase.messaging` 범위의 OAuth 토큰으로 발송 없는 검증 요청에서 HTTP 200을 확인한 뒤 MySQL·Kafka를 분리해 실제 접수 1건을 실행했다. Worker는 `55c87392-71a7-4151-93d8-a649a301f830`과 FCM 메시지 이름을 `PROVIDER_ACCEPTED`로 저장했다. Android 앱은 13:28:15 KST에 같은 ID를 데이터에서 1회 읽었다. DB 시도와 Kafka 커밋은 각각 1회, Kafka 미처리는 0건이었다.
- 실험 컨테이너와 에뮬레이터를 종료했다. 임시 계정의 키 목록이 비고 프로젝트 IAM의 발송 역할 부여가 제거된 것을 확인한 뒤 로컬 키와 토큰을 삭제했다. `build/reports/fcm-worker/live.pAXdfS/`에 발송·수신 대조와 권한 회수 증거를 보관했다. [Worker 실험 절차](FCM_DEVICE_SMOKE.md#notification-lab-worker에서-fcm-http-v1로-보내기)

## 2026-11-19 캠페인 초기 Outbox 100명 묶음

- V10으로 한 캠페인 묶음의 대상들이 Outbox 이벤트를 함께 참조할 수 있게 했다. Batch 실행이 선택한 발행 형식을 기록하고 재개 시 사용한다. 묶음 키는 캠페인 ID와 첫 순번에서 계산한다.
- 묶음 워커는 수신자별 결과나 재시도 인계를 커밋한 뒤 레코드를 완료한다. 중간에 중단된 레코드는 완료된 대상과 재시도로 인계된 대상을 건너뛴다. 마지막 묶음 롤백과 같은 인스턴스 재개, 한 대상 완료 직후 다른 대상의 선점 실패, 느린 묶음의 소비 재개를 검증했다.
- 같은 코드와 설정으로 수신자 1명 → 최대 100명 → 최대 100명 → 수신자 1명 순서로 1만 건씩 실행했다. 평균 HTTP Mock 발송 시간은 89.476초 → 56.704초였고 초기 Outbox와 Kafka 요청은 실행당 10,000 → 100개였다. 각 실행의 수신자별 합성 발송 결과 10,000건을 대조했다.
- Mac 잠자기 뒤 Kafka 커밋에 실패한 중간 시도를 별도 보존하고 그 조건을 재실행했다. [실행 조건과 측정 결과](S7_DELIVERY_PILOT.md#2026-11-19--캠페인-outbox-100명-묶음-비교)
- `./gradlew --offline --no-daemon --console=plain test`에 대상을 지정해 캠페인 Batch·체크포인트, Async 설정·알림, Kafka 복구, FCM Worker, HTTP Worker, 소비 일시 중지·동시성·공유 예산·재배정의 11개 테스트 클래스를 새로 실행했다. 147개가 통과했고 실패·오류·건너뜀은 각각 0개였다.

## 2026-11-19 캠페인 Outbox 단건·100명 묶음 10만 건 비교

- `campaignDeliveryLoad`에서도 `-PgroupedOutbox=false|true`로 비교할 수 있게 했다. 두 조건을 각각 새 Testcontainers 환경에서 10만 건씩 실행했고, Relay 발행 완료 저장 단위는 1건으로 고정했다.
- 발송 시간은 1,763.165초 → 845.030초로 52.1% 줄었다. 혼합 부하 중 실시간 API p95는 217.228ms → 204.407ms였고, 캠페인 Kafka 요청은 100,000개 → 1,000개였다. 두 실행 모두 HTTP Mock 수락·DB 완료 10만 건, 중복 0건, 최종 Kafka 커밋 일치를 확인했다. [실행 조건과 측정 결과](S7_DELIVERY_LOAD.md#2026-11-19-10만-건-outbox-묶음-비교)

## 2026-11-20 캠페인 Outbox 100명 묶음 100만 건 비교

- `campaignDeliveryMillion`에 `-PgroupedOutbox=true`를 연결했다. 이전 단건 100만 건 실행의 발행 완료 저장 단위 1건, 장애 관찰과 일시적 예산 조회 복구 옵션을 맞췄다. 새 테스트 컨테이너에서 Gradle 전체 3시간 6분 18초, 종료 코드 0, JUnit 1개 통과를 확인했다.
- 발송 시간은 12,698.848초 → 9,314.270초로 26.7% 줄었고, 실시간 접수 p95는 36.827ms → 117.093ms로 높아졌다. 캠페인 Mock 수락과 DB 완료 각 100만 건, 중복 0건, 캠페인 Kafka 요청 10,000개와 최종 커밋 일치를 확인했다. [실행 조건과 측정 결과](S7_DELIVERY_MILLION_SUCCESS.md#2026-11-20-100만-건-outbox-묶음-비교)

## 2026-11-20 동일 소스의 캠페인 100만 건 단건·묶음 재비교

- 테스트 하니스에 실시간 요청 시작 시각과 지연 표본을 추가했다. 1,000건 예비 실행을 통과한 뒤, 소스 해시가 같은 스냅샷에서 단건과 묶음을 새 컨테이너로 각 1회 순차 실행했다. 두 실행 각각 종료 코드 0, JUnit 1개 통과, 캠페인 HTTP Mock 수락·DB 완료 100만 건, 중복 0건, Kafka 최종 커밋 일치를 확인했다.
- 발송 시간은 13,962.201초 → 8,831.015초로 36.8% 줄었다. 실시간 접수 p95는 전체 구간 136.890ms → 250.022ms, 공통 구간 155.316ms → 250.022ms, 공통 AC 전원 구간 56.339ms → 285.257ms였다. 공통 15분 구간 9개 중 5개에서 묶음 p95가 높게 관측됐다. [실행 조건과 측정 결과](S7_DELIVERY_MILLION_SUCCESS.md#2026-11-20-같은-소스에서-단건과-묶음-재비교)

## 2026-11-20 캠페인 선택 적용과 요청별 지연 진단

- 별도 Batch 명령 JVM에만 묶음 환경변수를 넣었다. 선택한 캠페인 101명의 이벤트 참조는 100명·1명으로, 같은 로컬 DB에서 뒤이어 기본값으로 실행한 캠페인 4명의 이벤트 참조는 각각 1명으로 확인했다. Batch 명령 및 계측 관련 테스트 18개가 새로 통과했다.
- `campaignDeliveryPilot -PtraceAdmission=true`를 단건과 묶음에 똑같이 적용하고 1만 건씩 1→100→100→1 순으로 실행했다. 캠페인 40,000건과 실시간 1,465건을 대조했고 혼합 요청 1,265건을 계측했다. 가장 느린 요청 162.82ms에서 SQL 101.78ms, DB 커밋 44.28ms, 연결 획득 4.89ms를 확인했다. 다른 느린 요청 138.83ms에서는 트랜잭션 진입 시 `setAutoCommit(false)`가 65.79ms였다. [실행 조건과 측정 결과](S7_API_ADMISSION_TIMING.md#2026-11-20-outbox-묶음-비교의-요청별-지연-진단)

## 2026-11-20 캠페인 10만 건에서 동일 MySQL 세션의 대기 관찰

- `campaignDeliveryLoad`에 요청별 JDBC 시간과 20ms 이상 진행 중인 호출의 MySQL 세션 관찰을 연결했다. 관련 테스트 38개, 실제 MySQL 잠금 제어 1개, 1,000건 예비 실행을 통과했다.
- 단건과 묶음을 10만 건씩 1회 실행했다. 발송 시간은 1,265.35초 → 697.69초, 전체 실시간 접수 p95는 295.16ms → 277.80ms, 발송 초반의 같은 길이 구간 p95는 269.28ms → 277.80ms였다. 두 방식의 상위 5% 요청에서 JDBC 커밋이 가장 자주 길었고, 단건 16건과 묶음 20건에서 커밋 도중 같은 세션의 파일 I/O를 관측했다. 두 실행 모두 조회 예산을 소진했다. [실행 조건과 측정 결과](S7_API_DB_OBSERVATION.md#2026-11-20-outbox-비교의-10만-건-mysql-세션-관찰)

## 2026-11-22 커밋 I/O의 파일과 연산 구분

- 시험용 관찰 예산을 진행률 8구간에 나눴다. 표본 상한을 채운 요청의 추가 조회를 건너뛰고, 현재 파일 대기 유형과 `OPERATION`을 같은 JDBC 호출에 대응했다. 관련 테스트 40개, 실제 MySQL 잠금 제어, 1,000건 예비 실행을 통과했다.
- 10만 건 단건과 묶음의 커밋 중 파일 I/O 표본은 각각 55개·88개이며 모두 binlog `sync`였다. 발송 시간은 1,329.43초 → 651.88초, 전체 실시간 접수 p95는 256.26ms → 262.64ms였다. 각 실행의 10만 건 HTTP Mock 수락·DB 완료와 Kafka 커밋 대조를 통과했다. [실행 조건과 측정 결과](S7_API_DB_OBSERVATION.md#2026-11-22-커밋-중-파일-io-유형-확인)

## 2026-11-22 100명 묶음의 캠페인 워커 3개와 2개 비교

- 캠페인 소비자와 워커 활성 상한을 각각 3개와 2개로 맞춘 두 조건에서 10만 건씩 순차 실행했다. 실시간 워커 3개, Outbox 묶음 100명, MySQL의 `sync_binlog=1` 및 `innodb_flush_log_at_trx_commit=1`을 양쪽에서 확인했다. 관련 테스트 32개와 1,000건 예비 실행 및 두 본 실행이 통과했다.
- 발송 시간은 639.226초 → 901.739초였다. 공통 구간 실시간 접수 p95는 195.332ms → 57.268ms, 같은 요청의 JDBC 커밋 p95는 123.657ms → 21.581ms였다. 워커 2개 실행 도중 Mac이 배터리로 전환돼, 양쪽 모두 AC였던 첫 180초의 p95도 별도로 기록했다. [실행 조건과 측정 결과](S7_API_DB_OBSERVATION.md#2026-11-22-100명-묶음에서-캠페인-워커-3개와-2개-비교)

## 2026-11-22 캠페인 워커 비교의 역순 재검증

- 같은 소스와 내구성 설정에서 워커 2개 → 3개 순서로 10만 건씩 새로 실행했다. 두 실행 모두 배터리 전원, 종료 코드 0, JUnit 1개 통과였다. 캠페인 20만 건과 실시간 6,849건의 Mock 수락·DB 완료, 중복 0건, Kafka 최종 커밋 일치를 확인했다.
- 워커 3개 대비 2개의 발송 시간은 698.504초 → 851.248초, 공통 구간 실시간 접수 p95는 261.700ms → 18.152ms, JDBC 커밋 p95는 237.346ms → 8.533ms였다. 세 지표의 방향은 앞선 3개 → 2개 비교와 일치했다. [역순 실행 조건과 측정 결과](S7_API_DB_OBSERVATION.md#실행-순서를-뒤집은-10만-건-재검증)

## 2026-11-22 워커 비교의 100만 건 계측 준비

- `campaignDeliveryMillion`의 선택 옵션 `-PtraceAdmission=commit`을 추가했다. 기존 실시간 요청 시각·응답 표본에 JDBC 커밋 시간을 요청 순서대로 대응하며, 커밋 값은 최대 150,000개 `double` 배열에 보관한다. 관련 테스트 33개와 워커 2개 조건의 1,000건 HTTP Mock 검증 1개가 통과했다. [100만 건 실행 조건](S7_DELIVERY_MILLION_SUCCESS.md#100명-묶음의-워커-3개와-2개-비교-준비)
- 100만 건 task의 `--dry-run`에서 선택 옵션을 확인했다. 상세 행 계측 옵션은 100만 건 모드에서 실행 전에 거절됐다.

## 2026-11-23 100명 묶음 100만 건 워커 비교

- 워커 3개 → 2개를 동일 소스·내구성 설정에서 100만 건씩 실행했다. 실행별 종료 코드 0, JUnit 1개 통과였고 캠페인 총 200만 건과 실시간 76,995건의 Mock 수락·DB 완료, 중복 0건, Kafka 최종 커밋 일치를 확인했다.
- 발송 시간은 8,104.361초 → 9,839.109초, 공통 구간 실시간 접수 p95는 228.292ms → 21.712ms, JDBC 커밋 p95는 33.539ms → 7.879ms였다. 워커 3개 발송 도중 배터리로 전환돼, 양쪽 모두 AC였던 첫 80분의 두 p95도 대조했다. [실행 조건과 측정 결과](S7_DELIVERY_MILLION_SUCCESS.md#2026-11-23-100만-건-워커-비교-결과)

## 2026-11-23 마감 여유가 있는 캠페인의 선택 실행

- `campaign-flexible` 프로필을 추가했다. 프로필을 지정한 캠페인 JVM은 Kafka 소비자와 동시 발송 상한을 각각 2로 둔다. 같은 프로필로 명시적 Batch 명령을 실행하면 지정 UUID의 초기 Outbox를 100명씩 묶는다. 기존 실시간 3개 실행 인자와 MySQL 내구성 설정을 유지한다. [적용 절차](S7_CAMPAIGN_BATCH.md#마감에-여유-있는-대형-캠페인)
- `./gradlew --offline --no-daemon --console=plain test --tests '*CampaignBatchTest' --tests '*TrafficIsolationIntegrationTest' --tests '*WorkerConcurrencyTest' --tests '*RateLimitConfigurationTest'`로 관련 테스트 45개를 새로 실행했다. 새 프로필로 지정한 캠페인은 100명·1명으로 저장됐고, 같은 DB의 다른 캠페인은 4개 단건을 저장했다. 실제 Kafka 소비자가 캠페인 2개·실시간 3개로 함께 동작했고, 두 역할의 발송 완료와 커밋을 확인했다.
- 같은 Gradle 실행에 추가한 `campaignDeliveryPilot -PdeliveryTargets=1000 -PgroupedOutbox=true -PcampaignConsumers=2 -PtraceAdmission=commit` 1개도 통과했다. MySQL에서 `log_bin=1`, `sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`, `innodb_flush_method=O_DIRECT`를 조회했다. 캠페인 1,000명과 실시간 90건의 HTTP Mock 수락·DB 완료, Kafka 캠페인 초기 요청 10개와 두 역할의 최종 커밋을 대조했고 중복은 0건이었다. 두 테스트 task의 실패·오류·건너뜀은 각각 0개였다.
- `bootJar`를 새로 실행해 패키지 안의 프로필을 확인했다. 검증은 로컬 격리 환경에서 끝냈으며 운영 적용은 대기 중이다.

## 2026-11-24 100명 묶음의 파티션 대기 실험

- `campaignPartitionLatencyProbe`로 정상 → 지연 → 지연 → 정상 네 회차를 실행했다. 캠페인 2개·실시간 3개 워커와 MySQL 내구성 설정을 고정했다. 준비 실행에서 실시간 워커 3개가 Redis 연결 슬롯 2개를 경합해 `SLOT_BUSY`로 멈춘 것을 확인해, 본 실험은 역할별 Redis 연결을 3개로 맞췄다.
- 약 3.2초 동안 첫 Mock 응답을 보류하자 같은 파티션의 후속 묶음은 첫 시도까지 4.09초 기다렸다. 다른 소비자가 담당한 파티션은 보류 중 100명을 완료해 커밋했고, 같은 파티션의 후속 묶음은 그 시점까지 시도 0회였다. 실시간 수락 기록 p99는 정상 582.8~608.3ms, 지연 602.7~606.2ms였다.
- `./gradlew --offline --no-daemon --console=plain campaignPartitionLatencyProbe test --tests '*TrafficIsolationIntegrationTest'`에서 실험 4개와 관련 회귀 6개가 새로 실행돼 통과했다. 캠페인 1,200명과 실시간 860건을 대조했으며 중복·재시도는 0건이었다. [실험 계획·표본·원본](S7_DELIVERY_PILOT.md#2026-11-24--캠페인-묶음-하나의-느린-공급자-응답)

## 2026-11-24 10만 건 혼합 부하의 파티션 대기

- 기존 부하 하니스에 `-PobserveChunkWait=true`를 추가했다. 발송 중에는 기존 자원 표본 시점의 로컬 워커 상태만 읽고, 발송 뒤 Kafka 레코드 `CreateTime`과 DB 시도 이력을 대조한다. 1,000명 예비 실행과 10만 명 본 실행 각각 JUnit 1개가 통과했다.
- 캠페인 워커 2개와 실시간 워커 3개, 기존 MySQL 내구성 설정, Mock 지연 1ms에서 캠페인 10만 명 발송은 735.85초였다. 첫 시도 대기 3초 이상은 묶음 995/1,000개였고, 오래 기다린 묶음과 다른 소비자 쪽 미완료 작업 0개가 겹친 표본은 166/348개였다. 실시간 3,463건과 캠페인 10만 건의 수락·DB 완료·최종 오프셋을 대조했고 중복·재시도는 0건이었다. [실행 조건과 파티션별 결과](S7_DELIVERY_LOAD.md#2026-11-24-10만-건-혼합-부하의-파티션-대기-관찰)

## 2026-11-24 캠페인 요청 파티션 3개와 4개 비교

- 테스트 하니스에 `-PgroupedCampaignPartitions=3|4`를 추가했다. 새 실험 토픽에서 캠페인 요청 파티션만 바꿨고, 두 실행이 같은 1,000개 묶음 키를 썼다. 실제 캠페인 컨슈머 배정은 1+2와 2+2였다.
- 본실험은 3개 → 4개 순서로 각각 10만 건씩 실행했다. 발송 시간은 829.774초 → 673.220초, 첫 시도 대기 p95는 759.304초 → 606.934초였다. 공통 구간 실시간 Mock 수락 기록 p99는 917.500ms → 881.150ms였다. [실행 조건과 원본](S7_DELIVERY_LOAD.md#2026-11-24-캠페인-요청-파티션-3개와-4개-비교)
- 각 본실험의 JUnit 1개가 통과했다. 캠페인 20만 명과 실시간 6,914건의 Mock 수락·DB 완료·Kafka 최종 커밋을 대조했고, 중복·재시도·DLQ는 0건이었다.
- 같은 스냅샷에서 기존 `partitionScalingPilot -PcampaignPartitions=6`의 1만 건 경로도 실행했다. JUnit 1개가 통과해 기존 6파티션 토픽 준비, 소비자 배정 검증과 발송 대조가 동작했다.

## 2026-11-24 캠페인 요청 파티션 역순과 다른 키 재검증

- `-PgroupedCampaignSeed=2`로 새 고정 키를 만들어 4개 → 3개 순서로 10만 건씩 실행했다. 각 본실험 JUnit 1개와 1,000건 예비 실행이 통과했다. 캠페인 20만 명과 실시간 7,174건의 Mock 수락·DB 완료·최종 오프셋을 대조했고 중복·재시도·DLQ는 0건이었다.
- 3개 대비 4개의 발송 시간은 819.796초 → 792.361초, 첫 시도 대기 p95는 749.472초 → 723.379초였다. 공통 구간 실시간 Mock 수락 기록 p99는 870.536ms → 1,135.248ms, JDBC 커밋 p99는 345.715ms → 524.149ms였다. [역순 재검증 원본과 해석](S7_DELIVERY_LOAD.md#역순과-다른-합성-키-재검증)

## 2026-11-24 4파티션 캠페인 발송 한도 비교

- `-PgroupedCampaignRate=160|200`을 시험용 하니스에 추가했다. 실시간 예약은 초당 800건이며 설정과 Redis의 실제 저장값을 대조했다. 1,000건 예비 실행 뒤 1만 건 네 회차를 200 → 160 → 160 → 200 순서로 실행했다.
- 160건에서 캠페인 제한 응답이 증가했고 발송은 평균 8.850초 길었다. 실시간 접수·Mock 수락 기록·커밋 p99는 첫 비교에서 낮아지고 역순에서 높아져 10만 건 확대 기준을 충족하지 않았다. [비교 결과와 원본](S7_DELIVERY_LOAD.md#2026-11-24-4파티션에서-캠페인-발송-한도-조정)
- 예비 JUnit 1개와 본실험 JUnit 4개가 통과했다. 본실험의 캠페인 4만 명과 실시간 1,324건의 Mock 수락·DB 완료·최종 Kafka 커밋이 일치했고 중복·재시도·DLQ는 0건이었다.

## 2026-11-24 워커 선점의 알림 조회 합치기

- 기존 잠금 쿼리가 알림 필드와 발송 경로를 함께 읽도록 변경했다. 허가 전 확인과 허가 후 선점 트랜잭션을 유지했다.
- 1만 건을 기존 → 변경 → 변경 → 기존 순서로 비교했다. 두 쌍에서 발송은 각각 67.305초 → 65.884초, 67.575초 → 64.082초였다. 실시간 접수 p95는 두 쌍에서 방향이 달랐다. [실험 조건과 공식 문서](S7_DELIVERY_TIMING.md#2026-11-24-워커-선점의-알림-조회-합치기)
- 신규 1만 건 검증 4회와 집중 회귀 8개를 통과했다. 발송 검증에서 캠페인 4만 건과 실시간 1,453건의 DB 완료·Mock 수락·최종 Kafka 커밋을 대조했다.

## 2026-11-24 워커 선점 조회 변경의 10만 건 비교

- 동일한 100명 묶음·캠페인 워커 2개·실시간 워커 3개·MySQL 내구성에서 기존과 변경을 각 10만 건 실행했다. 합성 키와 파티션 배정을 고정했다.
- 선점 전후 SQL 실행은 호출당 합계 12회 → 10회였다. 발송은 786.13초 → 839.61초, 공통 구간 실시간 접수 p95는 10.95ms → 21.78ms였다. 커밋 시간도 두 번째 회차에서 길어졌다. [10만 건 계측과 판단](S7_DELIVERY_TIMING.md#2026-11-24-워커-선점-조회-변경의-10만-건-비교)
- 두 본 실험이 통과했고 캠페인 20만 건과 실시간 7,490건의 Mock 수락·DB 완료·Kafka 최종 커밋을 대조했다. 예비 실행과 계측 단위 테스트 10개, 기존 세부 계측 1,000건도 통과했다.

## 2026-11-24 MySQL binlog 그룹 커밋 지연 비교

- 기존 내구성에서 1천 건 예비 실행 뒤 그룹 지연 0 → 200 → 200 → 0μs 순서로 1만 건씩 비교했다.
- binlog 파일 기타 작업은 27~29% 줄었고 캠페인 평균 완료는 72.67초 → 87.25초로 늘었다. 실시간 JDBC 커밋 p95도 두 비교에서 높아 기본값 0μs를 유지한다. [조건과 원본](S7_DELIVERY_TIMING.md#2026-11-24-mysql-binlog-그룹-커밋-지연-비교)
- 예비 및 본실험 JUnit 5개를 새로 실행해 통과했다. 본실험 캠페인 4만 건과 실시간 1,710건의 Mock 수락·DB 완료·Kafka 커밋이 일치했다.

## 2026-11-25 로컬과 서울 EC2 MySQL 1천 건 비교

- Hiddify를 유지하고 승인된 단일 IPv4 SSH 규칙과 EC2 공개 DNS를 통해 원격 MySQL만 연결했다. 사용자 선택에 따라 로컬과 원격 모두 합성 캠페인 1천 건으로 비교했다.
- 캠페인 발송은 8.786초 → 864.489초, 공통 구간 실시간 접수 p95는 15.861ms → 1130.222ms였다. 원격 공통 표본은 9건이고 전체 원격 발송 구간 접수 p95는 1012.535ms였다. [조건·결과·재검증](S7_DELIVERY_TIMING.md#2026-11-25-로컬과-서울-ec2-mysql-1천-건-비교)
- 시간 초과를 보인 두 예비 결과를 보존했다. 발송 종료 후 실시간 대기만 조정하고 로컬·원격 JUnit 각 1개와 DB/Mock/offset 대조를 통과했다. 임시 MySQL과 터널을 종료했다.

## 2026-11-25 워커 선점 조회 재측정과 캠페인 성공 결과 커밋 비교

- 외부 전원에서 10만 건씩 조회 통합 → 기존 순서로 측정했다. 발송은 각각 856.74초와 972.09초였다. 앞선 정순 비교에서는 기존 쪽이 빨랐다. 허가 전후 SQL 실행은 두 비교 모두 기존 12회에서 통합 10회로 줄었다. [10만 건 역순 비교](S7_DELIVERY_TIMING.md#2026-11-25-외부-전원에서-선점-sql-10만-건-역순-비교)
- 시험용 워커가 5건의 성공 결과를 커밋하기 직전에 JVM을 강제 종료했다. 재시작 후 공급자 호출은 10회, Mock 고유 수락과 DB 완료는 각각 5건이었고 수신자별 최초 수락 ID가 모두 일치했다. [복구 결과](S7_DELIVERY_TIMING.md#강제-종료와-복구-결과)
- 기존 선점 SQL에서 성공 결과 커밋 단위를 1 → 5 → 5 → 1건으로 바꿔 1만 건씩 측정했다. 평균 캠페인 발송은 71.32초 → 64.97초로 줄었다. 실시간 접수 p95는 두 비교에서 낮아졌고 같은 요청의 JDBC 커밋 p95는 비교마다 방향이 달랐다. [1만 건 공통 구간과 원본](S7_DELIVERY_TIMING.md#1만-건-혼합-부하-결과)

## 2026-11-25 캠페인 성공 결과 커밋의 10만 건 반복 비교

- 1만 건과 동일한 Java 소스와 내구성 설정에서 10만 건씩 1 → 5 → 5 → 1건 커밋 순서로 측정했다. 발송은 평균 972.66초 → 793.22초로 18.4% 짧았고 성공 결과 커밋은 79.6% 줄었다. [회차별 측정 결과](S7_DELIVERY_TIMING.md#발송-시간과-공통-구간-p95)
- 외부 전원이 끝까지 유지된 첫 두 회차에서 발송 단축은 17.2%였다. 마지막 1건 회차 도중 배터리로 전환돼 모두 외부 전원이었던 첫 10분을 별도로 대조했다. 실시간 접수·JDBC 커밋 p95의 개선 방향은 이 구간에서 반복되지 않았다. [전원 구간 대조](S7_DELIVERY_TIMING.md#네-회차-모두-외부-전원이었던-첫-10분)
- 새 부하 테스트 4개를 통과했다. 캠페인 40만 건과 실시간 15,743건의 DB 완료·Mock 고유 수락·Kafka 커밋을 확인했다. [집계와 원본 해시](experiments/s7-campaign-completion-commit-100k-2026-11-25.json)
- 같은 소스에서 전 구간 배터리로 단건 커밋을 한 번 더 실행했다. 10만 건 발송은 923.002초였고 공통 789.039초에 접수한 3,525건의 접수 p95는 21.550ms, JDBC 커밋 p95는 11.882ms였다. 새 부하 테스트 1개가 통과했고 캠페인 10만 건과 실시간 4,187건의 DB·Mock·Kafka 기록이 일치했다. [배터리 단건 결과](S7_DELIVERY_TIMING.md#배터리에서-단건-커밋-재측정)

## 2026-11-26 마감 여유가 있는 캠페인의 HTTP Mock 성공 결과 묶음 커밋

- `campaign-flexible`의 캠페인 워커에 최대 5건·첫 성공 후 100ms 결과 커밋을 적용했다. 실시간 알림, 단건 캠페인 이벤트, 실패, 개별 재시도와 FCM은 단건 경로를 사용한다. 실행 JAR에서 워커 구현과 프로필을 확인했다. 강제 종료용 시험 코드와 대기 지점은 테스트 클래스 경로에 있다. [실행 조건과 단건 복귀](S7_CAMPAIGN_BATCH.md#http-mock-수락-결과를-최대-5건씩-커밋하기)
- 로컬에서 Outbox 100명, 캠페인 워커 2개, 실시간 워커 3개, 동일한 키·파티션 배정과 MySQL 내구성으로 캠페인 1,000건씩 실행했다. 단건은 결과 커밋 1,000회, 최대 5건은 정확히 5건씩 200회였다. 두 실행의 캠페인 2,000건과 실시간 164건에서 DB 완료·Mock 고유 수락·Kafka 최종 위치를 대조했다. 중복 수락과 잘못된 대상 매핑은 각각 0건이었다. 원본 두 건은 로컬 `build/reports/campaign-completion-rollout.1q9nxR/pilot-{1,5}.json`에 있다.
- 두 번째 수신자의 선점 토큰을 틀리게 넣으면 첫 번째 수신자의 결과와 시도 이력까지 롤백되고 완료 지표는 0이었다. 별도 테스트에서는 묶음 내 HTTP 오류 2건이 각각 재시도로 인계됐고, 공급자 복구 후 재시도 성공 2건을 개별 커밋했다.
- Mock이 5건을 수락하고 MySQL 커밋 전인 순간에 워커 JVM을 강제 종료했다. 최초 워커의 타이머만 2초로 늘려 다섯 건이 한 트랜잭션에 들어가게 했다. 기본 프로필 설정의 100ms 타이머를 쓰는 교체 워커가 복구한 뒤 HTTP 호출은 10회, 고유 수락과 DB 완료는 각각 5건이었다. 최초 수락 ID 5개와 최종 DB 기록이 일치했고 Kafka 오프셋은 복구 후 0에서 1로 진행했다. 별도의 100ms 타이머 테스트에서는 다음 대상의 선점이 지연돼도 앞선 성공을 저장했고, 그 저장이 실패하면 두 번째 HTTP 호출과 오프셋 진행이 멈췄다.
- 선점 조회 변경과 실험 계측이 함께 있던 로컬 작업본에서 `./gradlew --offline --no-daemon --console=plain build`의 기본 테스트 430개와 별도 `campaignDeliveryPilot` 2회를 새로 실행했다. 최종 실행에서 실패·오류·건너뜀은 모두 0개였다. 첫 예비 실행은 Docker가 꺼져 MySQL 시작 전에 중단됐다.
- 이번 변경만 담은 별도 검증본에서 Gradle `bootJar`와 관련 테스트 36개를 새로 실행했다. 캠페인 Batch 23개, 적용 조건 5개, 캠페인·실시간 격리 6개, DB 저장 실패와 선점 토큰 회귀 2개가 모두 통과했다.

## 2026-11-27 대형 캠페인 예약 전 대상 준비

- 생성 API에 선택 필드 `scheduledAt`을 추가했다. UTC로 같은 시각인 재요청은 같은 정의로 처리하고, 시각이 다른 재요청은 409를 반환한다. 예약이 지난 뒤에도 같은 정의는 재응답한다. Flyway V11은 기존 캠페인의 예약 시각을 null로 둔다.
- 예약 캠페인의 시작 요청은 `PREPARATION_REQUESTED`로 기록한다. V11의 제약은 예약 캠페인을 구버전의 즉시 시작 상태로 바꾸는 갱신을 거절한다. Batch는 100명씩 대상을 저장하고, 마지막 대상과 체크포인트를 커밋할 때 해당 캠페인의 보류 이벤트만 함께 해제한다. Relay는 기존 MySQL 시각 및 인덱스로 예약 시각이 지난 이벤트를 선점한다.
- MySQL·Kafka·Redis 통합 테스트에서 예약 대상 101명을 준비한 뒤 즉시 캠페인 1명이 먼저 완료됐고, 예약 시각 후 두 묶음이 자동 발행돼 총 102명이 Mock 수락 상태로 완료됐다. 마지막 체크포인트 저장을 실패시킨 별도 테스트에서는 예약 시각이 지나도 Kafka 발행 0건이었고 재시작 후 두 묶음만 발행됐다. 같은 Batch 재실행 시 추가 발행은 0건이었다. [실행 예시](S7_CAMPAIGN_BATCH.md#예약-전에-대상을-준비하고-예약-시각에-발송하기)
- V11의 신규 열을 포함해 구버전 Outbox 행의 모든 값을 비교하도록 마이그레이션 회귀 테스트를 갱신했다. 최종 로컬 `./gradlew --offline --no-daemon --console=plain build`에서 기본 테스트 433개를 새로 실행했고 실패·오류·건너뜀은 각각 0개였다. 예약 경로의 100만 건 부하 실험은 이번 검증에 포함하지 않았다.


## 2026-11-28 서울 예약 캠페인 비교 준비와 로컬 사전 검증

- 예약 기능 커밋 `027f254`를 격리 복사하고 기존 HTTP Mock 부하 도구를 실험용으로만 확장했다. 예정 시각 이전에 `preparedAt`과 무발행 상태를 확인하고, 동일 프로세스의 Mock에서 고유 HTTP 202 응답 완료 시각을 집계한다. 실험은 발송 한도 초당 200건, 100명 묶음, 성공 결과 단건 커밋, 실시간 소비자 3개를 사용했다.
- Mac의 독립 실행에서 공유 DB·워커 2개, 별도 MySQL 컨테이너·워커 3개를 각각 1천 건씩 실행해 예비 검증했다. 두 실행에서 예약 전 준비, 고유 수락·DB 완료 각 1천 건, 중복 0건, Kafka 최종 오프셋 일치를 확인했다. 이 두 회차는 계측과 연결 경로 확인용이다.
- Mac 공유 DB·캠페인 워커 2개의 1만 건 예약 실행에서 첫 Mock 수락은 예약 후 0.137초, 9,500번째 수락은 100.487초, 마지막 수락은 107.509초였다. 전체 발송 중 실시간 접수 p95는 9.44ms였고 같은 구간 JDBC 커밋 p95는 6.05ms였다. 수신자별 DB 완료와 고유 Mock 수락은 각각 1만 건, 중복 및 매핑 오류는 0건이었으며 모든 Kafka 끝 오프셋과 커밋이 일치했다. 3회 각각 JUnit 1개를 새로 실행해 통과했다.
- 서울 EC2 두 대는 콘솔에서 기동을 확인했다. 보안 그룹의 기존 SSH 허용 주소에 현재 Mac의 공인 IP가 없었고, 앱 호스트의 사설 IP에서 별도 MySQL에 접속할 실험 규칙도 없었다. 보안 그룹 규칙을 변경하지 않았고 두 EC2가 원래의 중지 상태로 돌아온 것을 콘솔에서 확인했다. AWS 발송 계측은 접속 승인 대기 상태다. 승인 뒤 서울 VPC에서 공유 DB·워커 2개 → 분리 DB·워커 2개 → 분리 DB·워커 3개를 각각 1만 건으로 비교한다.
- 소스 해시, 재현 도구 및 로컬 실측 원본은 `build/reports/aws-campaign-db-20261128.y5fOBr/`에 있다. 1만 건 로컬 요약은 `local-shared-10000-preflight.json`이다.


## 2026-11-28 서울 예약 캠페인 1만 건 비교 완료

- 서울 VPC에서 공유 DB·워커 2개, 분리 DB·워커 2개, 분리 DB·워커 3개를 순서대로 실행했다. 소스 커밋과 합성 캠페인 ID, 예약 전 준비, 요청 파티션별 건수, Redis 한도와 MySQL 내구성 설정을 맞췄다.
- 예약 후 첫 Mock 수락은 각각 0.210초·0.385초·0.211초, 9,500번째 수락은 166.006초·162.954초·136.708초였다. 공통 구간 실시간 접수 p95는 26.47ms·25.02ms·31.19ms였다. 각 회차에서 수락·DB 완료 1만 건, 중복·매핑 오류 0건, Kafka 최종 오프셋 일치를 확인했고 JUnit 1개를 새로 실행해 통과했다.
- 첫 기동에서 Mac 압축 파일의 메타데이터를 제거하고, 별도 Docker 데몬의 소켓 경로를 짧게 설정한 뒤 재시도했다. 본 측정은 세 회차 모두 예약 전에 준비를 마쳤다.
- 실험 컨테이너와 임시 Docker 데몬을 종료하고 임시 SSH·MySQL 규칙을 제거했다. 기존 인바운드 규칙 두 개가 남아 있으며 EC2 두 대가 중지된 상태를 검증했다. 원본과 콘솔 캡처는 `build/reports/aws-campaign-db-20261128.y5fOBr/`에 보관했다. [실험 조건과 결과](S9_SEPARATE_HOST_PREPARATION.md#2026-11-28-서울-예약-캠페인-1만-건의-db-분리와-워커-비교)


## 2026-11-28 서울 1만 건의 캠페인 워커 3개 고정 비교

- 같은 합성 캠페인을 예약 전에 준비했다. 워커 3개를 고정하고 공유·분리 DB를 각각 1만 건 실행했다. 첫 Mock 수락은 0.226초 → 0.214초, 95% 수락은 113.369초 → 107.766초였다.
- 공통 구간 실시간 접수 p95는 32.56ms → 28.96ms였다. 새 실행 각각 1개가 통과했고, 회차마다 Mock 고유 수락과 DB 완료가 각 1만 건으로 일치했다. 중복·매핑 오류는 0건이며 Kafka 끝과 최종 커밋이 일치했다.
- 시험용 프로세스를 종료하고 기존 인바운드 규칙과 EC2의 중지 상태를 원복했다. 원본·정리 기록·콘솔 증거는 `build/reports/aws-campaign-db-w3-20261128.qny1s4/`에 보관했다. [실험 조건과 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-워커-3개-고정-후속-비교)


## 2026-11-28 서울 공유 DB·캠페인 워커 3개의 예약 발송 10만 건

- 서울 EC2 한 대에서 예약 전에 10만 명을 준비했다. 대상 준비 194.398초, 예약 시각부터 첫 Mock 고유 수락 3.261초·95,000번째 959.197초·마지막 1,045.960초였다. 혼합 구간 실시간 접수 p95는 26.54ms, JDBC 커밋 p95는 9.15ms였다.
- 고유 Mock 수락과 DB 완료 각 10만 건, 중복·매핑 오류·재시도·DLQ 0건, 최종 Kafka 오프셋 일치를 확인했다. 설정과 일치하는 JUnit 1개를 새로 실행했고 통과했다.
- 중반 완료 속도는 초당 101.88건이었다. 마지막 구간의 32개 표본 중 29개에서 활성 캠페인 워커가 1개였고 완료 속도는 초당 43.51건이었다. 발송 중 CPU·I/O 표본과 원본, 임시 SSH 원복 및 EC2 중지 증거는 `build/reports/aws-campaign-100k-20261128.KUZ77i/`에 있다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#서울-공유-db캠페인-워커-3개의-예약-발송-10만-건)

## 2026-11-28 예약 캠페인 Kafka 파티션별 마지막 수락 관찰

- 서울 기존 10만 건에서는 후반 활성 워커가 1개인 표본이 29/32개였다. 로컬 1만 건에 실제 Kafka 파티션별 오프셋과 Mock 수락을 함께 계측했다. 마지막 파티션은 0이었고, 다른 파티션의 마지막 수락 뒤 4.334초가 더 걸렸다. 해당 구간 두 표본에서 파티션 0만 커밋이 남았고 활성 워커는 1개였다.
- Mac 잠자기로 첫 실행이 중단됐다. 유휴 잠자기 방지 후 같은 조건으로 다시 실행해 JUnit 1개가 통과했다. 캠페인 1만 건과 실시간 407건의 DB 완료·Mock 고유 수락·Kafka 최종 위치를 대조했고 중복 수락·매핑 오류는 0건이었다.
- 서울 실험의 동일 키 1,000개를 Kafka 클라이언트에서 재계산했다. 예상 4파티션 배정은 247·242·257·254묶음이다. 실제 처리량은 3개·3개 → 4개·3개 → 4개·4개 비교에서 확인한다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-kafka-파티션별-마지막-수락-관찰) · [원본 대조](experiments/s9-scheduled-campaign-partition-tail-2026-11-28.json)

## 2026-11-28 예약 캠페인 1만 건의 요청 파티션과 워커 비교

- Mac 공유 DB에서 요청 파티션·캠페인 워커 3·3 → 4·3 → 4·4를 각각 1만 건 실행했다. 평균 Mock 수락은 107.30·109.82·133.27건/초, 95% 수락은 87.022·83.821·67.715초, 마지막 수락은 93.195·91.061·75.037초였다.
- 전체 혼합 구간 실시간 접수 p95는 21.56·12.86·18.15ms였다. 4파티션·3워커에서는 한 소비자가 두 파티션의 4,700건을 담당했다. 워커를 4개로 늘리자 한 파티션씩 담당했고 마지막 수락 시간이 16.023초 짧아졌다.
- 격리된 실험본에서만 워커 설정 상한을 4개로 조정했다. 새 JUnit 3개를 모두 통과했고, 캠페인 3만 건과 실시간 1,360건의 Mock 고유 수락·DB 완료·최종 Kafka 오프셋이 일치했다. [실험 조건과 결과](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-1만-건의-요청-파티션과-워커-비교) · [결과 JSON](experiments/s9-local-scheduled-campaign-partition-workers-10k-2026-11-28.json)

## 2026-11-29 서울 EC2 예약 캠페인 1만 건의 요청 파티션과 워커 비교

- 기존 서울 EC2 한 대, 공유 DB에서 요청 파티션·워커 3·3 → 4·3 → 4·4를 1만 건씩 실행했다. 평균 수락은 81.45·69.82·84.60건/초였다. 세 회차의 평균 수락 속도는 초당 100건 이하였다.
- 95% 수락은 112.868·131.581·106.109초, 마지막 수락은 122.780·143.216·118.208초, 실시간 접수 p95는 34.48·30.79·37.85ms였다.
- 4파티션·4워커의 첫 시도는 예약 전 파티션 준비 검사에서 중단됐다. 검사에서 할당 안정을 확인하도록 보완하고 같은 조건을 다시 실행했다. 본실험 JUnit 3개를 모두 통과했다. 캠페인 3만 건과 실시간 1,803건의 Mock 고유 수락·DB 완료·Kafka 최종 오프셋을 대조했다. 임시 SSH 규칙을 제거했고 원래 두 규칙과 EC2 중지를 확인했다. [상세 결과](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-예약-캠페인-1만-건의-요청-파티션과-워커-비교) · [결과 JSON](experiments/s9-seoul-scheduled-campaign-partition-workers-10k-2026-11-29.json)

## 2026-11-29 Mac과 서울 EC2의 4파티션·4워커 병목 대조

- 저장된 예약 캠페인 원본에서 단건 성공 커밋을 확인해 S9 문서와 요약 JSON의 커밋 단위를 정정했다. 플래그 활성 상태에서 프로필이 빠진 경우를 포함해 프로필 검증 5개와 역할 분리 통합 검증 1개를 새로 통과했다.
- 4워커가 모두 활성인 중반 표본에서 DB 완료 속도는 Mac 163.57건/초, 서울 89.81건/초였다. 워커의 DB 단계별 평균 합은 17.94ms와 32.46ms였고 Mock 호출 평균은 7.70ms와 7.96ms였다. 서울의 CPU·EBS 기여를 나눌 계측은 다음 비교에 포함한다. [원본 재분석](S9_SEPARATE_HOST_PREPARATION.md#mac과-서울-ec2의-4파티션4워커-병목-대조)

## 2026-11-29 서울 EC2 캠페인 단건·묶음 커밋과 CPU·DB·EBS 대기

- 서울 EC2에서 4파티션·4워커와 `campaign-flexible`을 고정하고 1만 건씩 실행했다. 실제 결과 커밋은 10,000회·2,686회, 평균은 79.99·97.65건/초였다. 양쪽 평균은 초당 100건 이하였다.
- 실시간 접수 p95는 39.13·44.80ms였다. 동일 구간에서 CPU·JDBC 커밋·EBS 지표를 대조했고 MySQL 행 잠금과 파일 대기의 회차별 증가량을 남겼다.
- JUnit 본실험 2개를 새로 통과했다. 캠페인 2만 건과 실시간 1,053건의 Mock 수락·DB 완료·Kafka 최종 위치가 일치했다. 임시 SSH 규칙을 제거하고 EC2 중지를 확인했다. [측정과 정리](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-캠페인-단건묶음-커밋과-cpudbebs-대기) · [검증 요약](experiments/s9-seoul-scheduled-campaign-commit-waits-10k-2026-11-29.json)

## 2026-11-30 서울 EC2 캠페인 1만 건의 기본·균등 파티션 배정 비교

- 기본 해시 → 파티션당 2,500건 균등 배정 순으로 1만 건씩 실행했다. 4파티션·4워커, `campaign-flexible`, 최대 5건 결과 커밋은 고정했다. 평균 Mock 수락 94.90·100.30건/초, 95% 수락 95.473·95.306초, 마지막 수락 105.376·99.699초, 실시간 API p95 43.75·45.54ms였다.
- 마지막 파티션만 남은 시간은 13.745초에서 0.172초로 줄었다. 회차당 한 번 측정했다. 새 원격 JUnit 2개가 통과했다. 캠페인 2만 건과 실시간 949건을 대조했고 중복 수락·대상 매핑 오류·재시도·DLQ는 각각 0건, DB 완료와 최종 Kafka 오프셋은 일치했다.
- Mac에서 22번 연결 시간 초과 후 EC2 Instance Connect로 접속하고 Mac IP의 2222 임시 SSH로 실행했다. 실험 경로와 2222 서비스를 정리하고 보안 그룹의 두 임시 규칙을 제거했다. EC2 두 대의 중지 상태를 확인했다. [상세 결과](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-캠페인-1만-건의-기본균등-파티션-배정-비교) · [실험 기록](experiments/s9-seoul-scheduled-campaign-partition-balance-10k-2026-11-30.json)

## 2026-11-30 서울 EC2 캠페인 파티션 배정 역순 재검증

- 동일 테스트 런타임에서 균등 → 기본으로 각각 1만 건을 실행했다. 평균 Mock 수락 106.15·94.61건/초, 95% 수락 90.333·95.781초, 마지막 수락 94.203·105.698초, 실시간 API p95 40.18·40.52ms였다. 균등 배정은 두 실행 순서 모두 평균 100건/초를 넘었다.
- 새 원격 JUnit 2개가 통과했다. 캠페인 2만 건·실시간 934건의 고유 Mock 수락, DB 완료 및 Kafka 최종 오프셋이 일치했다. 중복 수락·대상 매핑 오류·재시도·DLQ는 0건이었다.
- 만료된 임시 SSH 서비스를 다시 띄워 전송했다. 원격 실험 파일 및 임시 2222 서비스를 정리하고 보안 그룹 규칙 두 개만 남은 상태와 EC2 두 대의 중지를 확인했다. [상세 결과](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-파티션-배정-역순-재검증) · [실험 기록](experiments/s9-seoul-scheduled-campaign-partition-balance-reverse-10k-2026-11-30.json)

## 2026-12-01 캠페인 묶음 균등 배정 옵션 구현

- 실제 캠페인 Relay에 `app.async.relay.campaign-chunk-round-robin=true`를 추가했다. 기존 저장 순번과 Kafka 파티션 수로 묶음을 배정하고 Kafka 키와 ACK 후 DB 저장 경계를 보존했다. 4파티션 캠페인에서 최대 4개 Worker 소비자를 설정할 수 있다.
- 관련 Gradle 테스트 103개와 실제 Kafka·MySQL·HTTP Mock을 쓰는 로컬 예약 캠페인 1,000건 1개를 새로 통과했다. 고유 Mock 수락·DB 완료 각 1,000건, 중복 수락·재시도·DLQ 0건, 최종 Kafka 오프셋 일치를 확인했다.
- 테스트용 파티셔너 대신 실제 캠페인 Relay 옵션을 켜는 서울 10만 건 검증 도구를 준비했다. [구현과 검증](S9_SEPARATE_HOST_PREPARATION.md#캠페인-묶음-균등-배정-구현과-서울-10만-건-검증)

## 2026-12-01 서울 EC2 실제 균등 배정 옵션의 10만 건 검증

- 실제 옵션을 켜고 서울 EC2에서 공유 MySQL·캠페인 4파티션·4워커·최대 5건 결과 커밋으로 10만 건을 한 번 실행했다. 준비 195.589초, 예약 후 첫 수락 3.112초·95% 수락 716.419초·마지막 수락 751.098초였다. 평균 Mock 수락 133.14건/초, 실시간 API p95 34.52ms로 두 기준을 충족했다.
- 100명 단위 묶음이 파티션당 250개씩 배정됐다. 새 원격 JUnit 1개가 통과했다. 캠페인 10만 건과 실시간 3,284건의 고유 Mock 수락·DB 완료·Kafka 최종 오프셋이 일치했다. 유실·중복 수락·재시도·DLQ는 0건이었다.
- 원격 시험 디렉터리와 임시 SSH 서비스·인바운드 규칙을 정리했다. 원래 22번 수신과 최초 두 규칙, EC2 두 대의 중지 상태를 확인했다. [상세 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-묶음-균등-배정-구현과-서울-10만-건-검증) · [실험 기록](experiments/s9-seoul-campaign-round-robin-100k-2026-12-01.json)

## 2026-12-01 서울 EC2 기본·균등 배정 10만 건 대조

- 균등 배정 회차와 같은 빌드·합성 키·자원 설정으로 기본 해시 10만 건을 실행했다. 평균 Mock 수락 133.46건/초, 95% 수락 704.747초, 마지막 수락 749.273초, 실시간 API p95 31.42ms였다. 균등의 마지막 수락은 751.098초였다. 두 회차 모두 목표를 충족했고 기본 해시를 기본 설정으로 둔다.
- 기본 해시에서 파티션별 24,700·24,200·25,700·25,400건이 수락됐다. 새 원격 JUnit 1개가 통과했다. 캠페인 10만 건·실시간 3,292건의 Mock 고유 수락·DB 완료·Kafka 최종 오프셋이 일치했고, 관측한 유실·중복 수락·재시도·DLQ는 0건이었다.
- 시험 파일과 임시 SSH 서비스·규칙을 정리했고 기존 규칙 두 개와 EC2 두 대 중지를 확인했다. [상세 결과](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-같은-10만-건에서-기본-배정과-균등-배정-대조) · [실험 기록](experiments/s9-seoul-campaign-default-routing-100k-2026-12-01.json)

## 2026-12-01 예약 캠페인 100만 건·20분 목표의 첫 한도 비교

- 실시간 예산을 800건/초로 고정하고 캠페인 예산만 200→1,000건/초로 바꿨다. 서울 각 1만 건의 마지막 Mock 수락은 111.753→107.170초, 실시간 API p95는 50.22→44.43ms였다. Mac의 마지막 수락은 79.022→91.521초였다. 서울의 허가 후 DB 선점은 17.47→16.50ms/대상이었다.
- 정상 회차의 새 JUnit 4개가 통과했다. 회차당 캠페인 대상 1만 건의 고유 수락·DB 매핑 및 실시간 고유 수락, 양쪽 Kafka 오프셋을 대조했다. 유실·중복 수락·재시도·DLQ 0건을 관측했다. 서울 임시 SSH 2개 규칙과 리스너를 원복했고 두 EC2 모두 중지 상태를 확인했다.
- 다음은 서울 200건/초·4워커에서 허가 후 DB 선점을 세분해 측정하는 단계다. [20분 목표와 단계별 조건](../PLAN.md#예약-캠페인-100만-건을-20분-안에-수락하는-실험) · [측정 환경과 결과](S9_SEPARATE_HOST_PREPARATION.md#100만-건-20분-목표의-캠페인-한도-비교) · [검증 데이터](experiments/s9-campaign-quota-10k-2026-12-01.json)

## 2026-12-01 예약 캠페인 1만 건 허가 후 DB 선점 계측

- 같은 앱 빌드로 서울·Mac 각 1만 건을 새로 실행했다. 서울에서 첫/95%/마지막 고유 Mock 수락은 0.201/82.314/91.099초, 평균은 109.77건/초, 실시간 API p95는 34.33ms였다.
- 서울 선점 14.37ms/대상 중 SQL 실행 6.63ms, JDBC 커밋 6.20ms, 커넥션 획득 0.30ms였다. 7개 SQL이 각각 정확히 10,000회 실행됐다. 다음 비교 후보는 선점 마지막 알림 재조회다.
- 두 본실험의 캠페인 10,000건씩과 실시간 422건(Mac)·441건(서울)의 고유 수락과 DB 완료가 일치했다. 두 회차 모두 중복 수락·재시도·DLQ 0건, Kafka 19개 파티션 끝·커밋 위치 일치. JDBC 회귀 11개, 파일럿 JUnit 3개(예비 1회 포함) 통과. [측정·해석](S9_SEPARATE_HOST_PREPARATION.md#캠페인-허가-후-db-선점의-jdbc-시간) · [집계·원본 해시](experiments/s9-campaign-claim-jdbc-10k-2026-12-01.json)
- 원격 시험 폴더를 정리하고 컨테이너 목록을 대조했다. 임시 2222 리스너와 SSH 규칙 두 개를 제거했으며 원래 규칙 두 개의 ID와 서울 EC2 두 대의 중지 상태를 확인했다.

## 2026-12-01 선점 마지막 알림 재조회 제거 후보

- 성공 선점에서 잠근 알림과 실제 UPDATE를 바탕으로 반환값을 구성했다. 재시도 시 이전 오류 코드가 지워지고 반환값 전체가 DB 행과 일치하는지 검사했다. 재전달·임대 만료·캠페인 부분 실패 등 집중 테스트 20개가 새로 통과했다.
- Mac에서 기존→변경→변경→기존으로 각각 1만 건을 실행했다. 선점 SQL은 7→6회/대상, 선점은 평균 8.65→8.31ms/대상, 합산 고유 Mock 수락은 150.34→150.52건/초였다. 쌍별 처리량·실시간 p95 변화 방향이 달랐다.
- 네 회차의 캠페인 40,000건과 실시간 1,416건의 DB 완료·고유 수락을 확인했다. 유실·중복 수락·재시도·DLQ 0건, Kafka 19개 파티션 오프셋 일치. 서울 전후 비교는 후속 검증으로 남겼다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#선점-마지막-알림-재조회-제거-비교) · [수치와 해시](experiments/s9-campaign-claim-reread-10k-2026-12-01.json)

## 2026-12-01 서울 EC2 선점 재조회 제거 역순 비교 완료

- 서울 `m7i-flex.large`에서 기존→변경→변경→기존으로 1만 건씩 실행했다. 95% 수락은 98.168·95.945·96.941·97.565초, 마지막 수락은 107.986·105.763·106.870·107.410초였다. 합산 기존 92.85 → 변경 94.06건/초(+1.30%)였다. 네 회차 모두 평균 100건/초에 미달했고 실시간 API p95는 42.61~45.19ms였다.
- 회차당 선점 SQL은 기존 70,000회, 변경 60,000회였고 선점 커밋은 모두 10,000회였다. 서울에서 새 JUnit 4개가 통과했다. 캠페인 40,000건과 실시간 1,967건에서 고유 수락·DB 완료를 대조했다. 대상 매핑과 Kafka 19개 파티션 끝·커밋 위치가 일치했고 중복 수락·멱등성 재응답·Retry·DLQ는 0건이었다.
- 네 원본 결과의 해시를 대조한 뒤 임시 디렉터리를 제거하고 컨테이너 목록 원복을 확인했다. 2222 리스너 종료·기존 22 수신, 보안 그룹 기존 두 규칙의 ID 일치, 실험 호스트를 포함한 EC2 두 대 중지를 확인했다. [조건·회차별 결과·해석](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2에서-같은-순서로-재검증) · [검증 수치](experiments/s9-campaign-claim-reread-10k-2026-12-01.json)

## 2026-12-01 캠페인 선점 커밋의 세션별 대기 진단

- Mac 합성 1천 건·1만 건을 새로 실행했다. 선점 커밋 표본 20/20개와 200/200개가 일치했다. 1만 건은 평균 128.79건/초, 실시간 API p95 36.65ms였고 표본 182개에 바이너리 로그 동기화가 있었다. 각 실행의 고유 수락·DB 완료·대상 매핑과 Kafka 끝/커밋 위치를 대조했다. 기존 `DeliveryTimingTest` 11개를 다시 실행해 모두 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#선점-커밋과-같은-mysql-세션에서-관측한-대기) · [검증 집계](experiments/s9-campaign-claim-commit-history-10k-2026-12-01.json)
- 서울은 전송 승인 검토에서 중단돼 실험 파일 전송과 원격 발송은 0건이다. 임시 2222 리스너 종료 및 기존 22 수신, 보안 그룹 기존 규칙 두 개의 ID 일치, 두 EC2 중지 상태를 확인했다.
- 이후 전송 승인을 받아 같은 번들로 서울 1만 건을 1회 실행했다. 첫·95%·마지막 수락은 0.243·90.527·99.978초, 평균 100.0219건/초, 혼합 실시간 API p95는 41.73ms였다. 캠페인 10,000건과 실시간 469건의 고유 수락·DB 완료 및 Kafka 19개 파티션을 대조했다. 관측 유실·중복 수락·Retry·DLQ는 0건이었다.
- JUnit 1개는 선점 커밋 표본 198/200개 일치로 실패했다. 일치한 표본 183개에서 binlog sync 합계 553.63ms가 관측됐다. 2개 미일치의 원인은 미확정이다. 원본 해시 일치, 실험 디렉터리 삭제, 컨테이너 및 SSH 원복, 두 EC2 중지를 확인했다. [서울 실측과 판단](S9_SEPARATE_HOST_PREPARATION.md#선점-커밋과-같은-mysql-세션에서-관측한-대기)

## 2026-12-01 최대 5건 선점의 로컬 롤백·재시작 검증

- 합성 7건을 5+2건으로 선점했다. 세 번째 선점 오류에서는 7건 모두 QUEUED, 시도 이력·HTTP 호출·커밋 오프셋 0을 확인했다. 오류를 제거하고 기존 그룹에서 7건을 모두 완료했다.
- 선점 5건의 커밋 직후 첫 HTTP 호출 전에 자식 JVM을 강제 종료했다. 기존 워커는 유효한 임대에 막혀 소비를 중단했다. 그룹 레코드의 유효 임대를 일시정지 사유로 처리하자 즉시 기동한 교체 워커가 다시 시작할 필요 없이 같은 레코드를 완료했다. 최종 Mock 최초 수락·DB 완료·매핑 각 7건, 중복 재응답 0건, 오프셋 1이었다.
- 최종 관련 Gradle 테스트 50개를 새로 실행해 모두 통과했고, 별도 로컬 1,000건 계측에서 20/20개 표본이 일치했다. 이전 서울 미일치 두 표본의 원인은 미확정이다. 이번 실행은 로컬 정합성 검증이며 선점 묶음의 처리량 증가는 아직 측정하지 않았다. [실험·다음 작업](S9_SEPARATE_HOST_PREPARATION.md#캠페인-선점-최대-5건의-로컬-복구-검증) · [검증 집계](experiments/s9-local-campaign-claim-recovery-2026-12-01.json)

## 2026-12-01 실제 캠페인 워커의 선택적 선점 묶음과 로컬 1만 건 비교

- 캠페인 HTTP Mock 워커의 최초 그룹 이벤트에 최대 5건 선점 옵션을 추가했다. Redis 허가는 대상별로 받고, 같은 MySQL 트랜잭션에서 소유권을 재확인한 뒤 커밋이 끝나면 HTTP를 호출한다. 회로 차단기 활성화 시에는 단건으로 처리한다.
- 단건→최대 5건, 회차당 1만 건에서 실제 허가 후 선점 커밋은 10,000→2,000회, 평균 처리량은 145.23→162.73건/초였다. 95% 수락은 61.59→55.12초, 마지막 수락은 68.86→61.45초, 동시 실시간 API p95는 18.85→30.11ms였다. 각 회차의 고유 수락과 DB 완료가 1만 건씩 일치했고, 중복과 미처리 오프셋은 0건이었다.
- 롤백, 부분 완료 후 재처리, 교체 워커, 선점 경합, Redis 한도·상태 오류, 회로 차단을 포함한 관련 Gradle 테스트 62개가 새로 통과했다. 다음은 Mac 역순 반복이다. [실험과 한계](S9_SEPARATE_HOST_PREPARATION.md#실제-캠페인-워커에서-단건과-최대-5건-선점-비교) · [검증 집계](experiments/s9-local-campaign-worker-claim-batches-10k-2026-12-01.json)

## 2026-12-01 캠페인 워커 단건·최대 5건 선점의 로컬 역순 비교

- 최대 5건→단건 순서로 각 1만 건을 새로 실행했다. 최대 5건은 149.18건/초·마지막 수락 67.03초·실시간 p95 36.54ms, 단건은 144.34건/초·69.28초·19.47ms였다.
- 정순·역순 모두 묶음에서 처리량이 높고 실시간 API p95도 높았다. 단건 대비 처리량 증가 폭은 정순 12.05%, 역순 3.35%, 방식별 2만 건 합산 7.51%였다. 선점 커밋은 각 1만 건에서 10,000→2,000회였다.
- 새 부하 실험 2개가 통과했다. 매회 DB 완료·고유 Mock 수락 각 1만 건, 중복 수락·재시도·DLQ 0건, Kafka 19개 파티션 오프셋 일치를 확인했다. 기본 설정은 단건이며 다음 검증 대상은 서울 EC2다. [네 회차 비교](S9_SEPARATE_HOST_PREPARATION.md#로컬-역순-반복과-네-회차-합산) · [검증 집계](experiments/s9-local-campaign-worker-claim-batches-10k-2026-12-01.json)

## 2026-12-02 서울 EC2 캠페인 워커 단건·최대 5건 선점

- 서울의 기존 EC2 한 대에서 같은 합성 캠페인을 단건→최대 5건으로 각 1만 건 실행했다. 실제 선점 커밋은 10,000→2,000회, 처리량은 102.17→115.36건/초, 95% 수락은 88.91→79.47초, 마지막 수락은 97.88→86.69초, 실시간 API p95는 38.88→41.68ms였다.
- 신규 원격 부하 시험 두 개가 통과했다. 각 회차에서 캠페인 고유 Mock 수락·DB 성공·대상 매핑이 1만 건씩 일치했고, 중복 수락·재시도·DLQ는 0건이었다. Kafka 19개 파티션 오프셋과 회수한 보고서 2개의 원격 SHA-256을 대조했다.
- 원격 임시 폴더를 제거하고 컨테이너 목록이 이전과 같음을 확인했다. 2222 리스너와 두 임시 보안 그룹 규칙을 제거하고 기존 22 수신·인바운드 규칙 ID 두 개·실험 EC2 중지 상태를 확인했다. 다음은 서울에서의 역순 반복이다. [상세 결과](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2의-캠페인-선점-커밋-비교) · [검증 JSON](experiments/s9-seoul-campaign-worker-claim-batches-10k-2026-12-02.json)

## 2026-12-02 서울 EC2 캠페인 선점 역순 반복

- 최대 5건 → 단건 순으로 각 1만 건을 새로 실행했다. 최대 5건의 처리량은 107.91건/초, 95%·마지막 수락은 85.26초·92.67초, 실시간 API p95는 45.07ms였다. 단건은 각각 99.12건/초, 91.65초·100.89초, 44.19ms였다. 선점 커밋은 2,000회와 10,000회였다.
- 정순·역순 두 쌍에서 캠페인 처리량은 묶음 선점이 각각 12.91%와 8.87% 높았다. 두 회차씩 합산한 처리량은 단건 100.62건/초, 묶음 111.51건/초(+10.82%)였고 실시간 API p95는 41.96ms와 44.06ms였다.
- 신규 서울 부하 JUnit 2개가 통과했다. 각 1만 건의 대상 매핑·MySQL 완료·고유 Mock 수락이 일치했고 중복 수락·재시도·DLQ는 0건이었다. Kafka 19개 파티션의 오프셋과 원격 보고서 해시를 확인했다.
- 실험 임시 폴더와 2222 리스너를 제거했다. 컨테이너 목록·기존 22 수신·기존 인바운드 규칙 두 개의 ID를 확인했고 시험 EC2는 중지했다. 다음은 최대 5건 옵션의 서울 10만 건 지속 부하 검증이다. [서울 네 회차 비교](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-역순-반복과-네-회차-합산) · [역순·합산 검증 JSON](experiments/s9-seoul-campaign-worker-claim-batches-reverse-10k-2026-12-02.json)

## 2026-12-02 서울 EC2 최대 5건 선점 10만 건

- 1만 건 비교와 같은 런타임으로 최대 5건 선점 캠페인 10만 건을 새로 한 번 측정했다. 예약 후 첫 수락 0.392초, 95% 수락 619.888초, 마지막 수락 655.745초로 평균 152.50건/초였다. 동시 실시간 API p95는 32.66ms(2,831건)였다.
- 선점 커밋은 5건씩 20,000회, 성공 결과 커밋은 20,037회였다. 캠페인 고유 Mock 수락·DB 성공·대상 매핑이 100,000건으로 일치했고 중복 수락·재시도·DLQ는 모두 0건이었다. Kafka 19개 파티션의 최종 오프셋이 일치했다. 새 원격 부하 JUnit 1개가 통과했다.
- 평균 100건/초와 실시간 API p95 50ms 기준을 충족했다. 100만 건·20분에 대응하는 10만 건 120초는 미달했다. 임시 폴더·리스너·보안 그룹을 원복하고 EC2가 중지된 것을 확인했다. [측정 상세](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-최대-5건-선점의-10만-건-지속-부하) · [검증 JSON](experiments/s9-seoul-campaign-worker-claim-batches-100k-2026-12-02.json)

## 2026-12-02 로컬 캠페인 시도 이력 다중 행 INSERT

- 묶음 선점 트랜잭션에 실제 새 시도만 최대 다섯 행의 INSERT로 기록하는 옵션을 추가했다. 기본값은 기존의 대상별 INSERT다.
- 합성 대상 10,000건씩 변경 전후를 정순·역순으로 비교하고, 옵션화한 최종 빌드로 기본값과 활성값을 다시 비교했다. 정순·역순 합산은 149.04→147.18건/초, 실시간 API p95는 30.45→40.62ms였다. 최종 빌드에서 옵션을 끈 경우와 켠 경우의 처리량은 153.98→160.42건/초, 동시 실시간 API p95는 31.73→27.13ms였다.
- 여섯 회차 모두 대상 매핑·DB 성공·Mock 고유 수락이 회차당 10,000건이었고 중복·재시도·DLQ는 0건이었다. 다음 비교에서는 기존 이력 저장 방식과 워커 수·허가량을 고정하고, 캠페인과 실시간 API가 함께 쓰는 MySQL을 앱과 같은 호스트에 둔 경우와 별도 호스트에 둔 경우를 측정한다. [실험 상세](S9_SEPARATE_HOST_PREPARATION.md#로컬-캠페인-발송-시도-이력의-다중-행-insert) · [검증 JSON](experiments/s9-local-campaign-attempt-multirow-10k-2026-12-02.json)
- 기본 Gradle test 전체 실행에서는 457개 중 455개 통과·2개 실패·스킵 0개였고, 캠페인 통합 테스트 36개는 모두 통과했다. 실시간 Redis 한도 복구에서 리스너가 일시 오류 대기 한도를 소진해 15초 내 오프셋이 전진하지 않았고, 재시도 시험에서는 WAITING_RETRY 상태에서 리스너가 정지했다. 코드 변경 없이 두 사례를 따로 실행해 2개 모두 통과했다. 한도 통합 테스트 클래스 재실행 결과는 24개 중 24개 통과, 실패 0개, 스킵 0개였다. 여섯 번의 캠페인 부하 실행은 Gradle test와 별도다. 이력 INSERT 중간 오류·경쟁 워커의 선완료·선점 커밋 직후 프로세스 종료에서 DB 이력·Mock 수락·Kafka 오프셋을 대조했다.

## 2026-12-02 공유 MySQL 호스트 위치 비교 로컬 예행

- 최종 예행에서 Batch·캠페인 워커·실시간 API의 연결을 DB 컨테이너에서 읽은 UUID와 대조했다. 캠페인 1,000건·실시간 92건이 각각 DB 성공과 고유 Mock 수락으로 일치했고 Kafka 19개 파티션의 미처리는 0건이었다. 잘못된 서버와 이미 사용한 스키마는 앱 기동 전에 거부됐다.
- 1천 건 양성 예행 2회와 기동 거부 확인 2회를 새로 실행했다. 서울 두 인스턴스는 콘솔 조회 시 중지 상태였고, 위치별 1만 건 비교는 실행 전이다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#서울-공유-mysql-위치-비교의-로컬-예행) · [로컬 검증값](experiments/s9-local-shared-mysql-placement-preflight-2026-12-02.json)

## 2026-12-02 서울 공유 MySQL 호스트 위치별 1만 건 비교

- 서울 EC2 A에 앱·4워커·Kafka·Redis·HTTP Mock을 고정했다. 공유 MySQL을 A와 B에 한 번씩 배치해 같은 합성 캠페인으로 각 10,000건을 실행했다. 첫 수락은 0.232→0.207초, 95% 수락은 57.456→66.603초, 마지막 수락은 62.892→78.240초였다.
- 처리량은 159.00→127.81건/초, 동시 실시간 API p95는 36.98→26.77ms였다. 발송 전 JDBC 왕복 p50은 0.067→0.721ms, 선점 SQL의 대상당 누적 실행 시간은 2.46→5.49ms였다. 머신 유형과 가용 영역도 달라져 위치만의 효과는 분리하지 못했다.
- 새 원격 부하 테스트 2개가 통과했다. 캠페인 회차별 10,000건과 실시간 332·408건의 DB·고유 Mock 수락이 일치했다. 양쪽 모두 중복·재시도·DLQ가 0건이었고 Kafka 19개 파티션의 끝·커밋 오프셋이 일치했다. 임시 파일·DB·리스너·보안 그룹 규칙을 원복하고 EC2 두 대의 중지 상태를 확인했다. [상세 계측](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-공유-mysql-호스트-위치-비교) · [검증 JSON](experiments/s9-seoul-shared-mysql-placement-10k-2026-12-02.json)

## 2026-12-02 서울 별도 MySQL에서 캠페인 시도 이력 INSERT 정순·역순 비교

- 같은 빌드로 단건 → 최대 5행 → 최대 5행 → 단건 순서로 1만 건씩 실행했다. 이력 INSERT는 1만 건당 10,000→2,000회, 선점 커밋은 매회 2,000회였다. 단건과 다중 행의 합산 처리량은 128.41→131.12건/초(+2.11%)였고, 동시 실시간 API p95는 25.67→26.87ms였다.
- 캠페인 40,000건과 실시간 1,611건의 DB 성공·고유 Mock 수락을 대조했다. 중복 수락·재시도·DLQ와 회차별 Kafka 19개 파티션의 잔여 메시지는 모두 0건이었다. 로컬 각 1,000건 예행 2회, 롤백·경쟁·프로세스 재시작 회귀 7개와 서울 부하 테스트 4개가 통과했다.
- 네 번째 발송 전에 끊긴 SSH는 빈 스키마와 미시작 상태를 확인한 뒤 복구했다. 결과 회수 후 임시 DB·파일·리스너와 보안 그룹 규칙 세 개를 제거하고 기존 두 규칙 및 두 EC2의 중지 상태를 확인했다. [서울 네 회차 비교](S9_SEPARATE_HOST_PREPARATION.md#별도-mysql에서-캠페인-시도-이력-insert-비교) · [검증 JSON](experiments/s9-seoul-separate-db-attempt-multirow-10k-2026-12-02.json)

## 2026-12-03 로컬 캠페인 선점 이벤트 조회를 최대 5건씩 묶어 비교

- 기본값을 끈 이벤트 묶음 조회 옵션을 추가하고, 같은 빌드로 단건 → 묶음 → 묶음 → 단건 순서에서 각 1만 건을 측정했다. 방식별 합산 처리량은 116.39→127.35건/초(+9.42%), 실시간 API p95는 76.84→53.93ms였다. Redis 허가 횟수 검증에서 실패한 두 시도를 포함하면 전체 여섯 회차의 처리량 차이는 +0.29%였고 실시간 API p95는 76.91→82.66ms였다.
- 캠페인 40,000건과 실시간 1,521건의 DB 성공·고유 Mock 수락을 대조했다. 중복·재시도·DLQ 0건과 회차별 Kafka 19개 파티션의 미처리 0건을 확인했다. SQL 계측을 남기지 못한 단건·묶음 각 1회는 Redis EVAL 시간 초과 뒤 허가 횟수 검증이 실패했다. 측정 하네스에 실패 시 JDBC 계측 저장을 추가하고 두 시도의 수치도 기록했다.
- 부분 매핑 오류·오래된 이벤트·미래 재시도 세대·중간 롤백·프로세스 재시작을 포함한 별도 회귀 9개가 통과했다. 기본 Gradle 테스트 461개를 새로 실행해 460개 통과, 1개 실패, 스킵 0개였다. 캠페인 통합 테스트 38개와 실패 시 JDBC 계측을 보존하는 회귀 2개는 통과했다. 실시간 워커 두 개가 Redis 예산을 공유하는 테스트에서 알림 두 건의 DB 완료와 Kafka 오프셋 전진은 확인됐지만 워커별 허가 횟수 기댓값 1회에 2회가 관측됐다. 코드를 바꾸지 않고 해당 클래스 24개를 다시 실행해 모두 통과했다. 첫 실행에서 허가 횟수가 달랐던 원인은 확인되지 않았다. [로컬 네 회차](S9_SEPARATE_HOST_PREPARATION.md#로컬-캠페인-선점의-이벤트-묶음-조회) · [검증 JSON](experiments/s9-local-campaign-event-lookup-10k-2026-12-03.json)

## 2026-12-03 로컬 공유 MySQL CPU 상한 비교

- MySQL 메모리와 앱 설정을 고정하고 2→3→3→2코어로 1만 건씩 실행했다. 네 번 모두 커널에서 실제 CPU 상한을 확인했다. 상한별 두 회차를 합친 처리량은 168.89→178.10건/초(+5.45%), 발송 중 실시간 API p95는 26.98→23.38ms였다.
- 각 CPU 상한의 전체 표본 구간에서 제한이 발생한 주기는 2/1,183회(0.17%)와 0/1,121회(0.00%)였다. 네 회차 모두 100건/초와 실시간 p95 50ms를 충족했다. 2코어에서 CPU 제한은 첫 회차의 두 주기뿐이었고, 역순에서는 3코어의 실시간 p95가 0.27ms 길었다. 이 결과만으로 MySQL CPU 상한을 주된 병목으로 지목하기 어렵다. 다음 서울 실험 후보는 같은 4 vCPU 호스트에서 MySQL 상한을 2코어로 고정하고, 앱·DB·Kafka·Redis가 함께 쓸 수 있는 CPU를 2개와 4개로 바꿔 1만 건씩 비교하는 것이다. EBS·메모리·빌드를 유지하고 호스트 CPU 대기, 캠페인 수락 시간, 실시간 API p95를 함께 측정한다.
- 캠페인 40,000건과 실시간 1,246건의 DB 성공·고유 HTTP Mock 수락이 일치했고, 중복 수락·멱등 재응답·재시도·DLQ는 0건이었다. 각 회차에서 Kafka 19개 파티션의 끝과 커밋 오프셋이 일치했다. 예약 캠페인 부하 JUnit 4회를 새로 실행해 4회 통과, 0회 실패, 스킵 0회였다. 캠페인 허가는 회차당 10,000회였고 네 회차 모두 허가 횟수 검증을 통과했다. [로컬 CPU 비교](S9_SEPARATE_HOST_PREPARATION.md#로컬-공유-mysql-cpu-상한-2코어와-3코어-비교) · [검증 JSON](experiments/s9-local-shared-mysql-cpu-10k-2026-12-03.json)

## 2026-12-03 로컬 Linux의 공유 vCPU와 실시간 API 지연

- AWS 무료 플랜을 유지하고 앱·부하 발생기·Mock과 MySQL·Kafka·Redis를 한 Linux VM에서 같은 CPU 집합에 묶었다. 2→4→4→2 vCPU로 각 1만 건을 실행하고 커널의 실제 배정과 고정된 MySQL 2코어 상한을 확인했다.
- 합산 처리량은 163.99→190.08건/초(+15.90%), 발송 중 실시간 API p95는 88.69→12.93ms였다. 100건/초 초과와 발송 중 실시간 API p95 50ms 이하를 함께 충족한 회차는 2 vCPU 0/2회, 4 vCPU 2/2회였다. 앱 CPU 대기 비율은 38.80→4.83%였다.
- 캠페인 40,000건·실시간 1,225건의 DB 완료와 고유 Mock 수락이 일치했고 중복·재시도·DLQ·미처리는 0건이었다. 본 측정 JUnit은 4/4회 통과했고, 캠페인 생성 전 Redis 주소 검증으로 중단된 초기 시도 1회는 따로 기록했다. [회차별 결과](S9_SEPARATE_HOST_PREPARATION.md#로컬-linux에서-앱과-인프라가-공유하는-cpu-2개와-4개-비교) · [검증 JSON](experiments/s9-local-shared-cpuset-10k-2026-12-03.json)

## 2026-12-03 로컬 4 vCPU의 캠페인 Redis 허가 한도 비교

- 캠페인 워커 4개와 실시간 예산 800건/초를 고정하고 캠페인 예산 200→400→400→200건/초로 각 1만 건을 실행했다. 합산 수락 속도는 189.74→330.18건/초(+74.02%), 발송 중 실시간 API p95는 9.21→10.93ms였다.
- 한도별 캠페인 거절은 2,458→1,056회, 워커 일시정지는 715→355회였다. 캠페인 40,000건과 실시간 1,005건에서 DB 완료와 고유 HTTP Mock 수락이 일치했고 중복·미처리·재시도·DLQ는 0건이었다. 부하 JUnit 4/4회 통과, 스킵 0회였다. [회차별 측정](S9_SEPARATE_HOST_PREPARATION.md#로컬-4-vcpu에서-캠페인-허가-한도-200건과-400건-비교) · [검증 JSON](experiments/s9-local-four-cpu-campaign-quota-10k-2026-12-03.json)

## 2026-12-03 로컬 4 vCPU에서 캠페인 한도 1,000건/초 검증

- 4파티션·캠페인 워커 4개와 실시간 예산 800건/초를 고정했다. 캠페인 한도 400→1,000→1,000→400건/초에서 회차당 1만 건을 보냈다. 합산 수락 속도는 320.68→565.45건/초(+76.33%), 발송 중 실시간 API p95는 20.40→18.58ms였다.
- 조건별 2만 건의 캠페인 허가 거절은 920→0회, 워커의 한도 일시정지는 319→0회였다. 캠페인 40,000건과 실시간 664건의 DB 성공·고유 Mock 수락이 일치했다. 중복 수락·미처리·재시도 토픽·DLQ 레코드는 0건이었다. 부하 JUnit 4/4회 통과, 스킵 0회였다. 기본 Gradle 회귀 테스트도 새로 실행해 461개가 통과했고 실패·오류 0개, 스킵 0개였다. [회차별 결과](S9_SEPARATE_HOST_PREPARATION.md#로컬-4-vcpu에서-캠페인-허가-한도-400건과-1000건-비교) · [검증 JSON](experiments/s9-local-four-cpu-campaign-quota-400-1000-10k-2026-12-03.json)

## 2026-12-03 캠페인 워커 두 프로세스에서 총 4개·6개 컨슈머 비교

- 각 회차에 합성 1만 건을 미리 준비하고 2+2→3+3→3+3→2+2로 측정했다. 수락 속도는 234.25→249.26건/초(+6.41%), 실시간 API p95는 56.59→75.88ms였다. 두 프로세스의 실제 완료 건수는 컨슈머 4개에서 7,400건/2,600건, 6개에서 5,300건/4,700건이었다.
- 캠페인 40,000건과 실시간 885건의 DB 성공·고유 Mock 수락이 일치했다. 회차별 Kafka 21개 파티션의 마지막 오프셋까지 커밋됐고 중복 수락·미처리·재시도 토픽·DLQ는 0건이었다. 별도 부하 JUnit 네 회차가 모두 통과했다. 기본 `./gradlew --offline --console=plain test`는 `UP-TO-DATE`로 직전 회귀 461개 통과 결과를 재사용했다. [회차별 측정](S9_SEPARATE_HOST_PREPARATION.md#로컬-6파티션에서-두-워커-프로세스의-컨슈머-4개와-6개-비교) · [검증 JSON](experiments/s9-local-six-partition-two-worker-processes-10k-2026-12-03.json)

### 2026-12-03 · 캠페인 워커 예열 후 HTTP Mock 구간 계측

**캠페인 워커 JVM 두 개를 예열한 뒤 HTTP 수락 시간을 측정했다.** 각 회차에서 컨슈머 4개가 별도 캠페인 2,400건을 먼저 처리했다. 본 실험 1만 건씩 두 회의 합산 수락 속도는 471.46건/초, 발송 중 실시간 API p95는 19.77ms였다. 캠페인 한 건당 평균 HTTP 연결 풀 획득은 0.016ms, Mock의 멱등 기록 INSERT는 0.214ms, CHECKPOINT SYNC는 0.761ms였다. 본 실험 20,000건, 예열 4,800건, 실시간 303건의 DB 성공과 고유 Mock 수락이 일치했다. 다음 실험은 같은 예열·6파티션·4컨슈머에서 기본 키 배정과 기존 캠페인 묶음 균등 배정 옵션만 바꿔, 워커 간 마지막 수락 시각 차이와 실시간 API p95를 비교한다. [회차별 측정](S9_SEPARATE_HOST_PREPARATION.md#예열한-두-워커에서-http-연결과-mock-수락-시간) · [검증 JSON](experiments/s9-local-warm-worker-http-timing-10k-2026-12-03.json)

검증기가 같은 Kafka 토픽의 예열 레코드를 구분하지 못했던 첫 실행은 제외했다. 캠페인 ID별로 대조하도록 수정한 뒤 새 환경에서 두 회차를 완주했다. 기본 `./gradlew --offline --console=plain test`는 `UP-TO-DATE`였고 기존 XML에는 461개 통과, 실패·오류·건너뜀 0개가 기록돼 있다.

### 2026-12-03 · 동일 예열 후 캠페인 묶음 배정 네 회차 비교

로컬 4 vCPU에서 예열한 캠페인 워커 JVM 두 개·컨슈머 네 개로 기본 키 해시와 균등 배정을 비교했다. 워커별 마지막 Mock 수락 시각 차이는 평균 13.14초에서 8.97초로 바뀌었다. 합산 처리량은 420.68→483.25건/초, 발송 중 실시간 API p95는 22.42→25.82ms였다. 본 캠페인 40,000건·예열 9,600건·실시간 619건의 정합성을 대조했다. [회차별 결과](S9_SEPARATE_HOST_PREPARATION.md#예열-후-6개-파티션에서-캠페인-묶음-배정-비교) · [검증 JSON](experiments/s9-local-warm-campaign-routing-10k-2026-12-03.json)

새 로컬 부하 파일럿 4회가 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML 기준 461개 통과, 실패·오류·건너뜀 0개였다. 다음은 균등 배정·컨슈머 4개를 고정하고 새 로컬 요청 토픽의 파티션을 6개와 4개로 비교한다. 컨슈머가 하나씩 맡을 때의 마지막 수락 시간과 실시간 API p95를 검증한다.

### 2026-12-03 · 컨슈머별 예열을 맞춘 6파티션·4파티션 비교

로컬 4 vCPU에서 캠페인 1만 건씩 6→4→4→6 요청 파티션으로 측정했다. DB·Mock·Kafka 대조를 통과한 회차는 6파티션 1/2회, 4파티션 2/2회였다. 4파티션 두 회차의 합산 처리량은 597.76건/초, 발송 중 실시간 API p95는 20.83ms였다. 6파티션은 한 회차가 Kafka 레코드 수 검증에서 멈춰 두 회차의 합산 처리량을 확정할 수 없었다. 통과 회차의 본 캠페인 30,000건, 예열 7,200건, 실시간 409건은 고유 Mock 수락과 DB 결과가 일치했다. [회차별 측정](S9_SEPARATE_HOST_PREPARATION.md#균등-배정에서-요청-파티션-6개와-4개-비교) · [검증 JSON](experiments/s9-local-warm-campaign-partitions-10k-2026-12-03.json)

첫 시도의 DB 내부 실패 두 건은 Mock 수락 기록이 남았다. 실험 계측에서 헤더 대기 실패가 공급자의 재시도 결과를 덮는 경로를 재현·보완했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML에서 461개 통과, 실패·오류·건너뜀 0개를 확인했다. 후속 실험에서 수락 후 응답이 지연된 한 건의 재처리를 대조했다. [실험 결과](S9_SEPARATE_HOST_PREPARATION.md#6파티션에서-수락-후-응답-지연-한-건의-재시도-대조)

### 2026-12-03 · 수락된 캠페인 알림 한 건의 응답 지연과 재시도

로컬 4 vCPU·6파티션·컨슈머 4개에서 캠페인 10,000건 중 한 건의 첫 Mock 응답을 지연했다. 해당 알림은 DB 시도 2회, Kafka 재시도 레코드 1개, Mock 고유 수락 1건과 같은 수락 ID의 멱등 재응답 1회로 끝났다. 본 캠페인 10,000건·예열 2,400건·실시간 129건의 고유 수락을 확인했다. 토픽별 오프셋, MySQL 시도, Mock H2 기록은 최종 검증 전에 저장했다. 새 부하 파일럿 1개 통과. 기본 Gradle 테스트는 UP-TO-DATE였고 기존 XML 461건은 실패·건너뜀 0건이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#6파티션에서-수락-후-응답-지연-한-건의-재시도-대조) · [검증 JSON](experiments/s9-local-campaign-single-response-retry-2026-12-03.json)

응답 지연을 주입하지 않은 후속 회차를 완료했다. [대조 결과](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-6파티션의-캠페인-레코드-대조)

### 2026-12-03 · 지연을 주입하지 않은 6파티션 캠페인 재측정

지연을 주입하지 않은 로컬 6파티션 1만 건 실험에서 캠페인 요청은 예열 24묶음과 본 발송 100묶음으로 124개였고 재시도·DLQ는 모두 0개였다. 마지막 고유 Mock 수락은 18.425초(542.74건/초), 발송 중 실시간 API p95는 19.13ms(88건)였다. 두 소비자 그룹의 21개 파티션에서 최종 지연 0, 전체 Kafka 레코드 262개와 발행된 Outbox 이벤트 262개가 일치했다. MySQL과 H2의 12,538개 수락 ID를 전수 대조했다. 이전 실패 회차의 초과 레코드 3개는 이번에 재현되지 않았다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-6파티션의-캠페인-레코드-대조) · [검증 JSON](experiments/s9-local-unforced-campaign-retry-10k-2026-12-03.json)

새 Docker 파일럿 1개와 Python 대조기 테스트 3개가 통과했다. 기본 Gradle 테스트는 UP-TO-DATE였고 기존 XML 461건은 실패·오류·건너뜀 0건이었다. 같은 조건의 4파티션 회차에서 워커별 완료량과 지연을 비교했다. [비교 결과](S9_SEPARATE_HOST_PREPARATION.md#요청-4파티션과-6파티션의-워커별-완료량과-수락-시간)

### 2026-12-03 · 동일 런타임에서 4컨슈머의 캠페인 요청 파티션 비교

6→4파티션에서 워커 JVM A/B의 완료량은 6,800/3,200건에서 5,000/5,000건으로 바뀌었다. 마지막 고유 Mock 수락은 18.425초에서 17.379초로 1.046초 빨라졌고, 발송 중 실시간 API p95는 19.13ms에서 25.11ms로 5.98ms 높아졌다. 6파티션은 직전 무주입 회차의 원본을 재검증했고, 4파티션은 새로 한 번 실행했다. 4파티션 회차에서 예열·실시간을 포함한 12,530건의 수락 ID와 Kafka·Outbox 254개가 일치했다. 새 Docker 파일럿 1개와 Python 대조기 테스트 4개가 통과했다. 기본 Gradle 테스트는 UP-TO-DATE였고 기존 XML 461건은 실패·오류·건너뜀 0건이었다. [실험 비교](S9_SEPARATE_HOST_PREPARATION.md#요청-4파티션과-6파티션의-워커별-완료량과-수락-시간) · [4파티션 수치](experiments/s9-local-unforced-campaign-four-partitions-10k-2026-12-03.json)

이어 4→6 역순 두 회차를 완료했다. [역순 결과](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-요청-파티션-수를-역순으로-비교)

### 2026-12-03 로컬 예약 캠페인 4→6파티션 역순 검증

캠페인 워커 JVM 2개·총 컨슈머 4개를 고정하고 요청 4파티션과 6파티션으로 1만 건씩 보냈다. 4파티션의 워커별 완료는 5,000/5,000건, 마지막 고유 Mock 수락은 12.548초(796.93건/초), 발송 중 실시간 API p95는 10.80ms(61건)였다. 6파티션은 6,800/3,200건, 14.349초(696.91건/초), 17.48ms(69건)였다.

정순 원본 두 회차를 함께 대조했다. 4파티션은 두 순서 모두 마지막 수락이 빨랐고 합산 수락 속도가 9.51% 높았다. 실시간 API p95의 우열은 실행 순서에 따라 바뀌었다. 네 회차에서 50,098개의 DB·Mock 수락 ID와 Kafka·Outbox 994개가 일치했다. 유실·중복 수락·재시도·DLQ는 0건이었다. 새 부하 JUnit 2개와 Python 대조기 테스트 4개가 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`로 기존 461개 통과 결과를 재사용했다. 실험 전용 컨테이너와 네트워크는 0개였다.

후속 실험에서 파일 저장형 Mock의 직접 수락 속도를 측정했다. [직접 호출 결과](S9_SEPARATE_HOST_PREPARATION.md#파일-저장형-http-mock-직접-호출-1만-건) [회차별 표](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-요청-파티션-수를-역순으로-비교) · [결과 JSON](experiments/s9-local-unforced-campaign-partitions-reverse-10k-2026-12-03.json)

### 2026-12-04 파일 저장형 HTTP Mock 직접 호출 1만 건

직전 4파티션 비교의 계측 런타임과 Linux CPU 0–3을 사용해 두 JVM이 각 두 요청까지 동시에 보냈다. 본 캠페인 1만 건의 95% 고유 수락은 5.739초, 마지막 수락은 6.020초(1,661.08건/초)였다. 앞선 전체 경로 두 회차의 합산 수락 속도는 668.28건/초였다.

직접 호출 p95는 연결 풀 획득 0.010ms, Mock 수락 잠금 대기 1.521ms, 파일 동기화 0.707ms였다. 예열 2,400건을 포함해 응답과 다시 연 H2 파일의 알림·수락 ID 12,400쌍이 모두 일치했다. 누락·중복 수락·멱등 재응답·HTTP 오류는 0건이었다. 전용 컨테이너는 정리됐고 HTTP 회귀 테스트 29개를 새로 실행해 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였다.

후속 실험에서 전체 경로의 동시 HTTP 호출 수와 워커 DB 처리 시간을 함께 측정했다. [동시 호출 계측](S9_SEPARATE_HOST_PREPARATION.md#캠페인-http-동시-호출과-워커-db-트랜잭션) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#파일-저장형-http-mock-직접-호출-1만-건) · [검증 JSON](experiments/s9-local-direct-mock-10k-2026-12-04.json)

### 2026-12-04 캠페인 HTTP 동시 호출과 워커 DB 트랜잭션

로컬 Docker에서 준비된 캠페인 10,000건을 요청 4파티션·워커 JVM 2개·총 컨슈머 4개로 보냈다. 예약부터 고유 Mock 수락까지 첫 건은 0.190초, 95%는 16.198초, 마지막은 16.955초(589.81건/초)였다. 실시간 API p95는 29.35ms(발송 중 80건)였다. 캠페인 HTTP 호출 0·1·2·3·4개로 보낸 시간은 각각 1.875·3.428·4.466·4.214·2.971초였다.

호출이 0개일 때 워커 DB 구간과 겹친 시간은 1.782초(95.05%)였다. 허가 후 선점 2,000회에서 SQL 실행 누적 5.398초, JDBC 커밋 4.099초를 썼다. 결과 저장 2,001회에서는 각각 4.841초와 3.931초를 썼다. 두 JVM은 5,000건씩 완료했고, 예열·실시간을 포함한 DB와 Mock의 수락 ID 12,530쌍이 일치했다. 유실·중복 수락·재시도·DLQ·최종 Kafka 지연은 모두 0이었다.

부하 JUnit 1개, JDBC 계측 회귀 테스트 11개, Python 구간 집계·정합성 테스트 8개를 새로 실행해 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML 461개에서 실패·오류·건너뜀은 0개였다. 종료 후 전용 컨테이너와 네트워크는 0개였다. [상세 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-http-동시-호출과-워커-db-트랜잭션) · [검증 JSON](experiments/s9-local-campaign-http-concurrency-db-10k-2026-12-04.json)

### 2026-12-04 캠페인 성공 결과 SQL 4종의 실행 시간

4파티션·4컨슈머에서 1만 건을 한 번 보냈다. 두 워커에서 SQL을 각 종류당 5,000회씩 기록했다. 두 워커 모두 알림 상태 갱신의 누적 시간이 가장 길었다. 전체 결과 저장 SQL 3.091초 중 상태 갱신에 1.007초(32.56%), 시도 이력 갱신에 0.832초(26.91%)를 썼다. 별도로 JDBC 커밋 2,008회에 누적 3.032초가 걸렸다. 예약부터 95% Mock 수락까지는 11.744초, 마지막까지 12.500초(800.03건/초)였고 발송 중 실시간 API p95는 12.19ms(61건)였다.

예열 2,400건·실시간 111건을 포함한 수락 ID 12,511쌍과 Outbox·Kafka 이벤트 235개가 일치했다. 중복 수락·추가 시도·DLQ는 0건이었고 19개 파티션 모두 최종 오프셋이 일치했다. 부하 JUnit 1개, 현재 소스의 JDBC 회귀 테스트 11개, Python 테스트 10개를 새로 실행해 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였다. 결과 저장 SQL의 횟수·누적 시간·평균·p50/p95/p99를 두 워커의 원시 구간과 대조했고 전용 컨테이너와 네트워크는 모두 정리했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-성공-결과를-저장하는-네-sql) · [검증 JSON](experiments/s9-local-campaign-result-sql-10k-2026-12-04.json)

## 2026-12-04 캠페인 성공 결과의 조건부 갱신과 로컬 1만 건 네 회차

캠페인 워커에 성공 상태와 소유권 토큰을 한 번의 조건부 갱신으로 확인하는 옵션을 추가했다. 오래된 토큰과 잘못된 이력 갱신에서 결과 트랜잭션이 롤백되고, 미완료 레코드의 Kafka 오프셋이 전진하지 않는 것을 MySQL·Kafka로 검증했다.

기존→변경→변경→기존으로 1만 건씩 보낸 결과, 변경 시 결과 SQL은 대상당 4회에서 3회가 됐다. 마지막 수락은 각 13.612초·16.534초·17.536초·19.139초였고, 합산 속도는 기존 610.67건/초, 변경 587.02건/초였다. 50,113개 수락 ID를 전수 대조했고 재시도·중복 수락·최종 Kafka lag는 모두 0이었다. 처리량 차이의 방향이 두 비교에서 바뀌어 기본값을 유지한다. 작업 트리에서 기본 Gradle 테스트 465개를 24분 19초 동안 새로 실행해 모두 통과했다. 기존 미커밋 변경을 제외한 커밋 대상 소스에서도 MySQL·Kafka 실패 경계 8개가 통과했다. 두 실행 모두 실패·오류·건너뜀은 0개였다. 별도 부하 JUnit 4개와 Python 집계 테스트 11개도 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-성공-결과의-조건부-갱신-비교) · [검증 JSON](experiments/s9-local-guarded-campaign-result-update-10k-2026-12-04.json)

## 2026-12-04 기존 발송 경로의 Mock 처리 시간과 CPU 대기

기존 워커 방식·4파티션·4컨슈머를 고정하고 로컬에서 1만 건씩 네 번 발송했다. 모든 워커 HTTP 호출과 Mock 세부 구간, 발송 중 앱·MySQL cgroup의 CPU 대기를 함께 대조했다. 가장 빠른 회차와 가장 느린 회차에서 평균 HTTP 왕복은 2.441ms와 7.175ms, Mock 서블릿은 2.209ms와 5.644ms였다. 앱 CPU 대기는 13.11%와 40.11%였고 MySQL CPU 한도에 걸린 횟수는 0회였다.

발송 중 실시간 API p95 기준은 2/4회 충족했다. 4회차는 마지막 수락까지 11.766초, 849.94건/초, 실시간 API p95 10.36ms였다. 1만 건을 12초 안에 수락하고 실시간 API p95를 50ms 이하로 유지한 회차는 1/4회였다. 합산 수락 속도는 438.91건/초였다. 예열·실시간을 포함한 수락 ID 50,179쌍이 일치했고 추가 시도 2건, 기존 수락 ID 재응답 2회, 유실·중복 수락·최종 Kafka lag 0건이었다. 새 JUnit 부하 실험 4회와 Python 검증 테스트 15개가 통과했다. 기본 Gradle 테스트는 `UP-TO-DATE`였고 기존 XML에 기록된 465개는 실패·오류·건너뜀 0개였다. 실험 컨테이너와 네트워크를 정리했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#기존-발송-경로에서-mock-처리와-cpu-대기) · [검증 JSON](experiments/s9-local-campaign-http-cpu-10k-2026-12-04.json)

## 2026-12-04 Mock과 캠페인 워커의 CPU 대기 분리 계측

실제 Mock과 두 워커 JVM을 각 cgroup으로 분리해 로컬 합성 캠페인 1만 건을 기존→분리→분리→기존으로 비교했다. 첫 분리 회차에서 Mock의 메모리 상한 이벤트가 관측돼 총 2GiB 안에서 Mock에 128MiB를 더 배정하고 두 번 추가 실행했다. 1만 건 두 회씩 합산한 처리량은 기존 790.60건/초, 분리 256MiB 838.81건/초, 추가 분리 384MiB 799.26건/초였다. 같은 세 조건의 발송 중 실시간 API p95는 12.83ms, 15.26ms, 16.10ms였다.

예열·실시간을 포함해 MySQL과 Mock 파일 원장의 수락 ID 75,058쌍이 일치했다. 추가 발송 시도는 0건, 기존 수락 ID 재응답은 0회였고 유실·중복 수락·최종 Kafka lag는 0건이었다. 부하 JUnit 6회와 Python 검증 19개를 새로 실행했다. 다음은 4 vCPU와 파일 동기화를 유지하고 같은 발송 구간의 Mock 익명 메모리·파일 캐시·소켓 메모리, 페이지 회수량과 메모리 대기 시간을 측정해 상한에 도달한 이유를 확인하는 것이다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock과-캠페인-워커의-cpu-대기-분리-계측) · [검증 JSON](experiments/s9-local-isolated-role-cpu-10k-2026-12-04.json)

## 2026-12-04 Mock 발송 구간 메모리와 페이지 회수

1만 건 두 회씩 합산한 수락 속도는 256MiB 451.54건/초, 384MiB 573.88건/초였다. 같은 조건에서 발송 중 실시간 API의 합산 p95는 각각 49.74ms와 25.91ms였다. 상한 이벤트가 난 짧은 구간의 익명 메모리 중앙값은 256MiB 두 회차에서 239.7·249.1MiB였다. 같은 구간의 파일 캐시 중앙값은 11.4·0.3MiB였고 발송 종료 시 스왑은 107.1·81.5MiB였다. 384MiB 두 회차에서는 스왑이 전 표본에서 0이었고 직접 회수량도 159.8–179.8MiB로 줄었다. 마지막 256MiB 회차가 네 회차 중 가장 빨라 발송 시간에는 메모리 여유 외의 요인도 살펴볼 필요가 있다.

측정 캠페인 40,000건, 예열 9,600건, 실시간 561건을 합쳐 MySQL과 H2의 수락 ID 50,161쌍이 일치했다. 추가 시도 0건, 같은 수락 ID 재응답 0회였고 유실·중복 수락·DLQ·최종 Kafka lag는 모두 0건이었다. 다음은 Mock 384MiB와 H2 파일 동기화를 고정하고 이번 메모리 계측을 끔→켬→켬→끔 순서로 비교해 계측이 수락 시간에 미치는 영향을 확인하는 것이다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리-상한과-직접-페이지-회수) · [검증 JSON](experiments/s9-local-mock-memory-10k-2026-12-04.json)

## 2026-12-04 384MiB 고정 Mock 메모리 계측 비교

각 조건 2회씩 합산하면 평균 수락 속도는 계측 끔 797.59건/초, 켬 694.78건/초였다. 발송 중 실시간 API의 합산 p95는 각각 15.63ms(121건)와 34.21ms(135건)였다. 첫 비교에서는 계측을 켠 회차가 마지막 수락까지 1.816초(14.12%) 더 걸렸고, 순서를 뒤집은 비교에서도 1.894초(15.51%) 더 걸렸다. 두 조건을 각각 두 번 측정한 로컬 결과다. 1만 건 마지막 수락 12초 이내와 실시간 API p95 50ms 이내를 함께 충족한 횟수는 끔 0/2회, 켬 0/2회였다.

측정 캠페인 40,000건, 예열 9,600건, 실시간 456건의 MySQL 발송 기록과 H2 수락 ID 50,056쌍이 일치했다. 추가 발송 시도는 0건, 같은 수락 ID 재응답은 0회였고 유실·중복 수락·최종 실패(DLQ)·최종 Kafka lag는 0건이었다. 다음은 Mock 384MiB에서 시작·종료 경계만 계측하는 조건을 추가해, 100ms 주기 수집에 따른 수락 시간 차이를 같은 1만 건으로 따로 측정하는 것이다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#384mib-고정-mock-메모리-계측-비교) · [검증 JSON](experiments/s9-local-mock-memory-toggle-10k-2026-12-04.json)

## 2026-12-05 Mock 메모리의 100ms 주기 수집 비교

조건별 두 회차를 합친 수락 속도는 경계만 669.89건/초, 주기 수집 추가 712.59건/초였다. 각 조건의 실시간 API 합산 p95는 19.24ms(141건), 19.76ms(134건)였다. 100ms 수집을 켠 회차가 인접한 비교에서 각각 0.947초와 0.842초 빨랐다. 같은 설정을 반복했을 때도 4.60~4.71초 차이가 나서 주기 수집 자체의 속도 효과를 확정하기는 어렵다. 1만 건 마지막 수락 12초 이내와 실시간 API p95 50ms 이내를 함께 통과한 회차는 경계만 0/2회, 주기 수집 추가 1/2회였다.

캠페인 40,000건, 예열 9,600건, 실시간 475건을 포함해 MySQL 발송 기록과 H2 원장의 수락 ID 50,075쌍이 일치했다. 추가 발송 시도 0건, 동일 수락 ID 재응답 0회였고 유실·중복 수락·DLQ·최종 Kafka lag는 0건이었다. 다음은 캠페인 워커가 Redis 허가 전에 수행하는 DB 상태 확인을 단건과 최대 5건 묶음으로 비교하는 것이다. 대상별 Redis 허가와 실제 선점 때의 소유권 재검증은 두 조건에 공통으로 적용한다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리의-100ms-주기-수집-비교) · [검증 JSON](experiments/s9-local-mock-memory-boundaries-10k-2026-12-05.json)

## 2026-12-05 Redis 허가 전 DB 상태 확인 묶음 비교

캠페인 2만 건씩 합산하면 허가 전 DB 커밋은 20,030회에서 4,037회로 79.8% 줄었다. 단건·묶음의 수락 속도는 각각 802.08·813.83건/초였다. 마지막 수락 12초 이내와 발송 중 실시간 API p95 50ms 이내를 함께 만족한 횟수는 단건 0/2회, 묶음 1/2회였다. 두 조건의 합산 처리량 차이는 +1.47%였고 순서를 바꾸자 마지막 수락 시간 차이의 방향도 바뀌었다. 묶음 확인은 선택 옵션으로 유지한다.

측정 캠페인 40,000건·예열 9,600건·실시간 438건의 MySQL 발송 기록과 H2 수락 ID 50,038쌍이 일치했다. 발송 시도 50,038건, 기존 수락 ID 재응답 0회였다. 유실·중복 수락·DLQ·최종 Kafka lag는 모두 0건이었다. 다음은 같은 로컬 4파티션·4컨슈머에서 10만 건씩 단건과 묶음을 비교해 마지막 수락 120초와 실시간 API p95 50ms를 함께 충족하는지 검증하는 것이다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-워커의-redis-허가-전-db-상태-확인) · [검증 JSON](experiments/s9-local-campaign-precheck-10k-2026-12-05.json)

## 2026-12-05 예약 캠페인 10만 건 허가 전 DB 확인 비교

단건의 마지막 수락은 120.480초, 발송 중 실시간 API p95는 9.47ms였다. 최대 5건 묶음은 각각 129.598초와 11.00ms였다. 두 회차 모두 두 기준을 함께 충족하지 못했다. 허가 전 DB 커밋은 100,362회에서 20,278회로 79.8% 줄었다.

측정 캠페인 200,000건, 예열 4,800건, 실시간 1,314건의 MySQL 발송 ID·공급자 수락 ID가 H2 수락 원장의 206,114쌍과 일치했다. 발송 시도는 206,114회, 기존 수락 ID 재응답은 0회였다. Outbox 이벤트 3,362개를 Kafka 레코드와 대조했고 재발행은 0회였다. 두 회차에서 유실·중복 수락·DLQ는 0건이었고, 19개 파티션 모두 마지막 커밋 오프셋이 끝 오프셋과 일치했다. 다음 비교는 같은 10만 건을 최대 5건 묶음 → 단건 역순으로 실행해 처리량과 API 지연이 재현되는지 확인한다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#허가-전-db-확인-방식별-예약-캠페인-10만-건) · [측정 결과](experiments/s9-local-campaign-precheck-100k-2026-12-05.json)

## 2026-12-05 예약 캠페인 10만 건 허가 전 DB 확인 역순 검증

역순 첫 회차인 묶음의 마지막 수락은 115.782초, 발송 중 실시간 API p95는 8.37ms였다. 같은 조건에서 재측정한 단건은 각각 252.264초와 28.20ms였다. 마지막 수락 120초와 실시간 API p95 50ms를 함께 충족한 회차는 완주한 역순 회차 중 1/2회, 정순을 포함하면 단건 0/2회, 묶음 1/2회였다. 정순에서 묶음의 마지막 수락은 단건보다 9.118초 늦었다. 역순에서는 묶음이 단건보다 136.482초 빨랐다.

역순 단건 첫 시도는 실시간 API 클라이언트의 5초 타임아웃으로 중단됐다. 마지막 워커 표본은 예약 후 147.937초에 73,804건 완료였고, 중단 전 응답이 기록된 실시간 요청은 710건이었다. 종료 시 Mock 검증기가 수락 시각이 비어 있는 대상을 함께 정렬하다 예외를 내 마지막 수락과 전체 구간 p95는 미확정이다. 새 컨테이너에서 같은 5초 타임아웃과 자원 설정으로 단건 10만 건을 재측정했다.

완주한 역순 두 회차의 캠페인 200,000건, 예열 4,800건, 실시간 1,800건에서 MySQL과 HTTP Mock의 수락 ID 206,600쌍이 일치했다. 발송 시도 206,611회, 기존 수락 ID 재응답 11회, 유실·중복 수락 0건이었다. Outbox 이벤트 3,859개를 Kafka와 대조했고 재발행은 0회, DLQ는 0건이었다. 두 회차 모두 19개 파티션의 최종 지연이 0이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-10만-건의-허가-전-db-확인-역순-비교) · [역순 측정 자료](experiments/s9-local-campaign-precheck-reverse-100k-2026-12-05.json)

### 2026-12-05 실시간 API 타임아웃 시 Mock 수락 기록 보존

로컬 4파티션·4컨슈머에서 준비한 10만 건 중 실시간 API가 5초 뒤 타임아웃될 때까지 Mock이 수락한 캠페인 알림은 2,138건이었다. 마지막 수락은 `2026-12-04T17:51:26.041578462Z`였다. 영수증 2,138건을 대조했고 타임아웃 이후 2건은 제외했다. 시작 전 타임아웃은 0건·마지막 시각 없음으로 기록됐고 정상 대조 1만 건은 완주했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#실시간-api-타임아웃-시점의-캠페인-수락-기록)

### 2026-12-05 타임아웃 주입 없는 10만 건 정순 재측정

단건의 마지막 수락은 167.224초, 실시간 API p95는 15.76ms였다. 최대 5건 묶음의 마지막 수락은 138.289초, 실시간 API p95는 13.67ms였다. 두 회차 모두 완주했고 두 기준을 함께 충족한 회차는 0/2회였다. 부분 수락 기록 파일은 두 회차 모두 생성되지 않았다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#타임아웃-주입-없이-재측정한-예약-캠페인-10만-건) · [측정 자료](experiments/s9-local-campaign-precheck-repeat-100k-2026-12-05.json)

### 2026-12-06 Mock 메모리 상한과 예약 캠페인 10만 건 수락 시간

예약 캠페인 10만 건을 네 번 실행했다. 384MiB 두 회차의 마지막 수락은 196.752초와 141.337초, 768MiB에서는 193.631초와 117.232초였다. 실시간 API p95는 11.55~23.81ms였고 두 목표를 함께 충족한 회차는 1/4회였다. 캠페인 400,000건을 포함해 수락 ID 412,891쌍을 대조했고 유실·중복 수락·DLQ·최종 Kafka lag는 0이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리-상한과-예약-캠페인-10만-건-수락-시간) · [측정 자료](experiments/s9-local-campaign-mock-memory-100k-2026-12-06.json)

### 2026-12-06 예약 캠페인 10만 건의 구간별 영수증 쓰기와 워커 커밋

- 4개 컨슈머가 캠페인 10만 건을 처리했다. Mock은 768MiB, 허가 전 확인·선점·결과 처리는 최대 5건 묶음이었다. 95% 수락 184.831초, 마지막 수락 201.196초, 실시간 API p95 18.70ms를 측정했다.
- 첫 4만 건과 뒤 6만 건을 비교하면 Mock의 직렬 영수증 쓰기가 건당 0.750→2.181ms, MySQL 선점 커밋이 회당 1.172→3.718ms, 결과 커밋이 1.093→4.260ms였다. 뒤 6만 건의 153.578초 중 직렬 영수증 쓰기에 누적 130.843초가 걸렸다.
- 자연 발생 HTTP 타임아웃 2건이 각각 같은 수락 ID로 복구됐다. 캠페인 유실·추가 수락 0건, 최종 lag와 DLQ 모두 0건이었다. 부하 JUnit 1개와 Python 테스트 42개를 새로 실행해 통과했고, 기본 Gradle 테스트는 캐시 상태였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-10만-건의-구간별-영수증-쓰기와-워커-커밋) · [구간별 측정 자료](experiments/s9-local-campaign-receipt-commit-segments-100k-2026-12-06.json)

### 2026-12-06 캠페인 10만 건의 구간별 파일 동기화와 I/O 대기

- 직전과 같은 로컬 4파티션·4컨슈머·Mock 768MiB에서 합성 캠페인 10만 건을 발송했다. 첫 4만 건은 843.3건/초, 뒤 6만 건은 388.4건/초였다. 마지막 수락 201.923초, 실시간 API p95 16.89ms였다.
- H2 영수증 파일 동기화 100,944회, MySQL redo 로그 119,808회·바이너리 로그 46,205회·InnoDB 데이터 파일 7,197회를 계측했다. 첫 4만 건과 뒤 6만 건의 Linux I/O 대기 비율은 Mock 1.59→11.60%, MySQL 5.70→12.67%였다.
- 타임아웃 재시도 2건은 기존 영수증으로 복구했다. 전체 수락 ID 103,397쌍 일치, 캠페인 유실·추가 수락·DLQ·최종 lag 0건이었다. 부하 JUnit 1개와 Python 테스트 45개를 새로 실행했고 기본 Gradle 테스트는 캐시 상태였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-10만-건의-구간별-파일-동기화와-i/o-대기) · [구간별 I/O 측정 자료](experiments/s9-local-campaign-file-io-100k-2026-12-06.json)

### 2026-12-06 캠페인 10만 건의 단건 및 묶음 영수증 동기화

- 4파티션·4컨슈머·Mock 768MiB에서 단건→최대 5건 순서로 10만 건씩 발송했다. 마지막 수락은 135.935→135.809초, 실시간 API p95는 19.38→15.58ms였다. 120초·50ms 동시 충족은 0/2회였다.
- 발송 중 캠페인과 실시간 요청의 영수증 동기화는 각각 100,647회와 46,557회였다. 각 회차에서 캠페인 100,000건을 모두 확인했다. 예열·실시간을 포함해 MySQL 발송 기록과 Mock 영수증이 단건 103,097쌍, 묶음 103,099쌍 일치했다. 캠페인 유실과 추가 수락, 최종 Kafka lag와 DLQ는 각각 0건이었다. 발송 중 멱등 재응답은 각각 0건과 0건이었다.
- 부하와 같은 4 CPU·768MiB 및 Temurin 21 JRE의 Linux 컨테이너에서 클라이언트가 마지막 202 응답을 읽고 단건 2.091ms, 묶음 4.392ms 뒤에 SIGKILL을 보냈다. 부하 실행과 별개인 재시작 검증에서만 응답에 완료한 동기화 카운터를 실어, 종료 직전 다섯 영수증이 실제로 한 그룹에 저장된 것을 확인했다. 같은 파일로 새 JVM을 시작해 재시도 전 각각 1건과 5건이 이미 저장돼 있음을 확인했다. 재시도 1/1건과 5/5건이 최초 영수증 ID와 일치했고 재시작 뒤 신규 수락은 모두 0건이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-10만-건의-단건-및-묶음-영수증-동기화) · [측정 자료](experiments/s9-local-campaign-receipt-sync-100k-2026-12-06.json)

### 2026-12-07 영수증 동기화 역순 비교와 묶음 대기 및 워커 커밋

- 로컬 Docker 4 CPU, 캠페인 4파티션·4컨슈머, Mock 768MiB에서 최대 5건→단건 순서로 각각 10만 건을 실측했다. 예약부터 마지막 고유 수락까지 160.532초와 139.430초, 발송 중 실시간 API p95는 14.29ms와 20.89ms였다. 120초·50ms 동시 충족은 0/2회였다.
- H2 동기화는 묶음 48,196회와 단건 100,666회였다. 묶음의 영수증당 수집 대기는 평균 1.015ms였다. 마지막 1만 건에서 워커가 발송을 선점한 뒤의 JDBC 커밋은 5.408ms와 2.542ms, 결과 커밋은 5.659ms와 2.372ms였다. 직전 정순의 마지막 수락 차이는 0.126초, 이번 역순은 21.103초였다.
- 각 회차에서 캠페인 10만 건을 고유 수락했다. 예열·실시간을 포함해 MySQL 발송 기록과 Mock 영수증이 103,222쌍과 103,116쌍 일치했고 캠페인 누락·추가 수락·최종 Kafka lag·DLQ는 각각 0이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#영수증-동기화-역순-비교와-묶음-대기-및-워커-커밋) · [측정 자료](experiments/s9-local-campaign-receipt-sync-reverse-100k-2026-12-07.json)

### 2026-12-07 영수증 동기화 정순 재측정과 마지막 3만 건의 저장 지연

- 직전과 동일한 계측으로 로컬 캠페인 4파티션·4컨슈머, Mock 768MiB에서 단건→최대 5건 묶음 순으로 각각 10만 건을 발송했다. 마지막 고유 수락은 285.563초와 155.793초, 실시간 API p95는 37.00ms와 20.26ms였다. 두 기준(120초·50ms) 동시 충족은 0/2회였다.
- 앞 7만 건 대비 뒤 3만 건의 Mock 쓰기·MySQL 선점 커밋·결과 커밋 평균은 단건에서 각각 1.61·1.77·3.03배, 묶음에서 1.65·1.72·1.68배였다. 직전 역순에서도 세 지표가 함께 올랐다. 이번 단건은 뒤 세 구간이 50.217→35.931→30.234초, 묶음은 12.031→18.686→23.144초였다.
- 이번 두 회차 모두 캠페인 100,000건을 고유 수락했다. 단건의 HTTP 타임아웃 후 재시도 6건은 기존 영수증을 돌려받았고, 캠페인 누락·추가 수락 및 최종 Kafka lag·DLQ는 각각 0이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#영수증-동기화-정순-재측정과-마지막-3만-건의-저장-지연) · [측정 자료](experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json)

### 2026-12-07 워커 없는 로컬 HTTP Mock 10만 건 직접 발송

- Mac의 로컬 Linux Docker에서 워커 없이 HTTP Mock 직접 호출을 1회 실행했다. 두 JVM에 발송기 두 개씩, Mock 768MiB·영수증 최대 5건·수집 대기 1ms였다. 예열 2,400건 뒤 본 발송 10만 건의 95%를 97.531초, 마지막 건을 102.785초에 수락했다.
- 완료한 H2 동기화는 44,978회, 실제 묶음은 평균 2.22건이었다. 앞 7만 건과 뒤 3만 건 사이 동기화 평균은 0.574→0.657ms/회(+14.4%), 쓰기 평균은 0.874→1.030ms/영수증(+17.9%)였다. 1만 건마다 수락 시간, 동기화 횟수·시간 및 실제 크기별 분포를 기록했다.
- 정상 종료 후 다시 연 H2에서 요청 ID와 응답 영수증 ID 102,400쌍이 모두 일치했다. 누락·중복 수락·멱등 재응답·HTTP 오류는 0건이었다. 최종 목표(100만 건 20분)에 필요한 833.33건/초와 비교해 직전 전체 경로는 641.88건/초로, 처리량을 29.8% 높여야 한다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#워커-없는-로컬-http-mock-10만-건-직접-발송) · [측정 자료](experiments/s9-local-direct-mock-100k-2026-12-07.json)

### 2026-12-07 직접 HTTP 발송과 워커 MySQL 커밋 동시 실행

- 같은 로컬 CPU 4개, 동시 직접 HTTP 4개와 768MiB Mock에서 JDBC 세션 네 개로 실제 선점·결과 트랜잭션을 병행했다. 사전 저장과 예열 2,400건을 마친 뒤 실행한 10만 건의 수락 시간은 95% 142.430초, 마지막 151.289초였다. 모든 1만 건 구간에 선점과 결과 커밋이 모두 있었다.
- 직전 단독 실험의 원시 추적도 재집계했다. 마지막 3만 건은 32.621→53.710초(+21.089초), H2 동기화 평균은 0.657→2.231ms/회였다. 병행 회차의 MySQL 선점·결과 커밋도 앞 구간 평균 2.545·2.598ms에서 후반 3.895·3.998ms로 늘었다.
- HTTP 응답과 다시 연 H2 원장, MySQL의 완료·시도 기록이 예열 포함 102,400건 일치했다. 재응답·유실·중복은 0건이었다. 로컬 실험 자원을 모두 정리했고 Python 분석 테스트 59개가 통과했다. Gradle 기본 테스트는 기존 결과를 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#직접-http-발송과-워커-mysql-커밋-동시-실행) · [측정 자료](experiments/s9-local-direct-mock-mysql-100k-2026-12-07.json)

### 2026-12-07 직접 HTTP 역순 비교에서 본 파일 동기화와 CPU 대기

- 로컬 CPU 4개와 동시 HTTP 호출 4개, Mock 768MiB에서 MySQL 병행→단독으로 각각 10만 건을 실측했다. 전체 수락은 병행 143.601초·단독 115.581초, 마지막 3만 건은 병행 60.396초·단독 35.341초였다. 정순과 역순 모두 병행 회차의 후반이 21초 이상 길었다.
- 뒤 3만 건 H2 파일 동기화 평균은 단독 0.775ms·병행 2.789ms였다. 병행 회차의 앞 7만→뒤 3만 건에서 Mock·MySQL의 I/O 대기는 각각 2.87→7.48%, 7.83→14.97%로 늘고 CPU 대기는 4.24→1.81%, 4.68→2.64%로 줄었다.
- 완료한 두 회차의 H2 영수증 204,800쌍과 병행 회차 MySQL 102,400건이 일치했다. 첫 중단 시도는 성공 응답 하한 60,274건만 확인했다. 중단 시각까지 수락 기록을 보존하도록 보완해 별도 4건 재현으로 검증했다. Python 분석 테스트 62개 통과, Gradle 기본 테스트는 기존 결과 재사용, 실험 자원 정리까지 확인했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#직접-http-역순-비교에서-본-파일-동기화와-cpu-대기) · [구간별 측정 자료](experiments/s9-local-direct-mock-mysql-reverse-100k-2026-12-07.json)

### 2026-12-07 H2 영수증 쓰기 계층과 전용 볼륨 교차 비교

로컬에서 동시 직접 HTTP 4개, Mock 768MiB, 영수증 최대 5건·1ms, 워커의 MySQL 5건 커밋을 고정하고 쓰기 계층 → 전용 볼륨 → 전용 볼륨 → 쓰기 계층으로 10만 건씩 완료했다. 마지막 수락은 156.430 / 133.016 / 154.400 / 160.238초였다. 전용 볼륨은 전체에서 23.414초·5.838초 빨랐지만 뒤 3만 건은 정순 +10.846초, 역순 −1.135초로 방향이 달랐다. 두 저장소의 쓰기 카운터는 네 회차 모두 같은 VM 장치에 집계됐다.

마지막 쓰기 계층 순번은 처음 두 번 HTTP 시간 초과로 중단돼 23,144건·68,647건과 마지막 수락 시각을 보존했다. 완료한 네 회차에서만 HTTP·H2·MySQL 영수증 409,600쌍과 본 발송 커밋 160,000회를 대조했다. 누락·중복 수락 0건, 120초 충족 0/4회였다. Python 분석 테스트 65개 통과, Gradle 기본 테스트 결과 재사용, 로컬 실험 자원 정리를 확인했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#h2-영수증-쓰기-계층과-전용-볼륨-교차-비교) · [구간별 측정 자료](experiments/s9-local-h2-receipt-storage-100k-2026-12-07.json)

### 2026-12-07 HTTP 시간 초과 전후의 H2 동기화와 MySQL 로그 및 VM 디스크 대기

로컬 직접 HTTP 4개, Mock 768MiB, H2 쓰기 계층과 워커 MySQL 커밋 부하에서 요청별 시간 초과 진단을 추가했다. 응답 1건을 2초 보류한 재현은 5,114건에서 중단됐다. 같은 조건의 무주입 두 회차는 218건과 59,267건에서 중단됐고 세 회차 모두 마지막 수락 시각을 보존했다. 두 번째 무주입 회차는 실패 요청과 H2 동기화가 967.8ms 겹쳤다. 그중 MySQL 리두·바이너리 로그 동기화까지 겹친 구간이 최소 692.2ms였다. 실패 요청과 H2 동기화 스레드는 달랐고 영수증 묶음 안에서 기다린 시간은 후속 확인 대상이다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#http-시간-초과-전후의-h2-동기화와-mysql-로그-및-vm-디스크-대기) · [측정 자료](experiments/s9-local-direct-timeout-io-2026-12-07.json)

### 2026-12-07 실패 요청의 영수증 묶음과 저장소 잠금 대기

Mock 직접 발송에서 실패 요청의 묶음 번호·작성자 스레드·저장소 잠금 대기를 수집했다. 지연 없는 10만 건 세 회차의 마지막 수락은 146.390초·125.282초·114.379초였다. 세 회차 모두 캠페인 10만 건과 예열 2,400건이 H2·HTTP·MySQL에서 일치했다. 저장 후 HTTP 응답을 보류한 대조에서는 실패 호출 중 996.1ms가 저장 뒤에 있었다. 체크포인트를 보류한 별도 대조에서는 세 HTTP 호출이 1초 제한을 넘었고, 재시도 세 건이 기존 영수증을 반환했다. 이전 자연 시간 초과의 개별 요청과 묶음 간 인과관계는 이번에 재현되지 않았다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#실패-요청의-영수증-묶음과-저장소-잠금-대기) · [측정 자료](experiments/s9-local-direct-receipt-wait-2026-12-07.json)

### 2026-12-07 전체 발송 경로에서 느린 HTTP 요청과 영수증 묶음 대조

로컬 4파티션·4컨슈머, Mock 768MiB, 영수증 최대 5건·수집 대기 1ms로 10만 건씩 세 번 완료했다. 마지막 수락은 198.219·175.768·215.030초, 동시 실시간 p95는 20.27·16.00·34.31ms였다. 두 계측 회차에서 가장 느린 캠페인 HTTP 요청을 각 10건씩 전체 영수증 기록과 대조했다. 기준을 포함한 총 310,100쌍의 영수증이 일치했고 대상 유실·추가 영수증·종료 시 Kafka lag는 0이었다. 최종 회차의 HTTP 타임아웃 3건은 각각 한 번 재시도해 기존 영수증을 받았다. 진단 파일 저장을 실패시킨 별도 시험에서도 실제 HTTP 202 한 건과 마지막 수락 시각을 보존했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#전체-발송-경로에서-느린-http-요청과-영수증-묶음-대조) · [측정 자료](experiments/s9-local-campaign-slow-receipts-100k-2026-12-07.json)

### 2026-12-07 전체 발송 경로에서 H2 영수증 저장 위치 교차 비교

로컬 4파티션·4컨슈머, Mock 768MiB에서 H2 쓰기 계층 → 전용 볼륨 → 전용 볼륨 → 쓰기 계층 순서로 10만 건씩 보냈다. 실제 H2 파일 마운트를 확인했고 네 회차의 마지막 수락은 202.066·140.638·125.375·130.928초, 실시간 API p95는 16.53·12.54·9.80·12.08ms였다. 후반 3만 건씩을 합쳐 비교하면 영수증당 H2 쓰기는 쓰기 계층 2.095ms와 전용 볼륨 1.222ms, MySQL 선점 커밋은 2.586ms와 1.496ms, 결과 커밋은 4.173ms와 1.546ms였다. 전용 볼륨은 두 비교에서 각각 61.428초와 5.553초 빨랐다. 실시간 기준은 네 번 모두 충족했고 캠페인 120초를 충족한 회차는 없었다. 캠페인 40만 건과 예열·실시간을 포함해 DB·H2 412,658쌍이 일치했다. 타임아웃 재시도 3건은 같은 영수증으로 복구됐고, 유실·중복 저장·최종 lag·DLQ는 0이었다. 부하 JUnit 4개와 분석 테스트 85개는 새로 통과했고 기본 Gradle 테스트는 최신 결과를 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#전체-발송-경로에서-h2-영수증-저장-위치-교차-비교) · [측정 자료](experiments/s9-local-campaign-h2-storage-100k-2026-12-07.json)

### 2026-12-07 전용 볼륨부터 시작한 H2 영수증 저장 위치 비교

로컬 4파티션·4컨슈머, Mock 768MiB에서 전용 볼륨 → 쓰기 계층 → 쓰기 계층 → 전용 볼륨 순으로 10만 건씩 보냈다. 지난 네 회차의 원본을 다시 집계해 실행 조건과 수치를 대조했다. 뒤 3만 건의 H2 쓰기와 MySQL 선점·결과 커밋은 지난번 두 비교 모두 전용 볼륨에서 짧았고, 이번에는 두 번째 비교에서만 짧았다. 마지막 수락은 이번 전용 볼륨이 16.730초와 1.536초 늦었다. 마지막 수락 120초는 0/4회, 동시 실시간 API p95 50ms는 4/4회 충족했다. 캠페인 누락·추가 수락·재시도는 모두 0건이고 MySQL 발송 기록과 H2 영수증 412,940쌍이 일치했다. 부하 테스트 4개와 분석 테스트 87개를 새로 통과했고 기본 Gradle 테스트는 최신 결과를 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#전용-볼륨부터-시작한-h2-영수증-저장-위치-비교) · [측정 자료](experiments/s9-local-campaign-h2-storage-reverse-100k-2026-12-07.json)

### 2026-12-07 전용 볼륨에서 첫 실행과 연속 실행의 입출력 대기

로컬 4파티션·4컨슈머, Mock 768MiB, 매회 새 H2 전용 볼륨으로 두 쌍을 보냈다. 각 쌍의 첫 회차 전에 120초 쉬고, 연속 회차는 정리 후 0.034초 이내에 시작했다. 마지막 수락은 141.759·242.442·173.696·158.401초였고 동시 실시간 API p95는 12.95·31.26·16.13·15.43ms였다. 실시간 기준은 4/4회, 두 목표 동시 충족은 0/4회였다.

뒤 3만 건의 H2 FileForce, MySQL 선점·결과 커밋, Mock·MySQL I/O 대기 비율은 네 회차 모두 각 회차의 앞 7만 건 평균을 넘었다. 1만 건 단위로는 후반 12구간 중 10구간에서 다섯 지표가 함께 높았다. 두 번째 쌍의 연속 회차는 앞 7만 건에서 20.635초를 단축해 뒤 3만 건이 5.340초 더 걸려도 전체가 15.295초 빨랐다. 현재 두 볼륨이 같은 가상 장치를 사용하므로 다음에는 실제 장치를 분리해 공유 저장소의 영향을 비교할 수 있다.

캠페인 400,000건, 예열 9,600건, 실시간 3,578건의 MySQL 발송 기록과 H2 영수증 총 413,178쌍이 일치했다. 추가 시도·중복 수락·최종 Kafka lag·DLQ는 모두 0이었다. 새 부하 JUnit 4건과 Python 테스트 90건이 통과했다. 기본 Gradle 테스트는 기존 473건을 재사용했다. 실험 컨테이너·볼륨·네트워크 잔여 수는 각각 0이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#전용-볼륨에서-첫-실행과-연속-실행의-입출력-대기) · [측정 자료](experiments/s9-local-campaign-first-repeat-io-100k-2026-12-07.json)

### 2026-12-08 단일 SSD의 쓰기량과 실시간 API 커밋 대기 재분석

로컬 10만 건 네 회차의 원본을 다시 집계했다. 매회 앞 7만 건보다 뒤 3만 건에서 캠페인 1만 건당 MySQL 쓰기는 44~65%, Mock 쓰기는 20~27% 늘었다. 가장 느린 회차에서는 워커 결과 커밋이 평균 2.64ms에서 10.53ms로 늘었고 실시간 API p95는 전체 31.26ms, 뒤 3만 건 210.00ms였다. 이 구간에서 50ms를 넘긴 실시간 요청 35건 중 33건은 각 요청의 JDBC 커밋이, 2건은 SQL 실행이 응답 시간의 절반을 넘었다.

추가 발송 없이 원본 40구간과 동시 실시간 요청 3,378건을 검산했다. 캠페인 40만 건의 유실·중복 수락은 0건, 예열·실시간 포함 MySQL 기록과 H2 영수증은 413,178쌍 일치했다. Python 분석 테스트 92개를 새로 실행했고, 기본 Gradle 테스트는 기존 473건을 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#단일-ssd에서-후반-쓰기와-실시간-api-커밋-대기-재분석) · [구간별 재분석 자료](experiments/s9-local-campaign-shared-disk-analysis-2026-12-08.json)

### 2026-12-08 통과했던 허가 전 묶음 구성의 10만 건 반복 검증

로컬 4파티션·4컨슈머, Mock 384MiB에서 10만 건을 두 번 보냈다. 첫 회차 마지막 수락은 190.919초(523.78건/초), 실시간 API p95는 34.54ms였다. 두 번째는 360.165초(277.65건/초), 112.66ms였다. 두 기준(120초·50ms) 동시 충족은 0/2회였다. 두 번째 회차에서 실시간 API가 50ms를 넘긴 126건 중 80건은 JDBC 커밋이 응답 시간의 절반을 넘었다.

두 번째 회차의 공급자 응답 타임아웃 28건(캠페인 27, 실시간 1)은 추가 호출 때 기존 영수증을 돌려받았다. 두 회차 캠페인 고유 수락은 20만 건, 예열·실시간 포함 MySQL 발송 기록과 H2 영수증은 207,266쌍 일치했다. 추가 저장·최종 Kafka 지연·DLQ는 모두 0이었다. 별도 부하 테스트 2개와 Python 테스트 93개를 새로 실행해 통과했고, 기본 Gradle 테스트는 기존 473건 결과를 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#통과했던-허가-전-묶음-구성의-10만-건-반복-검증) · [측정 자료](experiments/s9-local-campaign-target-repeats-100k-2026-12-08.json)

### 2026-12-08 실시간 JDBC 커밋과 MySQL 파일 동기화 시각 대조

첫 계측과 재실행에서 캠페인 10만 건씩 고유 수락됐다. 재실행의 마지막 수락은 365.775초, 실시간 API p95는 189.52ms였다. 실시간 API가 50ms를 넘고 JDBC 커밋이 응답 시간의 절반을 넘긴 106건 중 106건에서 redo 또는 binlog 동기화가 확실히 겹쳤다. 같은 연결의 binlog 동기화가 확실한 경우는 40건이었다. 첫 계측은 JUnit 10분 제한으로 종료되어 보존한 스냅샷으로 결과를 대조했고, 대기 한도를 확대한 재실행은 부하 테스트 1개를 통과했다. 예열·실시간을 포함해 MySQL 발송 기록과 H2 영수증 208,237쌍이 일치했다. 두 회차의 추가 저장·최종 Kafka 지연·DLQ는 모두 0건이었다. Python 분석·실행기 테스트 99개를 새로 통과했고 기본 Gradle 테스트는 기존 473건 결과를 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#실시간-jdbc-커밋과-mysql-파일-동기화-시각-대조) · [측정 자료](experiments/s9-local-campaign-commit-file-overlap-100k-2026-12-08.json)

### 2026-12-08 느린 실시간 API의 MySQL 커밋 대기

로컬 Docker 4파티션·4컨슈머·Mock 384MiB에서 캠페인 10만 건을 새로 발송했다. 마지막 수락 512.626초, 평균 초당 195.07건, 실시간 API p95 194.29ms였다. 발송 중 요청 2,012건 중 306건이 50ms를 넘었고, 이 중 JDBC 커밋 비중 50% 초과는 127건이었다. 같은 물리 연결의 실행 중 문장을 포착한 123건에서 그룹 완료 대기 23.415초(65.4%)와 직접 binlog 동기화 4.240초(11.8%)를 확인했다. 나머지 4건은 대기 원인을 미확인으로 남겼다.

캠페인 10만 건의 고유 수락, 예열·실시간 포함 MySQL↔H2 영수증 104,462쌍 일치, 추가 시도 60회, 기존 영수증 재응답 58회, 추가 저장·최종 Kafka 지연·DLQ 0건을 확인했다. 부하 JUnit 1개와 Python 회귀 테스트 106개가 새로 통과했다. 기본 Gradle 테스트는 기존 473건 결과를 재사용했다. 실험용 Docker 컨테이너·네트워크·볼륨 잔여는 0개였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#느린-실시간-api의-mysql-커밋-대기) · [측정 자료](experiments/s9-local-campaign-commit-session-waits-100k-2026-12-08.json)

### 2026-12-08 캠페인 워커당 DB 쓰기 동시성 2개와 1개 비교

로컬 4파티션·4컨슈머에서 캠페인 워커 JVM당 동시 쓰기를 2개에서 1개로 바꿔 각각 10만 건을 보냈다. 예약 시각부터 마지막 Mock 수락까지 541.309초와 373.128초, 발송 중 실시간 API p95는 102.68ms와 194.40ms였다. 120초·50ms를 함께 충족한 회차는 0/2회다. 50ms를 넘고 JDBC 커밋이 응답의 절반을 초과한 요청 중 같은 MySQL 문장을 확인한 건수는 각각 120/126건과 93/94건이었다. 확인한 커밋 문장당 평균 그룹 완료 대기는 136.44ms와 189.60ms였다.

1개 회차의 MySQL 문장 한 건은 하위 대기와 문장 시간 차이가 허용 오차를 넘어 대기 통계에서 제외했다. 이 요청도 API p95에 포함했다. 캠페인 고유 수락은 합계 20만 건, 예열·실시간을 포함한 MySQL↔H2 영수증 일치는 208,681쌍이었다. 캠페인 수락 누락 0건, 추가 영수증 저장 0건, 두 회차 최종 Kafka 지연과 DLQ는 각각 0건이었다. 처음 시도한 상한 2개 회차는 사전 저장에 94.489초가 걸렸고 예약까지 38.995초가 남았다. 예열 2,400건 완료를 기다리다 60초 제한에 걸려 발송 비교에서 제외했다. 당시 실시간 API 측정은 0건이었고 예열 완료 건수는 저장되지 않았다. 본 측정 두 회차의 예약 전 준비 시간을 140초에서 240초로 늘렸다. 예열과 기준 요청 50건은 예약보다 각각 118.1초, 119.7초 먼저 끝났다. 두 회차 모두 캠페인 수락 시간은 예약 시각부터 계산했다.

본 부하 JUnit 2개, 실제 JDBC 트랜잭션을 사용하는 상한·롤백·읽기 검증 3개, Python 테스트 111개를 새로 실행해 통과했다. 직전 세션 대기 요약을 다시 생성해 원본 JSON과 바이트 단위로 일치함을 확인했다. 기본 Gradle 테스트는 기존 57개 클래스의 473건을 재사용했다. 실험용 Docker 컨테이너·네트워크·볼륨 잔여는 각각 0개였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-워커당-db-쓰기-동시성-2개와-1개-비교) · [측정 자료](experiments/s9-local-campaign-write-limit-100k-2026-12-08.json)

### 2026-12-08 캠페인 워커당 DB 쓰기 동시성 역순 비교

동일한 로컬 4파티션·4컨슈머와 Mock 384MiB에서 워커 JVM당 DB 쓰기 상한을 1개→2개로 바꿔 각각 10만 건을 보냈다. 마지막 수락은 242.198초와 371.054초, 평균 수락은 초당 412.89건과 269.50건, 실시간 API p95는 51.60ms와 131.77ms였다. 상한 1개에서 정순·역순 모두 마지막 수락이 빨랐고, 실시간 API p95와 느린 커밋의 그룹 완료 대기 차이는 순서별로 방향이 바뀌었다. 120초·50ms 동시 충족은 0/4회였다.

역순의 캠페인 고유 수락은 20만 건이었고 추가 영수증은 0건이었다. MySQL 발송 기록과 H2 영수증은 예열·실시간 포함 207,553쌍이 일치했다. 응답 타임아웃 후 추가 시도 40회에는 기존 영수증이 반환됐다. 최종 Kafka 지연과 DLQ는 두 회차 모두 0이었다. 부하 JUnit 2개, JDBC 테스트 3개, Python 테스트 113개가 새로 통과했다. 기본 Gradle 테스트는 기존 473건을 재사용했다. 실험용 Docker 컨테이너·네트워크·볼륨의 잔여는 각각 0개였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-워커당-db-쓰기-동시성-역순-비교) · [측정 자료](experiments/s9-local-campaign-write-limit-reverse-100k-2026-12-08.json)

### 2026-12-08 MySQL 상세 추적을 끈 10만 건과 켠 10만 건 비교

로컬 4파티션·4컨슈머, Mock 384MiB, 워커 JVM당 동시 DB 쓰기 상한 1개에서 끔→켬 순으로 각각 10만 건을 보냈다. 마지막 수락은 176.324초와 375.946초, 평균 수락은 초당 567.14건과 266.00건, 실시간 API p95는 22.52ms와 124.78ms였다. 추적을 켠 회차는 마지막 수락이 199.622초, API p95가 102.26ms 길었다. 관측은 조건당 한 번으로 회차별 편차가 포함될 수 있다. 마지막 수락 120초는 0/2회, 실시간 API p95 50ms는 1/2회 충족했다.

두 회차의 캠페인 고유 수락은 20만 건이었다. 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 207,314쌍이 일치했고, 캠페인 누락·중복 수락 및 최종 Kafka 지연·DLQ는 0건이었다. 추적을 켠 회차의 응답 타임아웃 후 추가 호출 39회에는 기존 영수증이 반환됐다. 부하 JUnit 2개, JDBC 테스트 3개, Python 테스트 116개가 새로 통과했다. 기본 Gradle 테스트는 기존 473건을 재사용했고 실험용 Docker 자원 잔여는 0개였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mysql-상세-추적을-끈-10만-건과-켠-10만-건-비교) · [측정 자료](experiments/s9-local-campaign-trace-overhead-100k-2026-12-08.json)

### 2026-12-08 캠페인 HTTP 동시 요청 4개와 6개 비교

- 로컬 4파티션·4컨슈머, Mock 384MiB, JVM당 DB 쓰기 상한 1개와 상세 추적 끔을 고정해 각 10만 건을 실행했다. 동시 요청 4개→6개에서 마지막 수락은 159.826초→353.175초, 평균 수락은 625.68→283.15건/초, 실시간 API p95는 21.31ms→169.83ms였다. 120초와 50ms를 함께 충족한 회차는 0/2회다.
- 실제 워커 JVM당 HTTP 최대는 각각 2개와 3개였고 DB 쓰기 최대는 두 회차 모두 1개였다. 6개 회차의 MySQL 선점 평균은 5.42ms→9.07ms, 결과 저장 평균은 5.18ms→12.36ms였다. Mock에서 겹친 캠페인 서블릿 최대는 4개→12개였다. 이 서버 집계는 타임아웃 뒤 남은 처리도 포함할 수 있다. 같은 순서에 각 1회 실행했고, 역순 반복에서 편차를 확인한다.
- 캠페인 20만 건에서 누락·중복 수락은 0건이었다. 6개 회차는 캠페인 83건·실시간 6건에서 HTTP 타임아웃 뒤 기존 영수증을 돌려받았다. 회차별 Kafka 19개 파티션의 끝과 커밋 오프셋이 일치했고 DLQ는 0건이었다. 부하 JUnit 2개·실패 경계를 포함한 Java 검증 5개·Python 테스트 118개가 새로 통과했다. 기본 Gradle 테스트는 기존 473건의 결과를 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-http-동시-요청-4개와-6개-비교) · [측정 자료](experiments/s9-local-campaign-http-concurrency-100k-2026-12-08.json)

### 2026-12-08 캠페인 HTTP 동시 요청 6개와 4개 역순 비교

- 이전과 같은 런타임으로 로컬 10만 건씩 발송했다. 6개→4개에서 마지막 수락 288.551초→231.415초, 평균 수락 346.56→432.12건/초, 전체 실시간 API p95 61.72ms→30.26ms였다. 처음 120초에 시작한 요청의 p95는 37.33ms→15.58ms였다. 4개가 6개보다 먼저 끝난 방향은 두 실행 순서에서 반복됐고 두 목표의 동시 충족은 0/4회였다.
- 역순 6개→4개에서 평균 워커 HTTP 호출 시간은 16.10→8.91ms, MySQL 선점은 7.35→6.03ms, 결과 저장은 8.78→7.01ms였다. 역순의 I/O 대기 비율은 MySQL 16.51%→16.34%, Mock 10.55%→10.63%였다. 같은 4개 조건의 정순과 역순 사이에서 마지막 수락은 71.589초 차이였다.
- 역순 캠페인 고유 수락은 회차당 100,000건, 추가 수락·누락·Kafka 최종 지연·DLQ는 각각 0건이었다. 캠페인 52건과 실시간 2건은 타임아웃 후 기존 영수증을 반환했다. 부하 JUnit 2개, Java 정합성 5개, Python 검증 118개가 새로 통과했다. 기본 Gradle 테스트는 기존 473건 결과를 재사용했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-http-동시-요청-6개와-4개-역순-비교) · [측정 자료](experiments/s9-local-campaign-http-concurrency-reverse-100k-2026-12-08.json)

## 2026-12-09: 서울 EC2 공유 EBS와 H2 전용 EBS 비교

- `m7i-flex.large` 한 대에서 4파티션·4컨슈머·HTTP 동시 요청 4개를 유지하고 10만 건씩 수락했다. 마지막 수락은 공유 418.096초, H2 전용 414.441초였다. 실시간 API p95는 27.04ms·26.91ms다. 두 회차 모두 50ms를 충족했고 120초를 넘겼다.
- 평균 장치 쓰기 대기는 공유 0.990ms, 분리 회차 루트 0.994ms·H2 전용 0.961ms였다. 예열·실시간을 포함한 MySQL 발송 결과와 H2 고유 영수증 208,760쌍을 대조했다. 캠페인 유실·중복 수락, Kafka 미처리, DLQ는 모두 0건이다.
- 임시 SSH 두 규칙 제거, 암호화 gp3 볼륨 삭제, EC2 중지를 확인했다. 1분 상태 지표가 06:24 KST까지 남아 승인한 2시간을 초과했다. 원시 묶음은 SSH 회수 중 연결이 끊겨 기존 EC2 루트에 남았다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-공유-ebs와-h2-전용-ebs-10만-건-비교) · [측정 자료](experiments/s9-seoul-campaign-ebs-100k-2026-12-09.json)

## 2026-12-09: 로컬 최신 캠페인 구성의 공유 CPU 2개와 4개 비교

- 4파티션·4컨슈머·HTTP 동시 요청 4개를 고정하고 공유 CPU만 2→4→4→2개로 바꿔 1만 건씩 보냈다. 마지막 수락은 2 CPU 33.714초·49.538초, 4 CPU 28.272초·37.593초였고 실시간 API p95는 각각 163.94ms·111.26ms, 68.32ms·84.58ms였다. 12초 충족 0/4회, p95 50ms 충족 0/4회, 두 기준 동시 충족 0/4회다.
- 4 CPU의 마지막 수락은 정순에서 5.442초 빨랐다. 역순에서는 11.946초 빨랐다. 4 CPU 회차에서 마지막 수락이 9.320초 다른 구간은 Mock 영수증 잠금 평균 3.89→7.07ms와 JDBC 결과 커밋 평균 4.09→6.18ms를 함께 확인했다.
- 캠페인 40,000건의 유실·중복 수락과 최종 Kafka 지연·DLQ는 0건이다. 예열·실시간 포함 MySQL·Mock 영수증 50,414쌍이 일치했다. 회차별 부하 JUnit과 이벤트 대조가 통과했고 실험용 Docker 컨테이너·네트워크·볼륨 잔여는 0개였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#로컬-최신-캠페인-구성의-공유-cpu-2개와-4개-비교) · [측정 자료](experiments/s9-local-campaign-shared-cpu-10k-2026-12-09.json)

## 2026-12-09: 예약 캠페인의 대상 사전 로딩 비교

- 예약 전에 대상 ID와 청크 소속을 읽어 두도록 옵션을 추가했다. 실효 상태와 소유권은 기존 DB 선점에서 확인한다. 발송 중 청크 대상의 DB 조회 100→0회, 사전 로딩 적중 100회를 실측했다. 마지막 수락 20.260→24.101초, 실시간 API p95 25.36→41.26ms였다. 1만 건씩 한 번 실행했으므로 발송 시간 차이에는 회차별 편차가 포함될 수 있다.
- 정규 두 회차의 캠페인 고유 Mock 수락은 2만 건, 예열·실시간 포함 DB와 H2 영수증 대조는 25,098쌍이다. 유실·중복 수락과 최종 Kafka 미처리·DLQ는 0건, 기존 영수증 재응답은 0회다.
- 워커의 첫 완료를 DB에 커밋한 직후, Kafka 오프셋 확정 전에 프로세스를 강제 종료했다. 재시작한 워커는 기존 DB 조회 경로로 같은 레코드를 이어받았다. 최초 발송 기록은 보존됐고 남은 4건이 수락됐다. 총 Mock 요청과 고유 수락은 5건씩, 누락·중복 요청은 0건, 최종 커밋 오프셋은 1이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인의-대상-사전-로딩-비교) · [측정 자료](experiments/s9-local-campaign-target-preload-10k-2026-12-09.json)

## 2026-12-09 예약 캠페인 사전 로딩 역순 비교

- 같은 로컬 런타임으로 1만 건씩 사전 로딩→기존 DB 조회를 실행했다. 청크 대상 조회는 0회→100회, 마지막 Mock 수락은 38.243초→75.872초, 발송 중 실시간 API p95는 75.95ms→252.65ms였다. 이전 정순에서는 사전 로딩이 3.841초 늦었으나 역순에서는 37.628초 빨랐다. 마지막 수락 12초와 실시간 API p95 50ms의 동시 충족은 정순·역순 합계 0/4회다.
- 이전 사전 로딩 조회 146회는 예약 캠페인 탐색 144회와 대상 목록 적재 2회였다. 역순의 158회는 탐색 156회와 대상 목록 적재 2회였다. 두 워커는 각각 100청크를 한 차례 적재했고 예약 대기와 발송·최종 대조 사이에 탐색을 계속했다.
- 역순 캠페인 20,000건에서 유실·중복 수락은 0건이었다. 예열·실시간 포함 MySQL 발송 기록과 H2 영수증 25,312쌍이 일치했다. 기존 DB 조회 회차의 타임아웃 재시도 6회는 기존 영수증을 반환했다. Kafka 최종 지연과 DLQ는 0건이다. 부하 JUnit 2개·이벤트 대조 2회·Python 테스트 126개가 새로 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-사전-로딩-역순-비교) · [측정 자료](experiments/s9-local-campaign-target-preload-reverse-10k-2026-12-09.json)

## 2026-12-09 예약 캠페인 사전 로딩 탐색 간격 비교

- 사전 로딩을 켠 캠페인 워커의 기본 탐색 간격을 10초로 설정했다. 동일 로컬 런타임에서 2초→10초 순으로 1만 건씩 비교했다. 예약 탐색 166→32회, 전체 사전 로딩 조회 168→34회, 발송 중 청크 대상 DB 조회 0→0회였다.
- 마지막 Mock 수락은 57.642→47.506초, 실시간 API p95는 124.55→131.41ms였다. 두 회차 모두 청크 캐시 적중은 100회, 12초·50ms 목표 동시 충족은 0/2회였다.
- 캠페인 20,000건의 유실·중복 수락은 0건이었다. 예열과 실시간을 포함한 MySQL 발송 기록과 H2 영수증 25,302쌍이 일치했고 추가 시도·최종 Kafka 지연·DLQ는 0건이었다. 부하 JUnit 2개와 Python 테스트 126개가 통과했다. 전체 Gradle에서 444개가 통과했고 교체 워커의 MySQL 초기 연결 실패 1건은 변경 전·후 단독 재실행에서 통과했다. 10초 설정의 강제 종료 후 기존 DB 경로 복구도 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-사전-로딩-탐색-간격-비교) · [측정 자료](experiments/s9-local-campaign-preload-discovery-delay-10k-2026-12-09.json)

## 2026-12-09 예약 캠페인 사전 로딩 탐색 간격 역순 비교

- 같은 로컬 런타임에서 10초→2초 순으로 1만 건씩 실행했다. 예약 탐색 28→152회, 사전 로딩 조회 합계 30→154회, 발송 중 청크 대상 DB 조회 0→0회였다. 마지막 Mock 수락은 21.243→33.322초로 10초가 12.079초 빨랐다. 정순에서도 10초가 10.136초 빨랐다.
- 실시간 API p95는 35.90→49.89ms였다. 10초의 p95는 정순에서 6.86ms 높았고 역순에서 13.99ms 낮았다. 50ms는 역순 두 회차만 충족했고 12초는 네 회차 모두 넘겼다.
- 역순의 캠페인 고유 수락은 20,000건, 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 대조는 25,147쌍이었다. 유실·중복 수락과 추가 시도·최종 Kafka 지연·DLQ는 0건이었다. 부하 JUnit 2개·이벤트 대조 2회·Python 테스트 126개가 새로 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-사전-로딩-탐색-간격-역순-비교) · [측정 자료](experiments/s9-local-campaign-preload-discovery-delay-reverse-10k-2026-12-09.json)

## 2026-12-09 예약 캠페인 10만 건의 사전 로딩 10초 검증

- 직전과 같은 로컬 런타임 및 4파티션·4컨슈머·HTTP 동시 요청 4개에서 탐색 10초로 10만 건을 실행했다. 마지막 Mock 수락 372.981초, 평균 수락 초당 268.11건, 실시간 API p95 215.04ms였다. 120초·50ms 두 목표 모두 미달했다.
- 예약 탐색 94회와 대상 적재 2회로 사전 로딩 조회는 96회였다. 같은 앞 200청크를 두 워커가 각각 적재했고 측정 캠페인에서 캐시 적중은 65회, 청크 대상 DB 조회는 935회였다.
- 캠페인 고유 수락은 100,000건, 예열·실시간을 포함한 MySQL 발송 기록과 H2 영수증 일치는 104,009쌍이었다. 타임아웃 후 기존 영수증 반환은 50건, 유실·중복 수락·최종 Kafka 지연·DLQ는 0건이다. 부하 JUnit 1개·이벤트 대조 1회·Python 테스트 126개가 새로 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-10만-건의-사전-로딩-10초-검증) · [측정 자료](experiments/s9-local-campaign-preload-discovery-delay-100k-2026-12-09.json)

## 2026-12-09 예약 캠페인 10만 건의 사전 로딩 켜기와 끄기 비교

- 같은 로컬 4파티션·4컨슈머·HTTP 동시 요청 4개에서 사전 로딩만 끄고 10만 건을 발송했다. 사전 로딩 켬 10초→끔에서 마지막 Mock 수락은 372.981→341.858초, 실시간 API p95는 215.04→216.97ms였다. 두 회차 모두 120초·50ms 목표에 미달했다.
- 사전 로딩 DB 조회는 96→0회, 발송 중 청크 조회는 935→1,000회, 두 조회 합계는 1,031→1,000회였다. 10초 회차의 캐시 적중은 65회였다. 앞 200청크를 적재하고 예약 후 120초에 만료하는 구조에서 Outbox 이벤트 ID 순서를 재구성해 만료 무렵 완료량에 해당하는 구간의 캐시 대상 64~66개를 확인했다.
- 두 회차 캠페인 20만 건의 유실·중복 수락 및 최종 Kafka 지연·DLQ는 0건이었다. 타임아웃 후 기존 영수증 반환은 켠 회차 50건, 끈 회차 43건이었다. 부하 JUnit 1개·이벤트 대조 1회·Python 테스트 126개가 새로 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-10만-건의-사전-로딩-켜기와-끄기-비교) · [측정 자료](experiments/s9-local-campaign-preload-enabled-disabled-100k-2026-12-09.json)

## 2026-12-09 Outbox 발행 순서로 사전 로딩한 예약 캠페인 10만 건

- 사전 로딩을 Outbox의 `available_at, event_id` 순 상위 200개 대기 청크로 변경했다. 같은 로컬 조건의 10만 건에서 기존 대상 순번 대비 적중은 65→200회, 발송 중 청크 대상 DB 조회는 935→831회, 사전 로딩 조회는 96→68회였다.
- 마지막 Mock 수락은 372.981→241.216초, 발송 중 실시간 API p95는 215.04→35.27ms였다. 변경 회차는 API 50ms를 충족했고 마지막 수락 120초는 미달했다.
- 캠페인 10만 건의 유실·중복 수락은 0건이다. 예열·실시간을 포함한 DB 발송 기록과 H2 영수증 103,520쌍이 일치했고 타임아웃 재시도 23건은 모두 기존 영수증을 반환했다. 변경 전 재현을 확인한 MySQL 순서 테스트와 강제 종료 복구 테스트, 부하 JUnit 1개·이벤트 대조 1회·Python 테스트 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#outbox-발행-순서로-사전-로딩한-예약-캠페인-10만-건) · [측정 자료](experiments/s9-local-campaign-outbox-preload-100k-2026-12-09.json)

## 2026-12-09 Outbox 사전 로딩 10만 건 역순 비교

- 같은 로컬 조건의 Outbox 발행 순서→기존 대상 순번에서 각각 100,000건을 수락했다. 캐시 적중은 200→72회, 발송 중 청크 조회는 800→928회, 사전 로딩을 포함한 합계는 857→1,030회였다. 두 실행 순서에서 조회 감소가 반복됐다.
- 마지막 Mock 수락은 178.468→404.367초이고 실시간 API p95는 26.04→173.91ms였다. 정순·역순 모두 Outbox 순서의 두 지표가 낮았으며 120초·50ms 목표 동시 충족은 총 0/4회였다.
- 새 두 회차의 캠페인 20만 건에서 유실·중복 수락 0건, Kafka 최종 지연·DLQ 0건, 예열·실시간 포함 MySQL·H2 영수증 207,400쌍 일치를 확인했다. 기존 순번의 56건 재시도는 모두 기존 영수증을 반환했다. 부하 JUnit 2개, 이벤트 대조 2회, Python 테스트 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#outbox-사전-로딩-10만-건-역순-비교) · [측정 자료](experiments/s9-local-campaign-outbox-preload-reverse-100k-2026-12-09.json)

## 2026-12-09 Outbox 사전 로딩 고정 Mock 메모리 10만 건 비교

- 같은 로컬 조건에서 Mock 메모리만 384→768→768→384MiB로 바꿔 각 10만 건을 수락했다. 마지막 수락은 166.478·380.344·400.088·498.222초, 실시간 API p95는 22.38·200.93·236.94·264.97ms였다. 두 목표 동시 충족은 0/4회였다.
- 768MiB에서 메모리 상한 도달과 페이지 스캔은 두 비교 모두 줄었다. 마지막 수락은 정순에서 213.866초 늘었고 역순에서 98.135초 줄었다. 캐시 적중은 회차당 200회였다.
- 캠페인 40만 건의 유실·중복 수락, Kafka 최종 지연, DLQ가 모두 0건이었다. 타임아웃 재시도 292건은 기존 영수증을 반환했다. 부하 JUnit 4개·이벤트 대조 4회·Python 테스트 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#outbox-사전-로딩을-고정한-mock-메모리-10만-건-교차-비교) · [측정 자료](experiments/s9-local-campaign-outbox-mock-memory-100k-2026-12-09.json)

## 2026-12-10 캠페인 성공 결과 커밋 5건과 10건 비교

- `app.worker.campaign-completion-batch-size` 설정을 추가했다. 같은 로컬 조건으로 최대 5건→10건에서 각각 100,000건을 수락했다. 결과 커밋은 20,068→13,608회, 쓰기 커밋 합계는 40,080→33,734회였다. 10건이 모두 찬 커밋은 6,020회였다.
- 최대 5건과 10건의 마지막 Mock 수락은 176.119초·432.077초, 실시간 API p95는 30.35ms·146.24ms였다. 두 목표 동시 충족은 0/2회다. 130초 준비 시간을 적용한 첫 시도는 예열에서 중단됐고, 비교에 사용한 두 회차의 준비 시간은 240초였다.
- 캠페인 20만 건의 유실·중복 수락은 0건이고, 타임아웃 재시도 65건은 모두 기존 영수증을 반환했다. 5건·10건의 DB 커밋 직전 워커 강제 종료 후 같은 영수증으로 복구했다. 집중 Gradle 13개·부하 JUnit 2개·Python 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#outbox-사전-로딩의-캠페인-결과-커밋-5건과-10건-비교) · [측정 자료](experiments/s9-local-campaign-result-batch-size-100k-2026-12-10.json)

## 2026-12-10 캠페인 결과 커밋 10건과 5건 역순 비교

- 같은 로컬 구성에서 최대 10건→최대 5건으로 예약 캠페인 10만 건씩 발송했다. 결과 커밋은 10,237→20,102회여서 10건의 커밋 감소가 반복됐다. 전체 쓰기 커밋은 30,260→40,152회였다.
- 마지막 수락은 156.227→182.679초, 실시간 API p95는 26.17→24.85ms였다. 10건은 정순에서 255.958초 늦었고 역순에서 26.452초 빨랐다. 두 목표 동시 충족은 전체 0/4회다.
- 역순 20만 건의 유실·중복 수락·재시도는 0건이었다. DB·H2 영수증 206,490쌍과 Outbox·Kafka 이벤트 3,738건을 대조했다. 부하 JUnit 2개, 이벤트 대조 2회, Python 테스트 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-결과-커밋-10건과-5건-역순-비교) · [측정 자료](experiments/s9-local-campaign-result-batch-size-reverse-100k-2026-12-10.json)

## 2026-12-10 - 캠페인 선점 커밋 5건과 10건 비교

- 같은 4파티션·4컨슈머, HTTP 동시 호출 4개, Mock 384MiB와 결과 상한 10건으로 로컬 10만 건씩 보냈다. 선점만 5→10건으로 변경했다.
- 선점 커밋은 20,076→10,478회, 결과 커밋은 13,426→11,910회였고 마지막 Mock 수락은 415.300→261.746초였다. 실시간 API p95 135.79→26.20ms이며 두 목표 동시 충족은 0/2회다.
- 20만 건의 유실·중복 수락은 0건이다. 선점 10건 직후 강제 종료한 복구 시험에서 12건의 영수증과 Kafka 오프셋 1을 확인했다. 부하 JUnit 2개, 복구 JUnit 1개, HTTP JUnit 4개, Python 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-선점-커밋-5건과-10건-비교) · [측정 자료](experiments/s9-local-campaign-claim-batch-size-100k-2026-12-10.json)

## 2026-12-10 - 캠페인 선점 커밋 10건과 5건 역순 비교

- 직전 런타임과 같은 설정으로 10건→5건 순서에서 10만 건씩 보냈다. 실제 선점 커밋은 10,339→20,066회였다. 상한 10건의 선점 커밋 감소율은 정순 47.81%와 역순 48.48%다. 10건의 마지막 수락은 정순에서 153.553초, 역순에서 72.744초 빨랐다.
- 역순 10건의 마지막 수락은 235.344초, 실시간 API p95는 29.48ms였다. 5건은 각각 308.088초와 71.05ms였다. 120초·50ms 동시 충족은 역순 0/2회였다.
- 캠페인 20만 건에서 유실 0건·중복 수락 0건을 기록했다. 부하 JUnit 2개, 이벤트 대조 2회, Python 126개를 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-선점-커밋-10건과-5건-역순-비교) · [측정 자료](experiments/s9-local-campaign-claim-batch-size-reverse-100k-2026-12-10.json)

## 2026-12-10 - 캠페인 단건 HTTP와 최대 5건 묶음 10만 건 비교

- 실험 워커에서 선점 완료한 캠페인 알림을 HTTP Mock에 최대 5건씩 전달했다. 항목별 멱등 키·결과와 영수증 동기화 이후 응답을 검증했다.
- 4파티션·4컨슈머, 캠페인 HTTP 동시 호출 4개에서 10만 건씩 비교했다. 실제 HTTP 요청은 100,034→21,948회, 마지막 수락은 306.837→161.235초, 실시간 API p95는 47.70→12.06ms였다. 120초와 50ms 동시 충족은 0/2회다.
- 캠페인 20만 건에서 유실·중복 수락은 0건이었다. 타임아웃 후 Mock을 재시작한 시험은 기존 영수증 5개를 재사용했다. Gradle HTTP 테스트 32개, 부하 JUnit 2개, 이벤트 검증 2회와 Python 테스트 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-단건-http와-최대-5건-묶음-10만-건-비교) · [측정 자료](experiments/s9-local-campaign-http-batch-100k-2026-12-10.json)

## 2026-12-10 - 캠페인 HTTP 최대 5건 묶음과 단건 10만 건 역순 비교

- 동일한 로컬 런타임에서 최대 5건 묶음→단건으로 10만 건씩 보냈다. Mock HTTP 요청은 20,393→100,003회였다. 묶음의 HTTP 호출 감소율은 정순 78.06%, 역순 79.61%였다. 마지막 수락은 정순에서 묶음이 145.602초 빨랐다. 역순에서는 묶음이 51.780초 늦었다.
- 역순 묶음의 마지막 수락은 282.846초, 실시간 API p95는 166.37ms였다. 단건은 각각 231.066초와 22.56ms였다. 두 목표를 함께 충족한 역순 회차는 0/2회였다.
- 역순 20만 건에서 유실 0건과 중복 수락 0건을 기록했다. 부하 JUnit 2개, 이벤트 대조 2회와 Python 테스트 126개가 통과했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-http-최대-5건-묶음과-단건-10만-건-역순-비교) · [측정 자료](experiments/s9-local-campaign-http-batch-reverse-100k-2026-12-10.json)

## 2026-12-10 - 공유 MySQL과 실시간 전용 MySQL의 로컬 1만 건 비교

- 4파티션·4컨슈머, HTTP 최대 5건·동시 호출 상한 4개로 공유 → 분리를 한 번씩 실행했다. 마지막 수락은 15.858→16.168초, 실시간 API p95는 52.68→31.18ms, 실시간 API의 JDBC 커밋 p95는 7.73→6.50ms였다. 실시간 API는 분리 회차에서 50ms를 충족했다.
- MySQL 그룹 커밋 완료 신호 대기는 공유 서버 72회, 분리 회차의 캠페인 서버 22회·실시간 서버 0회였다. 캠페인 2만 건의 유실·중복 수락은 0건, 예열과 실시간 요청을 합친 DB·H2 영수증 25,044쌍과 Outbox·Kafka 이벤트 492건이 일치했다.
- 첫 공유 실행에서 단건 HTTP 타이머 집계가 보고서를 중단했다. 묶음 경로의 집계를 바로잡고 새 두 회차에서 부하 JUnit 2개와 이벤트 대조 2회를 통과했다. 관련 Python 검사 121개가 통과했고 실험용 Docker 자원을 정리했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#공유-mysql과-실시간-전용-mysql의-로컬-1만-건-비교) · [측정 자료](experiments/s9-local-campaign-realtime-mysql-10k-2026-12-10.json)

## 2026-12-10 - 실시간 전용 MySQL의 로컬 10만 건과 공유 MySQL 비교

- 4파티션·4컨슈머, HTTP 최대 5건·동시 호출 상한 4개로 실시간 전용 MySQL에서 10만 건을 새로 실행했다. 마지막 고유 Mock 수락 182.681초는 120초를 62.681초 초과했고, 실시간 API p95 41.81ms는 50ms를 충족했다. 같은 묶음 설정의 기존 공유 DB 두 회차는 마지막 수락 161.235초·282.846초, API p95 12.06ms·166.37ms였다.
- 실시간 API JDBC 커밋 p95는 공유 두 회차 2.94ms·52.38ms와 전용 16.47ms였다. 새 회차의 MySQL 그룹 커밋 완료 대기는 캠페인 서버 115회·198.15ms, 실시간 서버 6회·31.35ms였다.
- 10만 건의 유실·중복 수락은 0건이었다. 예열과 실시간 요청을 포함한 DB·H2 영수증 103,276쌍과 Kafka·Outbox 이벤트 1,900건이 일치했다. 부하 JUnit 1개와 Python 검사 121개가 통과했고 실험용 Docker 자원을 정리했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#실시간-전용-mysql의-로컬-10만-건과-공유-mysql-비교) · [측정 자료](experiments/s9-local-campaign-realtime-mysql-100k-2026-12-10.json)

## 2026-12-10 - 캠페인 MySQL 실행 CPU의 분리 10만 건 비교

- 직전 실시간 전용 MySQL 10만 건과 같은 설정으로 캠페인 MySQL만 CPU 4–5에 배치했다. 두 회차의 캠페인 MySQL CPU 상한은 2 vCPU였고 Docker VM의 같은 ext4 장치를 썼다. 마지막 수락은 182.681→288.350초, 실시간 API p95는 41.81→68.58ms였다. 새 회차는 120초·50ms를 모두 초과했다.
- 캠페인 MySQL CPU 대기 비율은 10.13→18.36%, I/O 대기는 10.53→27.27%였다. 워커의 DB 선점·결과 저장 작업 평균은 18.04→39.59ms, 13.71→30.96ms였다.
- 새 회차의 캠페인 10만 건에서 유실·중복 수락은 0건이었다. Mock 멱등 재응답 20건, DB·H2 영수증 103,674쌍, Kafka·Outbox 이벤트 2,319건을 대조했다. 부하 JUnit 1개와 Python 검사 121개가 통과했으며 실험용 Docker 자원을 정리했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-mysql-실행-cpu의-분리-10만-건-비교) · [측정 자료](experiments/s9-local-campaign-mysql-cpu-affinity-100k-2026-12-10.json)

## 2026-12-10 - 사전 준비형 캠페인 100만 건 60초 실험

- 대상과 HTTP 요청을 발송 전에 준비하고, 트리거 이후 Kafka 컨슈머 8개로 묶음당 최대 1,000건씩 발송했다. Mock이 대상별 영수증을 파일에 쓰고 동기화한 뒤 202를 응답했다. MySQL에 그 영수증을 커밋한 순서대로 Kafka 오프셋을 확정했다.
- 100만 건 마지막 수락은 24.997초·24.999초였다. MySQL 결과·Kafka 오프셋 완료는 25.188초·25.009초, 같은 구간 실시간 API p95는 10.06ms·15.92ms였다. 각 회차 영수증 100만 쌍을 전수 대조했고 유실·중복 수락은 모두 0건이었다.
- 현재 소스로 재빌드한 두 번째 회차에서 Mock을 강제 종료 및 재시작했다. 첫 묶음과 마지막 묶음의 영수증이 기존 파일과 일치했다. 관련 Gradle 테스트 21개가 통과했고 실험용 Docker 자원을 정리했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#사전-준비형-캠페인-100만-건-60초-실험) · [측정 자료](experiments/s9-local-prepared-campaign-1m-60s-2026-12-10.json)

## 2026-12-10 - 캠페인 API 준비형 10만 건과 Worker 복구

- 100만 건 준비형 실험 실행기와 원본 요약을 `cb00da6`으로 커밋했다. 기존 캠페인 생성에 `PREPARED` 옵션을 붙이고, 준비 묶음 저장과 시작 요청의 발행을 연결했다.
- 로컬 전용 실시간 MySQL·별도 JVM에서 마지막 Mock 수락 4.968초·4.359초, 실시간 API p95 41.03ms·40.63ms를 기록했다. 공유 DB 두 회차에서는 p95 50ms를 넘겼다.
- Mock 영수증을 확인하고 MySQL 결과 쓰기 대기 중인 Worker를 강제 종료했다. 마지막 두 회차의 82·83개 미완료 묶음은 재시작 후 처리됐고, 6·3개 묶음이 저장된 Mock 영수증을 재수신했다. 각 회차의 유실·중복 수락은 0건이었다.
- 기존 캠페인 API·배치·HTTP Mock·Worker 복구 회귀 테스트 92개가 새로 통과했다. 앱과 Mock 실행 JAR에 공용 발송 프로토콜을 포함했고 기존 100만 건 실행기의 컴파일도 확인했다.
- [검증 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-api의-사전-준비형-10만-건-및-워커-재시작) · [측정 자료](experiments/s9-local-prepared-campaign-api-100k-2026-12-10.json)

## 2026-12-10 - 기존 캠페인 API 준비형 100만 건 60초 검증

- 준비형 API와 10만 건 기록을 `b7033ad`로 커밋했다. 해당 소스만 복사해 API·HTTP Mock·사전 로딩 회귀 33개와 앱·Mock 실행 JAR을 확인했다.
- 전용 실시간 MySQL·별도 JVM·Kafka 8파티션과 8컨슈머를 고정했다. 100만 건 두 회차의 생성·준비는 2.389초·1.438초, 마지막 Mock 수락은 44.657초·40.625초였다. 실시간 API 요청 943건·969건의 p95는 38.83ms·29.75ms였다.
- 매 회차 영수증 100만 쌍의 ID를 대조했다. MySQL 영수증 묶음은 1,000개였고 Kafka의 파티션별 끝·커밋 오프셋이 일치했다. 유실·중복 수락과 실시간 API 요청 오류는 각각 0건이었다.
- 커밋 대상 소스만 복사해 기본 10만 건 회귀를 새로 실행했다. 마지막 Mock 수락 4.273초와 실시간 API p95 43.18ms였고, 워커 강제 종료·복구 후 유실과 중복 수락은 각각 0건이었다.
- [검증 기록](S9_SEPARATE_HOST_PREPARATION.md#기존-캠페인-api에서-사전-준비한-100만-건) · [측정 자료](experiments/s9-local-prepared-campaign-api-1m-2026-12-10.json)

## 2026-12-10 - 준비형 캠페인의 FCM 단건 경로

- 준비 묶음 생성 때 발송 공급자를 저장한다. FCM 모드에선 가상 대상 한 명을 받아 전용 Kafka 토픽에서 처리한다. FCM 수락 시 알림 ID와 공급자 메시지 이름을 커밋한 뒤 Kafka 오프셋을 확정한다.
- 실제 MySQL·Kafka·모의 FCM에서 서로 다른 공급자 묶음이 섞이지 않는 동작, 수락 영수증의 ID 일치, 재전달 시 추가 HTTP 호출이 없는 동작, 전용 발송 마커 한도에 걸린 묶음의 미커밋 오프셋을 검증했다. 기존 HTTP Mock 10만 건과 Worker 강제 종료 복구 검증도 통과했다.
- 전용 Android API 34 에뮬레이터에 시험 앱을 설치하고 Firebase에 등록했다. 준비형 캠페인의 실제 FCM 수신은 Google 인증을 완료한 뒤 검증한다. [단건 시험 절차](FCM_DEVICE_SMOKE.md#준비형-캠페인에서-fcm-한-건-보내기)

## 2026-12-11 - 준비형 캠페인의 실제 FCM 수신 검증

- `40ae050`의 기존 캠페인 API에서 준비형 캠페인 한 건을 시작했다. 전용 Firebase 프로젝트에서 FCM HTTP v1 발송 1회, Android API 34 에뮬레이터 앱 콜백 1회를 관찰했다. MySQL 영수증과 앱 데이터의 알림 ID가 일치했다.
- 시작 API 요청부터 FCM 수락은 3.906초, 앱 수신은 시계 보정 후 약 4.233초였다. Kafka 파티션 0의 끝·커밋 오프셋은 1, 지연은 0이었다. 시작 API 재호출은 HTTP 200이었고 수신 횟수는 1회로 유지됐다.
- 발송용 임시 IAM 역할과 JSON 키를 회수하고 로컬 인증 파일과 실험용 Docker 자원을 정리했다. [실험 기록](FCM_DEVICE_SMOKE.md#준비형-캠페인-실제-수신-결과)

## 2026-12-11 - 준비형 캠페인의 FCM 응답 유실과 Worker 재시작

- 모의 FCM이 한 건을 수락한 뒤 응답 없이 연결을 닫았다. 발송 마커와 MySQL·Kafka를 유지하고 Worker JVM을 다시 시작했다. 같은 레코드를 재처리한 후에도 HTTP 호출과 모의 수락은 각각 1회였다.
- 첫 시도에서 `FCM_OUTCOME_UNKNOWN`, 새 JVM에서 `FCM_LAB_SEND_LIMIT_REACHED`를 확인했다. 두 번 모두 Kafka 끝 오프셋은 1이고 커밋된 오프셋은 없었다. MySQL에는 발행 시각이 남았고 수락 시각과 영수증은 비어 있었다. [장애 실험 기록](FCM_DEVICE_SMOKE.md#fcm-수락-후-응답-유실과-worker-재시작)
- `4a24af5`에 장애 테스트만 추가한 격리 소스를 Java 21로 빌드했다. 준비형 FCM 통합 2개, FCM 공급자 단위 5개, 캠페인 API 13개가 새로 통과했다. 실패·오류·스킵은 각각 0개였다.

## 2026-12-11 - 준비형 FCM의 수락 미확정 상태 저장

- MySQL에 수락 미확정 상태 `ACCEPTANCE_UNKNOWN`과 최초 감지 시각을 남겼다. 모의 FCM 응답 유실 직후와 Worker 재시작 뒤에 같은 상태와 시각을 확인했다. 수락 시각과 영수증은 비어 있었고 Kafka 끝 오프셋은 1이며 커밋은 없었다.
- MySQL이 첫 상태 쓰기를 거부한 회차에서는 재시작 후 같은 알림의 발송 마커로 수락 미확정 상태를 복구했다. 두 장애 회차 모두 모의 FCM 호출 1회·수락 1건·추가 발송 0건이었다. [장애 실험 기록](FCM_DEVICE_SMOKE.md#fcm-수락-미확정-상태와-worker-재시작)
- Java 21에서 준비형 FCM 통합 3개, FCM 공급자 단위 5개, 캠페인 API 13개가 새로 통과했다. `V14` 데이터의 마이그레이션과 실행 JAR의 `V15` 포함도 확인했다. 별도로 실행한 `preparedCampaignApiTrial` 10만 건은 정상 회차 마지막 Mock 수락 4.363초, 실시간 API p95 38.21ms였다. Worker 강제 종료 회차는 89개 미완료 묶음을 복구했고 두 회차 모두 유실·중복 수락 0건이었다.

## 2026-12-11 - 확인한 FCM 영수증으로 수락 미확정 건 복구

- `reconcilePreparedFcm` 명령으로 기존 수락 기록의 알림 ID와 공급자 메시지 이름을 등록한다. 준비형 FCM 단건의 미확정 행에만 영수증과 `accepted_at`을 저장한다. 같은 영수증은 재입력할 수 있고 다른 영수증은 거부한다. 최초 미확정 감지 시각은 보존한다.
- 모의 FCM이 한 건을 수락한 뒤 HTTP 응답을 끊었다. 공급자의 별도 수락 기록을 명령에 넣어 `ACCEPTANCE_UNKNOWN`에서 `ACCEPTED`로 바꾼 직후에도 Kafka 끝 오프셋은 1이며 커밋은 없었다. MySQL·Kafka·마커를 유지하고 Worker JVM을 다시 시작한 뒤 커밋 오프셋 1, 미처리 0건을 확인했다. 모의 FCM 총 호출은 1회, 고유 수락 1건, 추가 호출과 중복 수락은 각각 0건이었다. [상태별 실험 기록 및 명령](FCM_DEVICE_SMOKE.md#확인한-fcm-영수증으로-처리-재개)
- Java 21 격리 소스에서 준비형 FCM 통합 4개, FCM 공급자 단위 5개, 캠페인 API 13개가 새로 통과했다. 실패·오류·스킵 없이 실행 JAR를 빌드했다. 실험 범위는 로컬 모의 FCM과 Docker의 MySQL 8.4.8·Kafka 4.0.2였다.
- 같은 격리 소스에서 `./gradlew --offline --no-daemon --console=plain build help --task reconcilePreparedFcm`를 실행했다. 기본 테스트 456개가 새로 통과했고 실패·오류·스킵은 각각 0개였다. Gradle에서 복구 명령이 `JavaExec` 태스크로 등록된 것도 확인했다. 전체 실행은 26분 54초였다.

## 2026-12-11 - 준비형 FCM의 수락 확인 후 자동 재개

- 준비형 FCM 전용 리스너를 `ACCEPTANCE_UNKNOWN`에서 일시 정지하고 해당 묶음의 MySQL 상태를 2초 간격으로 확인한다. 영수증이 저장된 `ACCEPTED`를 읽으면 같은 컨슈머를 재개한다. MySQL 조회 오류는 대기를 유지하고, 첫 미확정 상태 쓰기가 실패하면 리스너가 중단된다.
- `24758b0`에서 모의 FCM 수락 응답을 끊고 같은 알림을 Kafka에 한 번 더 발행했다. `reconcilePreparedFcm`으로 `ACCEPTED`를 확인한 뒤에도 자동 커밋 테스트는 20초 안에 오프셋 2에 도달하지 못해 실패했다. 변경 후 영수증 등록 전까지 커밋은 없었고, 등록 뒤 같은 Worker JVM·Kafka 그룹 멤버에서 끝·커밋 오프셋은 각각 2였다. 고유 수락 1건, 총 모의 FCM 호출 1회, 추가 호출과 중복 수락은 각각 0건이었다. [자동 재개 실험](FCM_DEVICE_SMOKE.md#worker-재시작-없이-확인한-영수증-반영)
- Java 21 격리 소스에서 준비형 FCM 통합 4개, FCM 공급자 단위 5개, 캠페인 API 13개, 준비형 HTTP Mock 엔드포인트 1개가 새로 통과했다. 실패·오류·스킵은 각각 0개였으며 실행 JAR도 생성했다.
- 같은 격리 소스에서 `./gradlew --offline --no-daemon --console=plain preparedCampaignApiTrial -PpreparedCampaignTargets=100000`을 새로 실행했다. HTTP Mock 정상 회차는 Kafka 8파티션과 실시간 전용 MySQL에서 마지막 수락 4.252초, 실시간 API p95 41.65ms로 120초·50ms 기준을 충족했다. Worker 강제 종료 회차는 미완료 묶음 84개를 복구했다. 정상·복구 회차 모두 고유 수락 10만 건, 유실·중복 수락 각각 0건이었다.

## 2026-12-11 - 준비형 FCM 정상 수락 뒤 Worker 강제 종료 복구

- 준비형 FCM의 정상 수락 영수증을 발송 마커 옆 파일에 동기 저장한 뒤 MySQL에 커밋한다. Worker가 재시작하면 같은 프로젝트·알림 ID의 영수증이 있는지 확인하고, 있으면 추가 발송 없이 DB에 반영한다. Kafka 오프셋은 MySQL 커밋 뒤에 확정한다.
- 로컬 모의 FCM이 HTTP 200을 응답한 뒤 MySQL 영수증 `UPDATE`가 행 잠금에 걸린 것을 확인하고 Worker JVM을 강제 종료했다. 변경 전 `9cf1ffd`는 재시작 뒤 45초 안에 오프셋 1에 도달하지 못했다. 변경 후에는 종료 상태 `PENDING`과 미커밋에서 `ACCEPTED`, Kafka 끝·커밋 오프셋 각각 1, 미처리 0건으로 복구했다. 같은 알림 ID·메시지 이름·수락 시각이 저장됐고, 총 모의 FCM 호출 1회, 고유 수락 1건, 유실·추가 호출·중복 수락 0건이었다. [실험 기록](FCM_DEVICE_SMOKE.md#fcm-정상-수락-후-mysql-저장-전-worker-종료)
- Java 21 격리 소스에서 준비형 FCM 통합 5개, FCM 공급자 단위 5개, 캠페인 API 13개, 준비형 HTTP Mock 엔드포인트 1개를 새로 실행했다. 24개 모두 통과했고 실패·오류·스킵은 각각 0개였다. 실행 JAR에도 새 영수증 처리 코드가 포함됐다. 검증 범위는 로컬 재시작과 모의 FCM 수락이며, 파일이 완성되기 전에 종료돼 수락 증거가 없으면 기존 미확정 절차가 적용된다.
- `./gradlew --offline --no-daemon --console=plain preparedCampaignApiTrial -PpreparedCampaignTargets=100000`도 새로 실행했다. HTTP Mock 정상 회차의 마지막 수락은 4.034초, 실시간 API p95는 27.23ms였다. Worker 강제 종료 회차는 미완료 묶음 93개를 복구했다. 두 회차 모두 고유 수락은 각각 10만 건이고 유실·중복 수락은 각각 0건이었다.

## 2026-12-11 - 준비형 FCM 영수증 파일 완성 전 Worker 강제 종료 검증

- 로컬 Java 21과 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11에서 모의 FCM의 HTTP 200 응답을 받았다. 임시 영수증을 동기 저장한 뒤 최종 경로로 옮기는 시점에 Java 디버거로 멈추고 Worker를 강제 종료했다. 임시 파일의 알림 ID와 메시지 이름이 모의 응답과 일치했다.
- 첫 재시작에서 `PENDING`이 `ACCEPTANCE_UNKNOWN`으로 바뀌었다. 두 번째 재시작 뒤 5초 동안 최초 감지 시각과 미확정 상태가 유지됐다. 최종 파일과 DB 영수증은 없었고, 모의 FCM 호출 1회·고유 수락 1건·재발송과 중복 수락 0건이었다. Kafka 파티션 0은 끝 오프셋 1과 미커밋을 유지했다. [실험 기록](FCM_DEVICE_SMOKE.md#fcm-정상-응답-후-영수증-파일-완성-전-worker-종료)
- 초기 실행은 Kafka 그룹 상태를 기다리는 테스트 준비 단계에서 멈췄다. 디버거로 JDK 파일 클래스가 준비된 시점을 확인하도록 수정했다. 첫 재시작의 대기 로그는 Kafka 기본 세션 만료 45초 부근에 기록되어 이전 테스트 제한과 겹쳤다. 최종 검증에서는 Worker 관찰 상한을 65초로 설정했다. [Kafka 4.0 컨슈머 세션 시간](https://kafka.apache.org/40/configuration/consumer-configs/)
- Java 21 격리 소스에서 `./gradlew --offline --no-daemon --console=plain test --tests '*PreparedFcmCampaignIntegrationTest' --tests '*FcmPushProviderTest'`를 새로 실행했다. 새 장애 시나리오를 포함한 통합 테스트 6개와 FCM 공급자 단위 테스트 5개가 통과했다. 실패·오류·스킵은 각각 0개였다.

## 2026-12-11 - 준비형 FCM 영수증 완성 전 장애의 수락 기록 등록

- `968890b`의 로컬 준비형 FCM Worker가 HTTP 200을 받고 임시 영수증을 최종 파일로 옮기기 직전에 강제 종료했다. 같은 조건에서 Worker를 두 번 재기동해 미확정 상태를 재확인했다. 두 번째로 재기동한 Worker가 대기하는 동안 모의 FCM이 자체 기록한 알림 ID·메시지 이름으로 등록 명령을 실행해 `RECORDED`를 받았다.
- MySQL에서 `ACCEPTANCE_UNKNOWN`이 `ACCEPTED`로 바뀌었고, 저장된 영수증은 모의 FCM 기록과 일치했다. 최초 미확정 감지 시각이 유지됐다. 등록 전후 같은 Worker JVM과 Kafka 그룹 멤버가 유지됐고, Kafka 파티션 0은 끝 1·커밋 1·미처리 0건이었다. 모의 FCM 호출 1회·고유 수락 1건·재발송과 중복 수락 0건을 확인했다. [등록 및 자동 재개 실험](FCM_DEVICE_SMOKE.md#영수증-파일-완성-전-장애-후-수락-기록-등록)
- Java 21 격리 소스에서 `./gradlew --offline --no-daemon --console=plain test --tests '*PreparedFcmCampaignIntegrationTest' --tests '*FcmPushProviderTest'`를 새로 실행했다. 등록 후 자동 재개를 포함한 통합 테스트 6개와 FCM 공급자 단위 테스트 5개가 통과했다. 실패·오류·스킵은 각각 0개였다.

## 2026-12-11 - 로컬 main 전체 빌드와 푸시 범위 검증

- 미커밋 변경이 섞이지 않도록 `52fbccb`를 별도로 체크아웃했다. macOS arm64, Java 21.0.6, Docker Testcontainers에서 CI와 같은 `./gradlew --no-daemon --console=plain build`를 실행했다. 28분 55초에 작업 10개가 새로 실행됐고 테스트 458개가 통과했다. 실패·오류·스킵은 각각 0개였다.
- 준비형 FCM 통합 테스트 6개와 공급자 단위 테스트 5개가 전체 실행에 포함됐다. 앱과 HTTP Mock 실행 JAR를 만들고 앱 JAR의 영수증 등록 명령과 V15 마이그레이션 포함을 확인했다. 장시간 부하 실험은 별도 Gradle 작업 범위다.
- GitHub main의 `16dd2c2`부터 로컬 `52fbccb`까지 74개 커밋, 최종 변경 파일 253개를 확인했다. 변경된 실험 JSON 63개가 모두 파싱됐고 `git diff --check`가 통과했다. 이 커밋들이 추가한 Git 파일 객체 695개의 키·토큰 패턴과 이력상의 인증 파일·빌드 산출물 경로 점검에서 일치 항목이 없었다. 최신 로컬 커밋은 사용자 검토와 푸시 승인 단계다.

## 2026-12-11 - main 푸시와 원격 CI 제한 초과

- 검토한 74개 커밋을 GitHub main에 푸시했고 로컬과 원격 HEAD가 `52fbccb`로 일치함을 확인했다. [Tests #16](https://github.com/tiemo0708/Notification-Lab/actions/runs/48743599055)
- Ubuntu 워크플로는 테스트 436개와 그중 FCM 관련 11개의 통과를 기록한 뒤 작업 시작 30분 14초에 취소됐다. GitHub 주석은 30분 작업 제한 초과를 취소 사유로 표시했고, 빌드 로그에 테스트 실패는 기록되지 않았다. [작업 로그와 주석](https://github.com/tiemo0708/Notification-Lab/actions/runs/48743599055/job/149841620008)
- 작업 제한을 40분으로 늘린 `09ceb23`을 로컬에 커밋했다. 워크플로 YAML을 파싱하고 이전 버전과 비교해 작업 제한 한 항목만 바뀌었음을 확인했다. 새 커밋의 원격 CI는 푸시 승인 후 확인할 항목이다.

## 2026-12-11 - 40분 제한에서 main 원격 CI 통과

- 승인한 `09ceb23`을 GitHub main에 푸시했다. 로컬 main과 원격 HEAD가 같은 커밋임을 확인했다.
- Ubuntu 24.04와 Java 21에서 `./gradlew --no-daemon --console=plain build`가 성공했다. Gradle 10개 작업이 실행됐고 새 테스트 458개가 통과했다. 실패·스킵은 각각 0개였고 FCM 관련 11개가 포함됐다. Gradle 빌드는 34분 26초, GitHub 작업 전체는 34분 37초였다. [Tests #17 작업 로그](https://github.com/tiemo0708/Notification-Lab/actions/runs/48749820451/job/149862514381)

## 2026-12-12 - 준비형 FCM 수락 미확정 지표

- 캠페인 앱에서 현재 FCM 수락 미확정 건수와 가장 오래된 미확정 건의 대기 시간을 Prometheus 게이지로 공개했다. 로컬에서 영수증 파일 완성 전 Worker 종료를 재현한 뒤 최초 관측은 1건·2.348233초, 등록 직전은 1건·7.352734초, 등록 뒤는 0건·0초였다. 같은 Worker에서 Kafka 미처리 0건과 재발송·중복 수락 0건을 확인했다. [지표 및 실험 기록](FCM_DEVICE_SMOKE.md#fcm-수락-미확정-지표)
- `09ceb23`에서 이 변경만 적용한 별도 체크아웃에서 `./gradlew --no-daemon --console=plain test --tests '*PreparedFcmCampaignIntegrationTest' --tests '*FcmPushProviderTest' --tests '*MonitoringIntegrationTest'`를 실행했다. 4분 6초에 12개가 새로 통과했고 실패·오류·스킵은 각각 0개였다.
- `4d06bbb`를 main에 푸시한 뒤 Tests #18의 첫 실행에서 458개 중 캠페인 동시 실행 테스트 1개가 `CannotAcquireLockException`으로 실패했다. FCM 영수증 파일 완성 전 종료 테스트는 통과했다. 같은 커밋으로 실패 작업을 재실행한 결과 Gradle 빌드는 34분 48초에 성공했고 458개 통과, 실패·스킵 각각 0개를 확인했다. [첫 실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/48920428847/job/150457990426) · [재실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/48920428847/job/150468895293)

## 2026-12-12 - 서로 다른 캠페인의 동시 시작 교착 상태 재현과 수정

- `4d06bbb` 격리본에서 Java 21과 Testcontainers의 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11을 사용했다. 두 앱이 새 DB에 각각 합성 대상 6명씩 청크 3건으로 인계했다. JUnit 반복과 잠금 수집은 임시 사본에서 실행했다.
- 첫 소유권 확인 뒤 두 번째를 시작한 기존 순서에서는 수정 전 20회 모두 성공했다. 두 스레드를 `CyclicBarrier`로 동시 출발시키면 10회 모두 `CannotAcquireLockException`이 발생했다. 각 회차에서 서로 다른 키의 두 `BATCH_JOB_INSTANCE` 삽입이 `JOB_INST_UN`의 같은 구간에서 교착 상태에 빠졌다.
- 회귀 테스트는 별도 세션이 번호 할당을 잡아 두 앱의 인스턴스 조회 시점을 맞춘다. 수정 전 5회 모두 두 공유 잠금과 교착 상태를 확인했다. 캠페인 전용 `JobRepository`의 생성·마지막 실행 조회에 `REPEATABLE_READ`를 적용한 뒤 같은 시점의 공유 잠금이 10회 모두 0개였다. 기존 순서 20회, 동시 출발 10회, 조회 직후 동기화 10회 모두 성공했다. 회차별로 알림·작업·대상·Outbox 각 12행, 대상별 ID와 소유권 해제를 대조했다. [SQL과 재현 명령](S7_CAMPAIGN_RECOVERY.md#서로-다른-캠페인의-동시-시작과-mysql-교착-상태)
- 임시 반복·수집 코드를 제거하고 `4d06bbb`에 이번 Java 변경만 적용한 격리본에서 `./gradlew --offline --no-daemon --console=plain build --rerun-tasks`를 실행했다. 26분 39초에 Gradle 작업 10개 실행, `CampaignBatchTest` 34개를 포함한 전체 458개 통과, 실패·오류·스킵 각 0개를 확인했다.
- 기존 로컬 변경이 있는 작업 폴더에서도 `./gradlew --offline --no-daemon --console=plain test --tests '*CampaignBatchTest.differentCampaignSessionsCanRunConcurrentlyWithoutSharingOwnership' --tests '*CampaignBatchTest.repositoryRejectsSecondApplicationWhileSameInstanceIsRunning' --rerun`으로 서로 다른 캠페인 동시 처리와 같은 캠페인 중복 시작 거절을 다시 검증했다. 두 테스트 모두 통과했다.
- `f4df2df`를 GitHub main에 푸시했다. Tests #19의 첫 실행에서 Gradle 작업 10개를 실행해 34분 32초에 빌드가 성공했다. 전체 458개 통과, 실패·스킵 각 0개였다. `CampaignBatchTest` 34개 중 서로 다른 캠페인의 동시 시작과 같은 캠페인의 중복 시작 거절도 통과했다. [원격 작업 로그](https://github.com/tiemo0708/Notification-Lab/actions/runs/48968422143/job/150613434469)

## 2026-12-12 - FCM 수락 미확정 60초 경보와 영수증 등록 후 해제

- 캠페인 앱의 미확정 건수와 최초 감지 시각 기준 최장 대기를 대조해 60초 이상이면 Prometheus에서 경보를 낸다. 조회 불가 상태는 30초 기준으로 별도 감지한다. Grafana에 건수·대기 시간·실제 경보 상태 패널을 추가했다. [경보 설정과 해석](S8_MONITORING.md#화면-읽는-순서)
- `f4df2df` 격리본에 이번 변경을 적용했다. `./gradlew --offline --no-daemon --console=plain test --tests '*MonitoringIntegrationTest' --rerun`이 1분 4초에 통과했다. Prometheus 3.13.5의 promtool 11개 사례와 Grafana 13.3.0의 패널 25개·쿼리 30개를 검증했다.
- 모의 FCM 수락 후 영수증 파일 완성 직전에 Worker를 강제 종료했다. 실제 60초 경과를 포함한 집중 테스트 1개가 2분 46초에 통과했다. 미확정 1건·3.737180초에 비활성, 1건·63.804578초에 경보 발생, 영수증 등록 후 0건·0초에 해제됐다. 모의 FCM 호출 1회, 고유 수락 1건, 재발송과 중복 수락 0건이었다. 같은 Worker에서 Kafka 끝 오프셋 1, 커밋 없음에서 커밋 1로 복구했다. [재현 명령과 시점별 기록](FCM_DEVICE_SMOKE.md#fcm-수락-미확정-60초-경보)
- 같은 격리본에서 `./gradlew --offline --no-daemon --console=plain build --rerun-tasks`로 31분 39초 동안 Gradle 작업 10개를 모두 새로 실행했다. 전체 458개 통과, 실패·오류·스킵 각 0개였다. 두 번째 장애 재현에서도 60.084508초에 경보가 발생했고 등록 후 약 8.90초에 해제됐다. 모의 FCM 호출은 1회였고 Kafka 끝·커밋 오프셋은 각각 1이었다.
- `9e4cbac`을 GitHub main에 푸시하고 [Tests #20 작업 로그](https://github.com/tiemo0708/Notification-Lab/actions/runs/48985101673/job/150666633984)를 확인했다. 첫 실행의 Gradle 빌드는 30분 43초가 걸렸다. Gradle 작업 10개를 실행했고 대시보드 통합 테스트와 준비형 FCM 통합 테스트 6개를 포함해 458개 통과, 실패·스킵 각 0개였다. CI 완료 뒤 원격 main과 로컬 HEAD가 일치했다.

### 준비형 FCM의 429 및 503 응답과 Worker 재시작

`9e4cbac` 격리본에서 모의 FCM이 첫 요청부터 60초간 `Retry-After: 60`을 붙여 요청을 거절하고 이후 요청에는 정상 수락을 반환하도록 했다. 응답별로 합성 알림 1건, 전용 Kafka 파티션 1개, Worker 1개를 사용했다. 첫 JVM과 소비자 그룹을 확인한 뒤 같은 발송 마커로 Worker를 한 번 재시작했다. 실제 FCM에 접속하지 않았다.

| 모의 응답 | 첫 요청 이후 재시작 직전 관측 | 재시작 후 경보 발생 시 최장 대기 | HTTP 호출 / 수락 | Kafka 끝 / 커밋 |
| --- | --- | --- | --- | --- |
| 429 | 68.124초, PENDING | 63.537초 | 1회 / 0건 | 1 / 없음 |
| 503 | 68.097초, PENDING | 60.808초 | 1회 / 0건 | 1 / 없음 |

- 처음에는 JVM이 살아 있었지만 소비자 그룹의 멤버는 0명이었다. 두 회차 모두 자동 재시도와 수락은 0건이었고 미확정 경보는 비활성이었다. 재시작하면 멤버는 한 명으로 돌아오지만 `ACCEPTANCE_UNKNOWN`으로 바뀌면서 영수증을 기다렸다. 새 경보는 DB 상태대로 발생했다.
- [FCM 공급자](../src/main/java/dev/jinhyeon/notificationlab/provider/FcmPushProvider.java)는 요청 전에 파일을 생성한다. 두 응답을 재시도 가능으로 분류하지만 [준비형 Worker](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedCampaignDelivery.java)는 거절 결과를 저장하지 않고 예외를 던진다. [오류 처리기](../src/main/java/dev/jinhyeon/notificationlab/campaign/prepared/PreparedFcmAcceptancePause.java)가 소비자를 중지한다. 재시작하면 같은 ID의 발송 마커만 남아 있어 공급자가 수락 여부를 미확정으로 판단한다.
- Java 21과 Testcontainers의 MySQL 8.4.8·Kafka 4.0.2·Redis 7.4.11·Prometheus 3.13.5·Grafana 13.3.0에서 6분 2초 동안 4개 통과, 실패·오류·스킵 각 0개였다. 대조군은 정상 수락 후 재전달 시 추가 호출 0회, 수락 후 응답 유실 시 재시작 후에도 미커밋이었다. 관찰용 2개 테스트의 통과는 현상이 재현됐다는 의미다. 기본 CI에는 포함하지 않았다.
- 이후에는 명시적 거절을 별도로 기록하고 모의 서버에서만 재시도 간격과 상한을 검증한다. 응답 유실 시 재발송 금지와 실제 발송 1회 제한은 그대로 둔다. [Firebase 재시도 지침](https://firebase.google.com/docs/cloud-messaging/scale-fcm#handling_retries) · [FCM 응답 코드](https://firebase.google.com/docs/cloud-messaging/error-codes)

재현하려면 저장소 루트에서 아래 명령으로 `9e4cbac`의 임시 사본에만 [관찰용 패치](experiments/prepared-fcm-rejection-probe-9e4cbac.patch)를 적용한다.

```bash
probe_dir="$(mktemp -d)"
git archive 9e4cbac | tar -x -C "$probe_dir"
git -C "$probe_dir" apply "$PWD/docs/experiments/prepared-fcm-rejection-probe-9e4cbac.patch"
(
  cd "$probe_dir" || exit 1
  ./gradlew --offline --no-daemon --console=plain test \
    --tests '*PreparedFcmCampaignIntegrationTest.probe*' \
    --tests '*PreparedFcmCampaignIntegrationTest.lostFcmResponseRemainsUnknownAfterWorkerProcessRestart' \
    --tests '*PreparedFcmCampaignIntegrationTest.onlyTheBoundSingleCampaignSendsAndCommitsItsReceipt' --rerun
)
```

## 2026-12-13 - 준비형 모의 FCM의 거절 기록과 자동 재시도

- 앞선 `9e4cbac` 진단에서 거절과 응답 유실을 구별하지 못했다. `V16`에 거절 횟수·마지막 코드·재시도 시각을 추가했다. 모의 FCM의 `429`·`503`만 재시도하고 실제 FCM의 1회 제한은 유지했다. DB와 Kafka 처리는 분리하고, 성공은 영수증을 저장한 뒤에만 커밋한다.
- 최초 시간 측정에서 단위 테스트 1개가 실패했다. Apache HttpClient 5.5.2가 취소된 응답을 닫으며 본문을 읽다가 `SocketException`을 던져 이미 받은 거절을 미확정으로 바꿨다. 두 단위 테스트를 임시 사본에서 60회·25회 반복했다. 모의 서버의 요청 본문을 읽지 않을 때 85회 중 33회, 끝까지 읽을 때 85회 중 31회 실패했다. 판정 결과를 먼저 보존한 뒤 같은 조건에서 각각 85회 모두 통과했다.
- `9e4cbac`에 이번 코드만 적용한 사본에서 JSON 오류 본문을 포함한 실측으로 재검증했다. 4분 5초에 단위 테스트 10개와 통합 테스트 4개가 통과했다. 실패·오류·스킵은 각 0개였다. `429`와 `503`은 각각 61.977초·61.919초 후에 추가 요청 1회로 수락됐고 같은 소비자가 커밋했다. 각 회차에서 재전달을 추가해도 고유 수락은 1건이었다.
- 연속 `503`은 11.910초·24.306초 간격으로 총 3번 요청한 뒤 `REJECTED`로 멈췄다. 별도 회차에서 재시도 시각의 재시작 간 보존을 확인하고 예약 시각을 앞당겨 수락 응답 유실을 재현했다. `ACCEPTANCE_UNKNOWN` 상태로 재시작해도 세 번째 호출은 없었다. 두 경우 모두 Kafka 끝 오프셋 1, 커밋 없음이었다. [실험 조건과 재현 명령](FCM_DEVICE_SMOKE.md#준비형-fcm의-거절과-재시도)
- 이어서 같은 사본에서 `./gradlew --offline --no-daemon --console=plain build --rerun-tasks`로 Gradle 작업 10개를 모두 실행했다. 29분 41초 동안 전체 467개가 통과했고 실패·오류·스킵은 각 0개였다. 기본 테스트의 거절 복구는 DB 예약을 앞당겨 확인했다. 기존 영수증 파일 완성 전 종료 실험에서 미확정 경보는 최장 대기 63.560초에 발생했고 영수증 등록 뒤 해제됐다.

## 2026-12-13 - 모의 FCM의 재시도 소진과 후속 알림 처리

- 변경 전 `b9a8d8e` 사본의 기존 통합 테스트에 정상 캠페인 한 건을 추가했다. 첫 건에 503을 세 번 응답하자 Worker 재시작 뒤에도 두 건은 `REJECTED`와 `PENDING`이었고, Kafka 끝 오프셋 2에 커밋이 없었다.
- `V17`은 준비형 FCM 행의 격리 시각과 `QUARANTINED` 상태를 추가한다. 세 번째 명시적 거절을 먼저 커밋한 뒤 같은 행에 격리 시각을 기록하고 Kafka 오프셋을 처리한다. 다건 테스트의 루프백 모의 서버에만 알림별 마커와 영수증을 적용했다. 실제 FCM의 1회 제한은 유지했다.
- 로컬에서 503 재시도 간격은 11.957초와 22.105초였다. 같은 소비자가 첫 건을 격리하고 다음 영수증을 저장하면서 커밋이 없음 → 1 → 2로 진행됐다. 두 건을 다시 발행하고 Worker를 재시작하자 끝·커밋이 4로 일치했다. HTTP 요청 총 4회, 고유 수락 1건, 중복 수락 0건이며 격리 시각은 바뀌지 않았다.
- 별도 회차에서는 재시도 시각을 앞당겼다. 429 세 번 후 격리 쓰기를 거부하자 커밋이 없었고, 장애 해소 후 재시작하자 첫 알림을 재발송하지 않고 두 번째 알림만 수락받아 2까지 커밋했다. 503 두 번 후 마지막 수락 응답을 끊으면 재시작 뒤 첫 건은 `ACCEPTANCE_UNKNOWN`, 다음 건은 `PENDING`이었다. MySQL도 강제 격리를 거부했다. 추가 요청과 Kafka 커밋은 없었다.
- 로컬 단위 테스트 10개와 통합 테스트 2개를 1분 20초에, 마지막 응답 유실 테스트 1개를 29초에 새로 실행했다. 13개 모두 통과했고 실패·오류·스킵은 각 0개였다. [실험 조건과 명령](FCM_DEVICE_SMOKE.md#모의-fcm의-재시도-소진과-격리)
- `b9a8d8e`에 이번 코드만 적용한 사본에서 `./gradlew --offline --no-daemon --console=plain build --rerun-tasks`를 실행했다. Gradle 작업 10개가 모두 실행됐고 37분 12초에 기본 테스트 469개가 통과했다. 실패·오류·스킵은 각 0개였다. 기본 테스트에서는 재시도 시각을 앞당긴다. 별도 영수증 저장 전 종료 회차에서 기존 미확정 경보는 대기 64.531초에 발생하고 영수증 등록 뒤 해제됐다. 이번에는 부하 실험과 AWS·실제 FCM 실행을 하지 않았다.

## 2026-12-14 - 준비형 FCM 격리 건수와 신규 격리 경보

- `QUARANTINED` 행을 보관하므로 최근 60초 안에 새로 격리된 건이 있을 때만 `NotificationFcmQuarantined` 경보를 낸다. 수락 미확정과 격리를 같은 SQL로 조회하고 공유 DB를 관찰하는 앱의 값은 역할별 최댓값으로 표시한다. 조회 실패나 15초를 넘긴 표본은 `NaN`으로 표시한다. 새 경보는 Prometheus에서 평가하며 외부 알림 채널은 연결하지 않았다.
- 로컬 Prometheus 3.13.5와 Grafana 13.3.0으로 새 통합 실행을 마쳤다. 59초에 테스트 1개가 통과했고 등록 패널 28개, PromQL 33개, promtool 사례 14개를 확인했다. 처음 추가한 단위 테스트에서는 Micrometer 1.15.12의 `SimpleMeterRegistry`를 자동 종료 대상으로 사용해 컴파일에 실패했다. `finally`에서 직접 닫도록 고친 뒤 단위 테스트와 실제 재시도 간격을 적용한 503 통합 테스트가 2분 24초에 모두 통과했다.
- 격리 후 9.554초에 경보 발생, 69.686초에 해제를 관측했다. Grafana에 등록된 추이 쿼리의 구간 결과 111개에서 값은 0 → 1 → 0건이었고 격리 보관은 1건이었다. 같은 소비자가 후속 알림을 한 번 수락받았다. Worker 재시작 후 같은 두 건을 다시 처리해도 격리 시각이 바뀌지 않았고 HTTP 요청은 총 4회, 중복 수락은 0건이었다. Kafka 끝·커밋 오프셋은 모두 4였다. [계측값과 재현 명령](FCM_DEVICE_SMOKE.md#모의-fcm-격리-지표와-경보)
- `a9841ee`에 이번 코드와 모니터링 설정만 적용한 사본에서 `./gradlew --offline --no-daemon --console=plain build --rerun-tasks`를 실행했다. 34분 22초에 Gradle 작업 10개를 새로 실행해 테스트 470개가 통과했다. 실패·오류·스킵은 각각 0개였다. 이 회차에서도 신규 격리는 0 → 1 → 0건이었고 수락 미확정이 발생한 다른 회차에서는 격리 경보가 비활성이었다. AWS와 실제 FCM은 사용하지 않았다.

## 2026-12-14 - 준비형 모의 FCM 격리 건 조회와 선택 재발송

- 로컬 모의 FCM에만 격리 목록·상세·선택 재발송 API를 추가했다. V18에서 모의 발송을 구분하고 원본과 새 캠페인 ID, 사유, 중복 위험 확인과 요청 시각을 기록한다. 원본을 잠근 뒤 새 캠페인·묶음·시작 요청과 감사 기록을 함께 커밋한다. 릴레이와 Worker는 저장된 모의 발송 설정을 대조한다. 실제 FCM과 V18 이전에 만든 행은 재발송 대상으로 노출하지 않는다.
- 503 세 번씩으로 격리한 두 건 중 한 건을 골라 동시에 재발송했다. 202와 200 응답은 같은 ID였고, 원본 두 건의 격리 시각은 그대로였다. Worker 재시작과 원본·대상 재전달을 포함해 HTTP 요청 7회, 수락 1건, 중복 수락 0건, Kafka 끝·커밋 오프셋은 모두 5였다. 감사 기록 저장을 거부한 회차에서는 새 캠페인과 Kafka 발행이 각각 0건이었다.
- 모의 설정이 빠진 Worker는 끝 3·커밋 2에서 발송 전에 중단했다. 429로 재발송까지 격리된 경우와 마지막 수락 응답이 유실된 경우 모두 추가 재발송은 409였다. 미확정 건은 Kafka 미커밋으로 유지됐다. 기본 통합 테스트는 다음 시도 예약만 앞당겼다.
- 실행 JAR 검증 두 회차에서는 실제 대기 시간을 적용했다. 첫 회차의 503 재시도 간격은 12.515초와 24.077초였다. 저장소의 모의 서버를 사용한 두 번째 회차는 생성 요청부터 격리 조회까지 38.299초가 걸렸다. 두 회차 모두 선택 재발송 후 앱을 재시작하고 다시 요청해 같은 기록을 받았다. 회차별 HTTP 호출 4회, 모의 수락 1건, Kafka 끝·커밋 오프셋은 각각 2였다. [조건·재현 명령과 결과](FCM_DEVICE_SMOKE.md#모의-fcm-격리-건-선택-재발송)
- 첫 로컬 선별 실행은 1분 50초에 Java 단위·통합 테스트 12개가 통과했다. 이후 조회 범위를 명시적 모의 행으로 좁히고 격리 경보 테스트에서 조회 API도 대조하도록 보완했다. `python3 -B -m unittest discover -s tools/fcm-smoke -v`에서 모의 서버와 기존 발송 도구 테스트 8개가 통과했다.
- `5faff9a`에 이번 Java 코드·마이그레이션·테스트만 반영한 사본에서 `./gradlew --offline --no-daemon --console=plain build --rerun-tasks`를 실행했다. 33분 40초에 Gradle 작업 10개를 새로 실행해 테스트 473개가 통과했다. 실패·오류·스킵은 각각 0개였다. 같은 빌드에서 503 거절을 세 번 재현하자 격리 후 6.425초에 Prometheus 경보가 발생했고 71.385초에 해제됐다. Grafana 추이 쿼리의 82개 표본에서 최근 1분 신규 격리는 0 → 1 → 0건으로 바뀌었다. 경보 발생 시 조회 API의 선택 가능 원본이 같은 한 건이었고 해제 후에도 격리 보관 건수는 1건이었다. AWS, 실제 FCM, 기기 수신과 부하 실험은 실행하지 않았다.

## 2026-12-14 - GitHub Actions 기본 테스트 네 그룹 분리

- `5faff9a`와 `fb27dd7`을 한 번에 푸시한 [Tests #22 첫 시도](https://github.com/tiemo0708/Notification-Lab/actions/runs/49187266172/job/151313786023)는 451개 통과를 기록하고 작업 제한 40분을 넘겨 취소됐다. 같은 커밋의 [두 번째 시도](https://github.com/tiemo0708/Notification-Lab/actions/runs/49187266172/job/151328859946)는 작업 35분 25초, Gradle 35분 5초로 473개가 통과했다. 두 실행 모두 분리 전 설정이다.
- 두 번째 로그에서 직전 테스트의 완료부터 다음 완료까지 걸린 시간을 클래스별로 합산했다. 준비형 FCM 통합 테스트가 약 554초, Worker 종료·강제 종료·재할당 세 클래스가 약 482초였다. 이 값에는 컨테이너 준비와 클래스 전환도 포함된다. 이를 기준으로 [GitHub Actions 매트릭스](https://docs.github.com/en/actions/how-tos/write-workflows/choose-what-workflows-do/run-job-variations)를 구성했다. 그룹별 과거 구간 합계는 `core` 약 540초, `provider` 약 572초, `recovery` 약 482초, `worker` 약 488초다. 새 CI의 실측값은 푸시 후 확인한다.
- [Gradle 8.14.5의 TestFilter](https://github.com/gradle/gradle/blob/v8.14.5/platforms/software/testing-base/src/main/java/org/gradle/api/tasks/testing/TestFilter.java)로 한 그룹에만 배정한다. 원래 기본 태그 제외, Java 21, Docker, 캐시, 작업별 40분 제한을 유지했다. `core`에서 앱과 HTTP Mock 실행 JAR을 만들고 다른 세 작업은 `test`를 실행한다. [그룹별 명령](../CONTRIBUTING.md#ci)
- YAML에서 네 명령을 추출해 실행 조건과 권한, 러너와 준비 단계가 기존 설정과 같은지 비교했다. 잘못된 그룹명은 실행 전에 거부했다. `test --test-dry-run`은 변경 전과 후 전체, 네 그룹 합계가 각각 58개 클래스·382개 항목으로 일치했다. 매개변수별 91건은 이 목록에 나오지 않아 실제 실행 로그로 별도 대조했다.
- `fb27dd7` 사본 네 개에 CI 변경만 적용했다. 같은 Mac에서 네 Gradle 명령에 `--offline --rerun-tasks`를 추가해 동시에 실행했다. 16분 2초에 472개 통과, 1개 실패, 스킵 0개였다. 원격 473개와 테스트명·매개변수별 항목이 일치했고 중복과 누락은 각 0개였다.
- 첫 실행의 `WorkerQuotaIntegrationTest.twoApplicationsShareBudgetAndWaitWithoutClaimsOrOffsets`에서 앱 두 개가 각각 `TIMEOUT` 한 번, 허가 0건, 소비자 중지를 기록했다. Redis 클라이언트 제한은 100ms다. 발송 허가 전 중지로 10초 안에 수락 상태를 관측하지 못했다. 통신 지연의 근본 원인은 이 로그만으로 특정하지 못했다. 테스트의 시간 제한, 판정 조건이나 Worker 코드는 바꾸지 않았다.
- 코드와 설정을 그대로 두고 `worker`만 다시 실행하자 8분 16초에 108개가 통과했다. 이후 네 사본을 새로 만들어 두 번째 병렬 실행을 진행했다. Java 21과 Gradle 8.14.5를 사용했고 네 작업이 로컬 Docker의 10 CPU·약 7.75 GiB를 공유했다.

| 두 번째 로컬 병렬 실행 | 클래스 | 통과 | 프로세스 시작부터 종료까지 |
| --- | ---: | ---: | ---: |
| `core` | 38 | 285 | 13분 26초 |
| `provider` | 7 | 69 | 13분 13초 |
| `recovery` | 3 | 11 | 11분 00초 |
| `worker` | 13 | 108 | 13분 37초 |

- 실행 로그의 클래스명·테스트명·매개변수 표기를 묶어 [분리 전 원격 성공 로그](https://github.com/tiemo0708/Notification-Lab/actions/runs/49187266172/job/151328859946)와 건별로 비교했다. 차이와 중복은 0건이다. JUnit XML 집계도 61개 클래스·473개 통과, 실패·오류·스킵 각 0개였다. `core`에서 앱과 HTTP Mock의 실행 JAR 두 개를 확인했다.
- 네 작업 동시 시작부터 전체 완료까지 817.08초가 걸렸다. 직전 단일 로컬 빌드 33분 40초보다 약 20분 3초 짧았다. 성공한 한 회차씩의 관측치다. 병렬 작업의 실행 시간 합계는 커질 수 있다. 이후 원격에서 측정한 값은 아래에 따로 기록했다.

### 원격 병렬 실행 결과

- 2026-12-14에 `47bbbcb`를 `main`에 푸시했다. [Tests #23](https://github.com/tiemo0708/Notification-Lab/actions/runs/49209690882)은 한국 시간 13시 04분 29초에 시작했고 네 작업은 모두 13시 04분 33초에 시작했다. 마지막 작업이 13시 15분 59초에 끝나고 워크플로는 13시 16분 00초에 성공으로 완료됐다.
- [Tests #22의 성공한 두 번째 시도](https://github.com/tiemo0708/Notification-Lab/actions/runs/49187266172/job/151328859946)와 비교했다. 첫 작업 시작부터 마지막 작업 완료까지 35분 25초에서 11분 26초로 23분 59초(67.7%) 단축됐다. 워크플로 시작부터 완료까지는 35분 30초에서 11분 31초로 줄었다. 작업별 시간의 합은 35분 25초에서 44분 44초로 늘었다. 성공한 한 회차씩 비교한 값이며 #22의 취소된 첫 실행은 제외했다.

| 작업 | 통과 | 작업 시간 |
| --- | ---: | ---: |
| [core](https://github.com/tiemo0708/Notification-Lab/actions/runs/49209690882/job/151386239510) | 285 | 11분 09초 |
| [provider](https://github.com/tiemo0708/Notification-Lab/actions/runs/49209690882/job/151386239532) | 69 | 11분 26초 |
| [recovery](https://github.com/tiemo0708/Notification-Lab/actions/runs/49209690882/job/151386239418) | 11 | 10분 51초 |
| [worker](https://github.com/tiemo0708/Notification-Lab/actions/runs/49209690882/job/151386239119) | 108 | 11분 18초 |

네 작업의 로그를 합쳐 클래스·테스트명·매개변수를 대조했다. 분리 전과 같은 61개 클래스의 473개 테스트가 모두 통과했다. 실패·스킵·누락·중복은 각 0건이었다. 로컬 첫 실행에서 Redis 타임아웃을 기록한 두 앱의 한도 공유 테스트도 원격 첫 시도에 통과했다.

## 2026-12-14 - 모의 FCM 격리 건 재발송 중 수락 응답 유실과 Worker 재시작

- 로컬 [준비형 FCM 통합 테스트](../src/test/java/dev/jinhyeon/notificationlab/provider/PreparedFcmCampaignIntegrationTest.java)에 원본 격리와 재발송 응답 유실을 연결한 시나리오를 추가했다. 모의 서버가 알림 ID와 공급자 메시지 이름을 저장한 뒤 응답을 끊는다. 발송 코드와 경보 규칙은 유지했다.
- 실제 재시도 간격 11.753초·22.114초로 503 거절 세 번을 확인했다. 원본 격리 후 새 건을 한 번 수락했다. Worker JVM 재시작 전후와 영수증 등록 직전까지 Kafka 끝 2·커밋 1, HTTP 호출 4회·수락 1건이었다. 원본 재요청은 200과 같은 기록, 새 건 재발송은 409였다.
- 신규 격리 경보가 해제된 뒤에도 원본은 보관됐다. 재발송 건의 미확정 대기 65.597초 표본에서 Prometheus와 Grafana 경보가 발생했다. 모의 수락 기록을 새 건에 등록하자 같은 소비자가 커밋 2까지 처리했다. 등록 명령 성공 확인 약 14.85초 뒤 경보 해제와 미확정 0건을 확인했다. 재시작 후 추가 호출과 중복 수락은 각 0건이었다. [관측표와 재현 명령](FCM_DEVICE_SMOKE.md#격리-건-재발송-중-모의-fcm-수락-응답-유실)
- `-PpreparedFcmRetryTiming=true`로 새 테스트 한 건을 실행해 3분 40초에 통과했다. `47bbbcb`에 이번 통합 테스트만 적용한 사본에서 `./gradlew --offline --no-daemon --console=plain test --rerun -PciTestGroup=provider`를 실행했다. 13분 22초에 7개 클래스의 70건이 통과했고 실패·오류·스킵은 각각 0건이었다. 다른 CI 그룹과 원격 CI, 실제 FCM·기기 수신·AWS는 실행하지 않았다.
- 두 번째 회차는 503 재시도 예약만 앞당겼다. 미확정 69.974초 표본에서 경보가 발생하고 영수증 등록 명령 성공 확인 후 약 14.41초에 해제됐다. 첫 회차와 마찬가지로 커밋은 1에서 2로 바뀌었으며 재시작 후 추가 호출과 중복 수락은 없었다.

### Tests 24 원격 CI

- 2026-12-14에 `main`을 `47bbbcb`에서 `504c262`로 일반 푸시했다. [Tests #24 첫 실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/49215031288/attempts/1)은 한국 시간 13시 50분 03초에 시작해 14시 02분 55초에 실패로 끝났다. [새 응답 유실 테스트를 포함한 provider 70건](https://github.com/tiemo0708/Notification-Lab/actions/runs/49215031288/job/151403380692), core 285건, recovery 11건은 모두 통과했다.
- [첫 worker 실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/49215031288/job/151403380937)에서 108건 중 `MonitoringIntegrationTest` 한 건이 실패했다. [157행](../src/test/java/dev/jinhyeon/notificationlab/monitoring/MonitoringIntegrationTest.java#L157)은 30초 구간의 처리 시간 p95가 두 개이며 모두 유한한 양수인지 확인한다. 로그에는 `AssertionError`와 행 번호만 있어 어떤 조건에서 실패했는지 확정하지 못했다.
- `504c262` 사본에서 `./gradlew --offline --no-daemon --console=plain test --rerun --tests '*MonitoringIntegrationTest'`로 단독 검증했다. 1분 3초에 한 건이 통과했고 실패·오류·스킵은 없었다. 코드 변경 없이 [worker만 재실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/49215031288/job/151408377295)해 10분 47초에 108건이 전부 통과했다.
- [최종 실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/49215031288)은 한국 시간 14시 14분 29초에 성공했다. 첫 시작부터 재실행 완료까지 24분 26초가 걸렸다. 성공한 작업 네 개의 로그에서 61개 클래스 474건의 통과를 확인했다. 첫 시도와 테스트 이름·매개변수를 대조해 누락·중복·스킵이 각 0건임을 확인했다.

## 2026-12-14 - 모니터링 처리 시간 p95 수집 순서 보완

- [Tests #24의 첫 worker 실행](https://github.com/tiemo0708/Notification-Lab/actions/runs/49215031288/job/151403380937)에서 실패한 `504c262`의 모니터링 통합 테스트를 별도 사본에서 반복했다. 시도 횟수는 HTTP 호출 전에 올라가고 처리 시간은 결과 저장 뒤에 기록된다. 이 사이에 실시간 앱을 수집하도록 맞추자 30초 내 누적 표본이 `[4]`인 회차는 실시간 p95가 빠졌고, `[4, 4]`인 회차는 `NaN`이 나왔다. 원격에는 해당 값이 없어 당시 실패 형태를 특정할 수 없다.
- 역할별 처리 시간 히스토그램의 누적값이 처음에 1, 복구 후 4로 수집됐는지 확인한다. 두 역할의 시도율과 p95를 대시보드 쿼리 33개보다 먼저 검증하고 역할별 값을 기록한다. 30초 조회 범위와 양수·유한성 조건을 유지했다.
- `./gradlew --offline --no-daemon --console=plain test --rerun --tests '*MonitoringIntegrationTest'`로 일반 조건은 수정 전후 각 4회 통과했다. 수집 순서를 맞춘 경우 본문까지 실행한 회차 중 수정 전 2회 실패, 수정 후 2회 통과했다. 별도 1회는 Kafka 컨테이너가 `Text file busy`로 시작하지 못해 다시 실행했다. 수정본에서 첫 처리 표본 확인만 제거한 사본은 실시간 p95 누락으로 다시 실패했다. [수집 시점 재현 명령과 결과](S8_MONITORING.md#처리-시간-p95-검증의-수집-순서)
- 같은 단독 실행 명령에 `-PciTestGroup=worker`를 추가해 1분 11초에 통과했다. 수정 후 본문을 실행한 총 7회 모두 두 역할의 처리 시간 누적값 1 → 4, HTTP Mock 수락 8건, 캠페인 lag 3 → 0, 앱 종료 뒤 lag 시계열 소멸을 확인했다. 모니터링 통합 테스트에 한정한 로컬 검증으로 전체 테스트와 원격 CI는 실행하지 않았다.

## 2026-12-14 - 준비형 FCM의 발송 전 MySQL 기록과 별도 저장 경로 인계

- `bc4ac7f`에 동일한 인계 테스트를 적용하고, 합성 알림 한 건을 수락한 모의 FCM의 응답 유실과 MySQL의 첫 미확정 상태 쓰기 거부를 겹쳤다. Worker A를 강제 종료한 뒤 같은 Kafka 그룹의 B가 A의 발송 마커를 읽으면 총 1회 호출·수락했다. 빈 폴더로 바꾸자 총 2회 호출·수락해 호출 횟수 검증이 실패했다.
- 준비형 FCM의 첫 호출과 거절이 확인된 재시도에 V19의 `prepared_fcm_send_claim`을 적용했다. 캠페인 ID와 시도 번호를 기본 키로 두고 HTTP 호출 전에 별도 트랜잭션으로 커밋한다. 결과를 모른 채 동일한 시도를 인계받으면 영수증을 기다린다. 로컬 영수증을 먼저 확인하며 실제 FCM의 단건 제한은 유지한다.
- 수정 후 두 폴더 조건을 2분 23초에 검증했다. 각각 모의 수락 1건, 중복 수락 0건이었다. B는 `ACCEPTANCE_UNKNOWN`과 Kafka 미커밋을 유지했다. 확인된 영수증을 등록한 뒤 같은 소비자가 `ACCEPTED`를 읽어 오프셋 1을 커밋했다. 발송 전 INSERT 거부 실험도 1분 37초에 통과했다. 거부 중에는 HTTP 호출 0회, DB 복구 뒤 B의 호출·수락은 각각 한 번이었다.
- `./gradlew --offline --no-daemon --console=plain test --rerun -PciTestGroup=provider`를 실행해 15분 10초에 7개 클래스 72건을 통과했다. 실패·오류·스킵은 0건이다. Gradle은 컴파일 등 6개 작업의 결과를 재사용했고 테스트는 새로 실행했다. 같은 폴더와 빈 폴더 인계, 선점 실패, 거절 후 재시도·격리·선택 재발송, 경보와 영수증 복구를 검증했다.
- 별도 사본에서 Java 디버거로 발송 시도 커밋 직후, 공급자 메서드 진입 시점에 Worker A를 강제 종료했다. 1분 16초에 통과했다. HTTP 호출과 수락이 0건인 상황에도 B가 자동 재발송하지 않아 미확정·미커밋이 유지됐다. 두 JVM의 저장 경로를 로컬에서 분리한 검증이다. 이번 변경의 다른 CI 그룹·원격 CI·EC2·실제 FCM 및 기기 수신은 미실행이다. [인계·발송 직전 종료 실험](FCM_DEVICE_SMOKE.md#발송-마커를-공유하지-않는-worker의-인계)

### Tests 26 원격 CI와 로컬 Worker 인계

- 2026-12-14에 `main`을 `bc4ac7f`에서 [`8e67372`](https://github.com/tiemo0708/Notification-Lab/commit/8e673724edfad183b7dabdb29a4c4996b1f96f7d)로 푸시했다. [Tests #26](https://github.com/tiemo0708/Notification-Lab/actions/runs/49237016861)은 16:39:08~16:53:14 KST에 첫 시도로 통과했다. 전체 14분 6초, 첫 작업 시작부터 마지막 작업 완료까지 14분 2초다.
- Ubuntu 24.04와 Java 21에서 [테스트 워크플로](../.github/workflows/test.yml)가 `core`는 `build`, 나머지는 `test`로 네 그룹의 테스트를 새로 실행했다. `core` 285건, [`provider`](https://github.com/tiemo0708/Notification-Lab/actions/runs/49237016861/job/151474226365) 72건, `recovery` 11건, [`worker`](https://github.com/tiemo0708/Notification-Lab/actions/runs/49237016861/job/151474226554) 108건으로 총 61개 클래스 476건이 통과했다. 실패·스킵·중복 0건이다. 직전 474건을 모두 포함하고 발송 시도 기록 실패와 새 Worker의 마커 없는 인계 검증이 한 건씩 추가됐다. 모니터링 p95 테스트도 통과했다.
- 같은 커밋을 별도 경로에 추출해 `./gradlew --offline --no-daemon --console=plain bootJar`로 빌드했다. Mac에서 [모의 수락 응답 유실과 MySQL의 미확정 상태 기록 거부](FCM_DEVICE_SMOKE.md#발송-마커를-공유하지-않는-worker의-인계)를 직접 실행 및 인계용 실행 도구로 각 한 번 재현했다. 매회 격리한 MySQL·Kafka·Redis와 모의 FCM을 유지하고 서로 다른 빈 폴더에서 Worker JVM 두 개를 순차 실행했다.
- 두 회차 모두 합성 알림 한 건을 수락한 후 A의 기록이 실패해 DB에 `PENDING`과 시도 한 건이 남았다. A를 강제 종료하고 B가 인계한 뒤에는 `ACCEPTANCE_UNKNOWN`, Kafka 끝 1·커밋 없음이었다. 모의 서버가 저장한 영수증을 등록하자 B의 같은 소비자가 `ACCEPTED`를 확인하고 오프셋 1을 커밋했다. 회차별 HTTP 호출 1회, 수락 1건, 중복 수락 0건이었고 영수증이 일치했다. 각 실행의 임시 컨테이너와 볼륨은 모두 제거했다. 이 검증 범위는 로컬 프로세스 종료까지이며 EC2 호스트 중지와 실제 FCM 수신은 포함하지 않는다.

## 2026-12-14 - 서울 EC2 두 대의 준비형 FCM 인계

- `8e67372`의 동일한 실행 JAR을 서울 EC2 두 대에서 순차 기동했다. Mac에 격리한 공용 서비스와 모의 FCM을 유지했다. 대상은 준비형 합성 알림 한 건이며 [실험 절차](FCM_DEVICE_SMOKE.md#서울-ec2-두-대의-준비형-fcm-인계)와 [시각별 관측값](experiments/prepared-fcm-seoul-handoff-2026-12-14.json)을 남겼다.
- A에서 모의 수락 응답 유실과 MySQL 상태 기록 거부를 확인하고 EC2를 일반 중지했다. B는 A의 파일 없이 `ACCEPTANCE_UNKNOWN`과 Kafka 미커밋을 유지했다. 모의 수락 기록으로 영수증을 등록하자 같은 소비자가 `ACCEPTED`를 확인하고 오프셋 1을 커밋했다. 총 수락 1건, B의 재발송·누락·중복 수락 0건이다.
- 17:07:26 KST에 시작을 요청해 17:13:58에 A, 17:16:35에 B의 중지를 확인했다. A의 JAR은 메모리 파일 시스템에만 두고 임시 리스너는 일회성 서비스로 기동했다. A 중지 후 재접속하지 않았다. B의 임시 디렉터리와 2222번 리스너가 사라지고 기존 22번 리스너가 유지된 것을 확인했다. 추가한 SSH 두 규칙을 삭제한 뒤 원래 두 규칙의 ID·프로토콜·포트·소스가 일치했다. 이번 실험의 로컬 컨테이너·볼륨·네트워크도 정리했다.

## 2026-12-14 - 로컬 준비형 FCM 대기 Worker 자동 인계

- `8e67372` 사본에서 Gradle 8.14.5와 Java 21로 `gradle --no-daemon --offline --console=plain bootJar`를 실행했다. 격리한 쓰기 캐시와 공유 읽기 전용 의존성 캐시를 사용해 빌드 작업 5개를 새로 실행했다. 이미 실행 중인 두 Worker를 대상으로 로컬 장애 실험 두 건을 새로 수행했다. 전체 Gradle 테스트와 원격 CI는 이번 실험에서 다시 실행하지 않았다.
- 직전 실험의 MySQL 쓰기 거부는 담당 리스너를 먼저 중지시켰다. 이번에는 수락 응답을 유실시킨 뒤 DB 미확정 상태와 두 Kafka 멤버, A의 파티션 소유를 확인했다. A에 종료 신호를 보낸 뒤 B가 영수증 대기 로그를 남기기까지 정상 종료 1.157초, 강제 종료 43.204초가 걸렸다. 각각 한 번씩 측정했다.
- 두 경우 모두 추가 HTTP 호출 없이 영수증을 기다렸고, 등록 후 같은 B 멤버가 오프셋 1을 커밋했다. 합성 알림 총 두 건, 모의 수락 두 건, 누락·중복 수락 0건이다. 각 회차의 컨테이너·볼륨·네트워크를 정리했다. [측정 방법과 해석](FCM_DEVICE_SMOKE.md#대기-중인-worker의-자동-인계) · [원본에서 집계한 결과](experiments/prepared-fcm-local-standby-2026-12-14.json)

## 2026-12-14 - 서울 EC2 대기 Worker의 자동 인계

- 로컬 종료 방식 비교와 같은 `8e67372` JAR로 서울에서 호스트 중지 실험 한 건을 새로 실행했다. 실험용 임시 스크립트 `python3 standby.py seoul`과 `python3 start_remote.py <회차> <A|B> <호스트>`로 Mac의 공유 서비스와 두 EC2의 Worker를 연결했다. 전체 Gradle 테스트와 원격 CI는 다시 실행하지 않았다. [측정 방법과 해석](FCM_DEVICE_SMOKE.md#서울-ec2-대기-worker의-자동-인계) · [시각·상태별 결과](experiments/prepared-fcm-seoul-standby-2026-12-14.json)
- 모의 수락 직후 응답이 유실된 합성 알림 한 건을 대상으로 A의 EC2 일반 중지를 요청했다. 약 44초 후 대기하던 B가 인계했고, 영수증 등록 전까지 `ACCEPTANCE_UNKNOWN`과 Kafka 미커밋을 유지했다. 등록 명령 시작 2.734초 뒤 같은 B 멤버의 오프셋 1 커밋을 관측했다. MySQL 영수증 일치, 수락 1건, B의 추가 호출·누락·중복 수락 0건을 확인했다.
- 18:08:38 KST에 두 서버 시작을 요청하고 18:13:29에 A, 18:15:16에 B의 중지를 확인했다. A의 임시 리스너와 메모리 파일 시스템은 호스트 중지로 종료했고 이후 재접속하지 않았다. B의 임시 파일과 2222번 리스너 제거 및 기존 22번 리스너 유지를 확인했다. 추가한 SSH 규칙 두 개를 제거한 뒤 기존 두 규칙의 ID·프로토콜·포트·소스가 일치했다. Mac의 실험용 컨테이너·볼륨·네트워크 잔여 수는 각각 0개였다.

## 2026-12-14 - 로컬 Kafka 세션 제한과 자동 인계

- 기본 테스트와 분리한 `preparedFcmStandbyTrial`을 추가했다. `8e67372` 사본에 이번 테스트와 Gradle 작업만 반영하고 Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmStandbyTrial --fail-fast`를 실행했다. 네 회차를 새로 실행해 모두 통과했다. 실패·스킵은 0건, 빌드는 6분 19초였다. 테스트 컴파일과 실험은 새로 실행했고 선행 작업 5개는 최신 상태였다.
- 두 Worker의 하트비트를 3초로 유지했다. 담당 JVM 강제 종료부터 기존 대기 Worker의 영수증 대기 로그까지 세션 45초에서 45.989초, 세션 9초에서 7.227·7.243·7.548초였다. 단축 조건 세 번 모두 10초 이내였다. 정상 30건과 응답 유실 후 10초 대기 중에는 네 회차 모두 추가 재할당을 관측하지 않았다.
- 매번 인계 후에도 `ACCEPTANCE_UNKNOWN`과 오프셋 30을 유지했다. 영수증 등록 후 같은 소비자가 31을 커밋했고 후속 한 건을 처리해 32에 도달했다. 합성 알림 128건의 DB 영수증과 모의 수락 기록이 일치했다. 추가 발송·누락·중복 수락 각 0건이다. [재현 방법과 한계](FCM_DEVICE_SMOKE.md#로컬-kafka-세션-제한과-자동-인계) · [JUnit 집계](experiments/prepared-fcm-local-session-2026-12-14.json)
- 기존 로컬 변경도 포함한 별도 사본에서 기본 `test`에 `PreparedFcmCampaignIntegrationTest`의 메서드 세 개를 지정했다. `confirmedReceiptResumesTheSameConsumerWithoutAnotherSend`와 `newHostWithoutMarkersMustNotResendAfterLostResponseAndFailedUnknownWrite` 두 건을 새로 실행해 통과했다. 새 비교 실험은 태그로 제외됐다. 실험용 컨테이너는 종료됐고 앱 기본값은 유지했다. 전체 테스트·원격 CI·AWS·실제 FCM은 이번에 실행하지 않았다.

## 2026-12-14 - 로컬 Worker 일시 정지와 복귀

- `8e67372` 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmPauseTrial --fail-fast`로 5초 → 12초 → 12초 → 5초를 새로 실행했다. 네 건 모두 정합성 검증 통과, 실패·스킵 0건이었다. 빌드 5분 54초 중 작업 두 개는 새로 실행했고 선행 작업 다섯 개는 최신 상태였다. [실험 방법과 결과](FCM_DEVICE_SMOKE.md#로컬-worker-일시-정지와-복귀) · [관측값](experiments/prepared-fcm-local-pause-2026-12-14.json)
- 세션 9초·하트비트 3초에서 5초 정지 두 번은 소유권이 유지됐다. 12초 정지 중 인계는 10.694초와 7.440초로 10초 기준을 1/2회 충족했다. 두 경우 모두 기존 JVM은 새 멤버 ID로 복귀했고 인계받은 Worker가 다음 알림도 발송했다.
- 각 회차에서 31번째 모의 수락 응답이 유실됐다. 복귀 후에도 `ACCEPTANCE_UNKNOWN`과 커밋 오프셋 30을 유지했다. 확인한 영수증 등록 후 31, 후속 발송 후 32를 커밋했다. 일시 정지 실험의 합성 알림 128건과 DB·모의 서버 영수증이 모두 일치했다. 재발송·누락·중복 수락은 0건이었다.
- 기존 로컬 변경을 포함한 별도 사본에서 `test`로 영수증 등록과 별도 호스트 인계 회귀 두 건을 새로 실행해 통과했다. 함께 지정한 두 장시간 실험은 기본 테스트에서 제외됐다. 공통 코드를 사용하는 `preparedFcmStandbyTrial`도 새로 실행해 강제 종료 네 건을 통과했다. 세션 45초에서 43.293초, 세션 9초에서 7.493·7.779·7.838초였다. 두 작업 합산 빌드는 7분 14초였다. 일시 정지 실험과 별도로 집계했다.
- 이번 로컬 실험용 컨테이너가 종료된 것을 확인했다. 앱 기본값과 운영 코드는 변경하지 않았다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-14 - 로컬 Kafka 하트비트 간격과 인계 시간

- `8e67372` 사본에 준비형 모의 FCM의 실험용 Gradle 작업과 테스트를 반영했다. Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmHeartbeatTrial`을 실행했다. 12회 모두 새로 실행해 정합성 검증을 통과했고 실패·스킵은 0건이었다. 빌드는 17분 49초였다. [회차별 인계 시점](FCM_DEVICE_SMOKE.md#로컬-kafka-하트비트-간격과-인계-시간) · [JUnit 집계](experiments/prepared-fcm-local-heartbeat-2026-12-14.json)
- 세션 9초에 하트비트 3초와 1초를 교차 비교했다. 12초 정지 때 10초 이내 인계는 2/4회와 4/4회, 최장과 최단의 차이는 3.133초와 0.852초였다. 목표를 넘긴 두 회차에서 할당 로그는 각각 10.608초와 10.823초에 관측됐고 첫 읽기까지 74ms와 45ms가 더 걸렸다. 5초 정지 네 번은 같은 담당자를 유지했다.
- 매회 미확정 건의 오프셋을 30에 유지하고 영수증 등록 후 31, 후속 알림 처리 후 32로 커밋했다. 알림별 DB 시도 한 건, 모의 수락 384건과 DB 영수증이 일치했다. 재발송·누락·중복 수락은 0건이었다. 시간 목표는 정합성과 별도로 집계했다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`에 관련 메서드 다섯 개를 지정했다. 영수증 등록과 별도 호스트 인계 회귀 두 건을 새로 실행해 통과했고, 장시간 실험 세 개는 태그로 제외됐다. 빌드는 1분 4초였다. 이번 실험용 Docker 자원 정리를 확인했다. 앱 기본값은 유지했다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 로컬 캠페인 조회 부하와 Kafka 인계 시간

- `8e67372` 사본에 준비형 모의 FCM의 실험용 Gradle 작업과 테스트를 반영했다. Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmLoadTrial --fail-fast`를 실행했다. 6회 모두 새로 실행해 정합성을 확인했고 실패·스킵은 0건이었다. 빌드는 8분 51초였다. [조건과 해석](FCM_DEVICE_SMOKE.md#로컬-캠페인-조회-부하와-kafka-인계-시간) · [JUnit 집계](experiments/prepared-fcm-local-load-2026-12-15.json)
- 세션 9초·하트비트 1초에서 대기 Worker에 동시 조회 8개를 유지했다. 조회 3,165,504건 중 464,969건이 담당 JVM 정지 중 완료됐다. 정상 처리와 5초 정지 두 번에 불필요한 재할당은 없었다. 12초 정지 네 번 모두 10초 이내에 인계했다. 전날 추가 조회가 없었던 네 번과 비교해 인계 중앙값은 8.891초에서 9.337초로, 최장은 9.514초에서 9.935초로 늘었다.
- 가장 느린 회차는 할당 로그까지 9.888초, 이후 첫 읽기까지 47ms 걸렸다. 매회 미확정 상태로 오프셋 30을 유지하고 모의 영수증 등록 후 31, 후속 발송 후 32를 확인했다. 합성 알림 192건의 모의 수락과 DB 영수증이 모두 일치했다. 재발송·누락·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`에 관련 메서드 여섯 개를 지정했다. `confirmedReceiptResumesTheSameConsumerWithoutAnotherSend`와 `newHostWithoutMarkersMustNotResendAfterLostResponseAndFailedUnknownWrite`를 새로 실행해 두 건 모두 통과했다. 장시간 실험 네 개는 태그로 제외됐다. 빌드는 1분 2초였다. 이번 Docker 자원 정리를 확인했다. 앱 기본값을 유지했고 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 로컬 Kafka 통신 지연과 인계 시간

- `8e67372`의 격리 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmKafkaDelayTrial --fail-fast`를 실행했다. 12회 모두 새로 실행해 정합성을 확인했고 실패·스킵은 0건이었다. 빌드는 17분 50초였다. [인계 시간 분석](FCM_DEVICE_SMOKE.md#로컬-kafka-통신-지연과-인계-시간) · [JUnit 집계](experiments/prepared-fcm-local-kafka-delay-2026-12-15.json)
- 세션 9초·하트비트 1초·대기 Worker 동시 조회 8개에서 두 Worker의 Kafka 통신에만 편도 0ms와 50ms를 교차 적용했다. 추가 리스너가 안내한 주소와 두 그룹 멤버의 하트비트를 확인했다. 12초 정지 때 10초 이내 인계는 4/4회와 3/4회, 인계 중앙값은 8.801초와 9.6395초였다. 5회차에는 재참여 요청 전달까지 9.578초, 할당까지 291ms, 첫 읽기까지 241ms가 걸려 총 10.110초였다.
- 정상 처리와 5초 정지 네 번에 불필요한 재할당은 없었다. 모든 회차에서 영수증 등록 전 커밋 오프셋 30, 등록 후 31, 후속 발송 후 32를 확인했다. 합성 알림 384건의 모의 수락 기록과 DB 영수증이 일치했다. 누락·재발송·중복 수락·조기 커밋은 없었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`에 관련 메서드 일곱 개를 지정했다. 영수증 등록과 별도 호스트 인계 회귀 두 건을 새로 실행해 통과했고 장시간 실험 다섯 개는 태그로 제외됐다. 빌드는 1분 5초였다. 이번 Docker 자원 정리를 확인했다. 앱 기본값을 유지했고 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 로컬 Kafka 왕복 지연에서 세션 9초와 8초 비교

- `8e67372`의 격리 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmSessionDelayTrial --fail-fast`를 실행했다. 12회 모두 새로 실행해 정합성 검증을 통과했다. 실패·스킵은 0건이고 빌드는 18분 19초였다. [세션별 인계 시간과 검증 범위](FCM_DEVICE_SMOKE.md#로컬-kafka-왕복-지연에서-세션-9초와-8초-비교) · [JUnit 집계](experiments/prepared-fcm-local-session-delay-2026-12-15.json)
- 하트비트 1초·동시 조회 8개·Kafka 편도 지연 50ms를 유지했다. 12초 정지 시 10초 안에 인계한 횟수는 9초 세션 1/4회, 8초 세션 4/4회였다. 인계 중앙값은 10.188초에서 9.1895초로 줄었다. 정지부터 그룹 재참여 요청까지 중앙값은 9.512초와 8.6515초, 요청 이후 첫 읽기까지는 524.5ms와 542ms였다.
- 정상 처리와 5초 정지 네 번에서 불필요한 재할당이 없었다. 미확정 상태에서 커밋 오프셋 30을 유지하고 영수증 등록 후 31, 후속 발송 후 32를 확인했다. 합성 알림 384건의 모의 수락 기록과 DB 영수증이 일치했다. 누락·재발송·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`에 관련 메서드 여덟 개를 지정했다. 영수증 등록과 별도 호스트 인계 회귀 두 건을 새로 실행해 통과했고 장시간 실험 여섯 개는 태그로 제외됐다. 빌드는 1분이었다. 이번 Docker 자원 정리를 확인했다. 앱 기본값을 유지했고 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 로컬 세션 8초에서 Worker 6초와 7초 정지

- `8e67372`의 격리 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5에서 `preparedFcmShortPauseTrial` 12회와 정지 시점을 조정해 추가한 4회를 새로 실행했다. 빌드 시간은 각각 17분 41초와 5분 55초였다. 두 번째 빌드의 선행 작업 5개는 최신 상태였다. 16회 모두 정합성 검증을 통과했고 실패·스킵은 0건이었다. [조건과 결과](FCM_DEVICE_SMOKE.md#로컬-세션-8초에서-worker-6초와-7초-정지) · [관측값](experiments/prepared-fcm-local-short-pause-2026-12-15.json)
- 세션 8초·하트비트 1초·Kafka 편도 지연 50ms 추가·동시 조회 8개로 고정했다. 정지 시점을 맞추지 않으면 6초와 7초 모두 0/4회, 다음 하트비트 직전을 겨냥하면 6초 0/4회와 7초 2/4회에 재할당이 발생했다. 두 회차에서 하트비트 전달 간격은 8.017초와 8.023초였다. 복귀 후 기존 담당자와 대기 Worker가 한 번씩 후속 발송을 맡았다.
- 매회 미확정 상태에서 커밋 오프셋 30을 유지했고 영수증 등록 후 31, 후속 발송 후 32를 확인했다. 합성 알림 512건의 모의 수락과 DB 영수증이 일치했다. 유실·재발송·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`에 관련 메서드 10개를 지정했다. 영수증 등록과 별도 호스트 인계 회귀 2건을 새로 실행해 통과했고 장시간 실험 8개는 태그로 제외됐다. 빌드는 56초였다. 이번 Docker 자원 정리를 확인했다. 앱 기본값을 유지했고 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 로컬 세션 8초에서 하트비트 1초와 500ms 비교

- `8e67372`의 격리 사본에 준비형 FCM 실험용 Gradle 작업과 테스트를 적용했다. Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmHeartbeatDelayTrial --fail-fast`를 실행했다. 첫 빌드는 37분 19초에 23회 통과, 1회 실패로 종료됐다. [실험 조건과 회차별 결과](FCM_DEVICE_SMOKE.md#로컬-세션-8초에서-하트비트-1초와-500ms-비교) · [관측값](experiments/prepared-fcm-local-heartbeat-delay-2026-12-15.json)
- 마지막 회차의 첫 시도에서 정지 명령 전에 Worker A의 할당 콜백 누계가 1회에서 2회로 늘었다. 원인을 확정할 수 없었다. 별도 사본에서 입력만 `500,7,70`으로 한정해 재실행했고 1분 52초 만에 통과했다. 총 25번 시도해 정지와 영수증 대조까지 24회를 완료했다. 모두 새로 실행했고 스킵은 없었다.
- 세션 8초·Kafka 편도 지연 50ms 추가·동시 조회 8개에서 하트비트를 1초와 0.5초로 비교했다. 7초 일반 정지에서는 양쪽 모두 0/4회, 다음 하트비트 직전을 겨냥한 정지에서는 각각 2/4회와 0/4회 재할당됐다. 12초 정지에서 첫 읽기까지 중앙값은 9.119초와 8.945초, 최장은 9.376초와 9.167초였다. 양쪽 모두 4회 전부 10초 이내에 인계했다.
- 완료한 24회에서 미확정 시 커밋 오프셋 30, 영수증 등록 후 31, 후속 발송 후 32를 확인했다. 합성 알림 768건의 모의 수락 기록과 DB 영수증이 일치했고 유실·재발송·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`에 관련 메서드 11개를 지정했다. 영수증 등록·별도 호스트 인계 회귀 2건을 새로 실행해 통과했고 장시간 실험 9개는 태그로 제외됐다. 빌드는 1분 19초였다. 이번 Testcontainers 자원 정리를 확인했다. 앱 기본값은 유지했고 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 로컬 Worker 시작 시 서로 다른 세대의 할당 콜백 구분

- `8e67372`의 격리 사본과 직전 FCM 테스트를 기준으로 세션 8초·하트비트 500ms·Kafka 왕복 지연 100ms 추가·동시 조회 8개를 유지했다. 기존 검사에 세대 관측을 추가하고 `preparedFcmHeartbeatDelayTrial`의 입력을 `500,7,70`으로 한정했다. 일반 실험 3회(5분 2초)와 시작 관찰 10회(3분 33초)에서는 증상이 발생하지 않았다. [재현·수정 근거](FCM_DEVICE_SMOKE.md#로컬-worker-시작-시-서로-다른-세대의-할당-콜백-구분) · [관측값](experiments/prepared-fcm-local-assignment-startup-2026-12-15.json)
- A를 먼저 합류시킨 뒤 B 합류 시 A의 동기화 응답 한 건을 보류했다. 기존 검사에서 1회 실패를 재현했다(1분 37초). A의 1세대와 B의 2세대 콜백을 기준으로 삼았고, 뒤늦게 A의 2세대 콜백이 추가됐다. 정상 부하 중 재참여 요청과 하트비트 세대 변화는 0회였다. 지난 실패에는 세대 기록이 없어 동일 원인이었는지 확정하지 않았다.
- 두 멤버의 동일 세대 콜백 완료와 정지 직전 세대·누계 유지를 검증하도록 보완했다. Java 21·Gradle 8.14.5에서 `test --tests '*StandbyAssignmentsTest'` 3건을 새로 실행해 통과했다(19초). `preparedFcmAssignmentTrial --fail-fast`도 새로 실행해 5회 모두 통과했다(8분 46초, 선행 작업 6개는 최신 상태). 7초 정지 4회에서 추가 재할당은 없었고, 12초 정지 1회에서는 8.645초에 인계한 뒤 복귀 시 4세대를 확인했다. 합성 알림 160건의 유실·재발송·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 단위 3건과 기존 복구·인계 통합 2건을 다시 실행해 통과했다(2분 26초). 지정한 장시간 실험 메서드 10개는 기본 `test`에서 제외됐다. 수정 후 실패·스킵은 없었다. 이번 Testcontainers 자원 정리를 확인했다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 할당 세대 확인 후 하트비트 1초와 500ms 재비교

- `8e67372` 격리 사본에 직전 세대 확인 테스트와 준비형 FCM 실험 도구를 적용했다. 중계 지점에서 정상 처리와 미확정 대기 동안 두 Worker가 보낸 하트비트 요청 프레임의 바이트 수와 관찰 시간을 계측했다. [비교와 측정 범위](FCM_DEVICE_SMOKE.md#할당-세대-확인-후-하트비트-1초와-500ms-재비교) · [회차별 관측값](experiments/prepared-fcm-local-verified-heartbeat-2026-12-15.json)
- Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmHeartbeatDelayTrial --fail-fast`를 실행했다. 빌드는 37분 40초였다. 24회 모두 새로 실행해 첫 시도에 통과했다. 정지 전 추가 콜백·재참여·세대 변화는 없었다.
- 세션 8초·Kafka 편도 지연 50ms 추가·동시 조회 8개에서 하트비트 1초와 0.5초를 비교했다. 7초 정지 후 재할당은 각각 2/8회와 0/8회였다. 12초 정지에서 10초 내 인계는 각각 4/4회, 최장은 9.277초와 8.618초였다. 하트비트 요청량은 두 Worker 합계 초당 408.3바이트와 811.0바이트였다.
- 합성 알림 768건의 모의 수락 기록과 DB 영수증이 일치했다. 미확정 시 커밋 오프셋 30, 영수증 등록 후 31, 후속 발송 후 32를 확인했다. 유실·재발송·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`로 세대 판정 단위 3건과 영수증 복구·인계 통합 2건을 새로 실행해 통과했다(1분 5초). 지정한 장시간 실험 메서드 10개는 태그로 제외됐다. 실행한 검증의 실패·스킵은 없었고 이번 Testcontainers 자원 정리를 확인했다. 앱 기본값은 유지했다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 조회 부하와 Kafka 지연에서 담당 Worker 강제 종료

- `8e67372` 사본에 준비형 FCM 실험 코드와 선택 실행용 Gradle 작업을 적용했다. 세션 8초·하트비트 500ms·Kafka 편도 지연 50ms·캠페인 조회 동시 요청 8개로 고정하고 테스트가 만든 담당 Worker를 강제 종료했다. 종료 확인, 대기 Worker의 재참여 요청·할당 콜백·첫 읽기 시각과 그동안의 조회량을 기록했다. [조건과 결과](FCM_DEVICE_SMOKE.md#로컬-조회-부하와-kafka-지연에서-담당-worker-강제-종료) · [회차별 관측값](experiments/prepared-fcm-local-kill-delay-2026-12-15.json)
- Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmKillDelayTrial --fail-fast`를 실행했다. 빌드 6분 27초, 4회 모두 첫 시도에 10초 내 인계했다. 종료 요청부터 대기 Worker의 미확정 알림 첫 읽기까지 8.410·8.952·8.977·8.707초였다. 직전 12초 일시 정지 대비 인계 중앙값은 8.5425초에서 8.8295초로 증가했다.
- 네 번 모두 미확정 건의 영수증 근거를 등록할 때까지 커밋 30을 유지하고 등록 후 31, 후속 발송 후 32를 확인했다. 모의 수락 128건과 MySQL 영수증이 일치했다. 유실·재발송·중복 수락·조기 커밋은 0건이었다. 미확정 건의 증빙 등록 대기 시간은 10초 인계 기준에서 제외했다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`로 할당 세대 판정 단위 3건과 증빙 등록·별도 파일 경로 인계 통합 2건을 새로 실행해 통과했다(1분 2초). 새 강제 종료 실험은 기본 테스트의 태그에서 제외됨을 확인했다. 실행한 검증에 실패·스킵은 없었다. 이번 Testcontainers 자원 정리를 확인했다. 앱 기본값은 유지했고 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 담당 Worker 종료 직후 새 알림의 첫 모의 FCM 수락

- `8e67372` 사본에 준비형 FCM 실험 코드와 선택 실행용 Gradle 작업을 적용했다. 미확정 건 없이 담당 JVM을 강제 종료하고 종료를 확인한 다음 단일 대상 캠페인을 생성·시작했다. 모의 FCM에서 해당 알림의 동기 파일 쓰기가 끝난 시각을 기록했다. [실험과 관측 범위](FCM_DEVICE_SMOKE.md#로컬-담당-worker-강제-종료-직후-새-알림의-모의-fcm-수락-시간) · [회차별 데이터](experiments/prepared-fcm-local-fresh-kill-2026-12-15.json)
- Java 21·Gradle 8.14.5에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmFreshKillTrial`을 새로 실행했다(5분 51초). 세션 8초·하트비트 500ms·Kafka 편도 지연 50ms·동시 조회 8개에서 종료 명령부터 새 알림 수락까지 8.960·8.867·8.875·8.539초로 4회 모두 10초 이내였다. 생성 요청 기준 최장은 8.933초였다.
- 성공 응답을 보내기 전 커밋 30과 MySQL `PENDING`을 확인했다. 응답 후 수동 개입 없이 커밋 31과 `ACCEPTED`, 후속 한 건까지 커밋과 끝 오프셋 32를 확인했다. 합성 알림 128건 중 종료 직후 시간 측정 대상은 4건이다. 모의 수락과 MySQL 영수증이 일치했고 유실·재발송·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`로 할당 판정 단위 3건과 단건 수락·재전달, 미확정 영수증 등록, 별도 파일 경로 인계 통합 3건을 새로 실행해 통과했다(1분 18초). 지정한 강제 종료 실험 두 메서드는 기본 테스트에서 태그로 제외됐다. 실행한 검증의 실패·스킵은 없었다. 이번 Testcontainers 자원 정리를 확인했다. 앱 기본값을 유지했다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 미확정 알림이 같은 파티션의 신규 알림에 미치는 영향

- `8e67372` 사본에 준비형 FCM 선택 실험 코드를 적용하고 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmPendingTrial --fail-fast`을 새로 실행했다(6분 43초). Java 21·Gradle 8.14.5, 세션 8초·하트비트 500ms·Kafka 왕복 지연 100ms 추가·동시 조회 8개에서 처리 순서와 정합성 검사는 4회 모두 통과했다. [실험 기록](FCM_DEVICE_SMOKE.md#같은-파티션의-미확정-알림-뒤에-접수한-신규-알림) · [회차별 데이터](experiments/prepared-fcm-local-pending-2026-12-15.json)
- 담당 Worker 강제 종료 후 새 알림의 모의 수락까지 16.395·16.057·17.592·17.630초가 걸려 10초 이내 수락은 0/4회였다. 직전 미확정 건 없는 실험의 중앙값 8.871초보다 8.122초 길었다. 이 차이에는 대기 Worker가 31번째 알림을 읽은 후 의도한 6초 이상 대기와 증빙 등록 명령 실행이 포함된다. MySQL에서 31번째 수락 확정을 확인한 뒤 32번째 모의 수락까지 중앙값은 0.962초였다.
- 32번째가 Kafka에 발행된 뒤에도 커밋은 30이었고 32번째 선점은 없었다. 증빙 등록 뒤 32번째 모의 성공 응답을 보내기 전 커밋 31을 확인했다. 응답 후 32, 후속 알림까지 33으로 진행했다. 총 132건의 모의 수락과 DB 영수증이 일치했고 유실·재발송·중복 수락·조기 커밋은 0건이었다.
- 기존 로컬 변경을 포함한 사본에서 기본 `test`로 단위 3건과 모의 FCM 통합 3건을 새로 실행해 통과했다(1분 20초). 지정한 장시간 실험 세 메서드는 기본 테스트의 태그로 제외됐다. 실행한 검증에서 실패·스킵은 없었고 이번 Testcontainers 자원 정리를 확인했다. 앱 코드와 기본 설정은 변경하지 않았다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 준비형 캠페인 수락 미확정 중 실시간 알림 처리

- 기존 로컬 변경을 포함한 작업 사본에서 `gradle --offline --no-daemon --console=plain --max-workers=3 preparedFcmRealtimeTrial --fail-fast`을 새로 실행했다. 7분 34초 동안 4회 모두 처리 순서와 정합성 검사를 통과했다. [실험과 재현 방법](FCM_DEVICE_SMOKE.md#캠페인-수락-미확정-중-실시간-알림-처리) · [원자료와 검증 범위](experiments/prepared-fcm-local-realtime-2026-12-15.json)
- 캠페인 Worker 두 개와 실시간 앱 한 개가 MySQL·Kafka·Redis를 공유했다. 31번째 캠페인은 모의 FCM 수락 후 응답을 끊었다. 담당 Worker 대기, 강제 종료 후 인계 중, 대기 Worker의 영수증 등록 대기 구간에 실시간 알림을 각각 32건씩 보냈다. 회차마다 캠페인 커밋은 30을 유지했고 실시간 커밋 합계는 40 → 72 → 104 → 136으로 진행했다. 증빙 등록과 후속 처리 후 캠페인은 33, 실시간은 168로 끝났다.
- 미확정 중 실시간 384건의 API p95는 34.17ms, 요청부터 HTTP Mock 영수증 저장까지 p95는 508.44ms였다. 12개 구간 중 4회차 인계 후 대기에서만 API p95가 50ms를 넘었다(58.03ms). 정상 구간 1회와 복구 후 2회도 기준을 넘었다. 같은 파티션의 신규 캠페인은 최소 6초간 의도한 증빙 등록 보류를 포함해 종료 후 모의 수락까지 중앙값 16.982초가 걸렸다.
- 캠페인 132건과 실시간 672건(예열 32건 포함)에서 유실·추가 호출·중복 수락은 0건이었다. MySQL 발송 기록과 영수증이 일치했다. 실시간 요청은 세 파티션별 커밋과 끝 오프셋이 일치했고 재시도와 DLQ에 추가된 레코드는 없었다.
- 같은 사본에서 기본 `test`를 필터링해 할당 판정 단위 3건, 준비형 FCM 복구 통합 3건, 트래픽 분리 통합 6건이 통과했다(1분 33초). 컴파일 산출물은 재사용했고 테스트는 새로 실행했다. 기본 테스트에서 장시간 FCM 실험 네 메서드와 파티션 지연 실험은 태그로 제외됐다. 두 실행에서 실패·오류·스킵은 없었다. Testcontainers 정리를 확인했고 앱 코드와 기본값은 유지했다. 전체 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 캠페인 장애 중 실시간 API 50ms 초과 요청의 JDBC 시간

- 실시간 테스트 JVM에서만 `-PpreparedFcmRealtimeTiming=true` 옵션으로 JDBC 계측을 켜도록 했다. [기존 트랜잭션 계측](../src/test/java/dev/jinhyeon/notificationlab/campaign/batch/DeliveryTiming.java)을 사용해 HTTP 왕복과 서블릿·연결 획득·SQL 실행 4회·커밋·풀 반환을 요청 순번으로 대응했다. [실험 조건과 해석](FCM_DEVICE_SMOKE.md#실시간-api-50ms-초과-요청의-jdbc-시간) · [요청별 시간](experiments/prepared-fcm-local-realtime-jdbc-2026-12-15.json)
- 기존 로컬 변경을 포함한 사본에서 `gradle --offline --no-daemon --console=plain --max-workers=3 -PpreparedFcmRealtimeTiming=true preparedFcmRealtimeTrial --fail-fast`을 새로 실행했다. 7분 34초 동안 4회 모두 정합성 검사를 통과했다. 예열 32건을 뺀 640건에서 API p95는 64.848ms, 캠페인 미확정 중 384건은 76.474ms로 50ms 목표를 초과했다. 직전 미계측 실험의 미확정 중 p95는 34.169ms였다. 계측 비용과 회차별 변동을 분리하지 못했다.
- 50ms 초과 43건 중 38건은 SQL 실행과 커밋 합계가 왕복 시간의 절반을 넘었다. 커밋만으로 절반을 넘은 요청은 3건이었다. 초과 요청에서 연결 획득 중앙값은 0.013ms, 최장은 5.462ms였다. SQL 네 번의 합계 중앙값은 29.126ms, 커밋은 24.632ms였다. 다음 후보는 연결별 MySQL 대기 관찰이다.
- 캠페인 132건과 실시간 672건에서 유실·추가 호출·중복 수락은 0건이었다. 미확정 대기 중 캠페인 커밋 30을 유지하면서 실시간 커밋 합계는 40에서 136까지 진행했다. 등록·후속 처리 후 각각 33과 168까지 확인했다. 로컬 Testcontainers 자원 정리를 확인했다.
- 별도 `test` 실행에서 계측 단위 21건(16초), FCM 복구·할당 판정·트래픽 분리 회귀 12건(1분 41초)을 새로 검증했다. 실험과 회귀는 컴파일 결과를 재사용했다. 실행한 테스트의 실패·오류·스킵은 없었다. 기본 테스트에서 부하 실험은 태그로 제외됐다. 앱 동작과 기본값은 유지했고, 전체 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 실시간 API 50ms 초과 요청의 MySQL 잠금과 커밋 대기

- `-PpreparedFcmRealtimeMysql=true`를 켠 `preparedFcmRealtimeTrial`에서 실시간 요청별 JDBC 시간과 같은 연결의 MySQL 8.4.8 문장·파일 대기 이력을 대조했다. 기존 변경을 포함한 로컬 사본에서 Gradle 8.14.5 오프라인 실행으로 4회 모두 정합성 검사를 통과했다(9분 2초). [실험 조건과 해석](FCM_DEVICE_SMOKE.md#실시간-api-50ms-초과-요청의-mysql-대기) · [요청별 이력](experiments/prepared-fcm-local-realtime-mysql-2026-12-15.json)
- 예열 제외 640건 중 178건이 50ms를 넘었다. API p95는 152.647ms, 미확정 중 384건은 146.160ms로 목표를 충족하지 못했다. 계측 전후 회차 차이와 관찰 비용을 분리하지 못했다. 별도 대조 실험에서 Outbox 갭 잠금 대기 1개를 표본 8개로 확인했고 본 실험에서는 행 잠금 대기 표본과 서버 전체 InnoDB 행 잠금 대기 증가량이 모두 0이었다.
- 초과 요청 중 이력 일치 172건에서 앱 SQL 호출 중앙값은 30.811ms, 서버 SQL 7.794ms, 서버 커밋 15.031ms였다. 직접 쓰기·동기화는 API 시간 합계의 9.71%였다. 바이너리 로그 동기화만 50ms를 넘긴 요청은 4건이었다. 다음은 현재 대기 표본 수집 비용을 분리하고 JDBC 왕복과 자동 커밋 상태 변경을 대조하는 것이다.
- 캠페인 132건과 실시간 672건에서 유실·추가 호출·중복 수락은 0건이었다. 예열 포함 실시간 커밋 합계는 매회 168, 캠페인은 33이었다. 격리된 로컬 테스트 자원 정리를 확인했다.
- 계측 단위 33건(9초), 잠금 대조 `apiSessionProbe` 1건(47초), FCM 복구·할당·트래픽 분리 회귀 12건(2분 5초)을 별도로 새로 실행했다. 본 실험과 회귀에서 컴파일 산출물을 재사용했다. 실행한 테스트의 실패·오류·스킵은 없었다. 기본 테스트에서 부하 실험은 태그로 제외됐다. 앱 코드와 기본값은 유지했다. 전체 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-15 - 실시간 API의 MySQL 현재 대기 조회 비용 분리

- `preparedFcmRealtimeTrial`에 선택 옵션 `-PpreparedFcmRealtimePollOrder`를 추가했다. 기존 JDBC 계측, MySQL 완료 이력, 관찰 연결 두 개는 동일하게 유지했다. 각 회차에서 현재 대기 조회 활성 여부와 실제 조회 횟수를 확인한다. [측정 조건과 회차별 결과](FCM_DEVICE_SMOKE.md#실시간-api의-mysql-현재-대기-조회-비교) · [요청별 원자료](experiments/prepared-fcm-local-realtime-polling-2026-12-15.json)
- 기존 작업 사본을 복제해 Gradle 8.14.5 오프라인으로 1001(켬·끔·끔·켬, 8분 35초)과 0110(끔·켬·켬·끔, 9분 19초)을 새로 실행했다. 조건별 640건에서 API p95는 켬 112.190ms, 끔 137.463ms였다. 50ms 초과는 132건과 143건이었다. 미확정 중 384건씩의 p95는 97.793ms와 147.565ms였다. 모든 회차가 API p95 목표를 넘었다. 앞 네 회와 뒤 네 회에서 차이의 방향이 바뀌었다.
- 예열 포함 현재 대기 조회는 켬 738회, 끔 0회였다. 두 조건 모두 InnoDB 행 잠금 횟수·시간의 증가량은 0이었다. 8회에서 캠페인 264건과 예열 포함 실시간 1,344건의 고유 Mock 수락과 MySQL 기록이 일치했다. 유실·추가 호출·중복 수락은 0건이었다. 캠페인 커밋은 미확정 중 30, 후속 처리 후 33이었다. 실시간 커밋은 매회 세 파티션 합계 168이었다.
- 계측 단위 33건(19초), 할당 판정·FCM 복구·트래픽 분리 회귀 12건(2분 18초), 실험 8회 모두 실패·오류·스킵 없이 통과했다. 단위 테스트에서 새로 컴파일했고 실험과 회귀는 컴파일 결과를 재사용했다. 별도 드라이런에서 잘못된 순서 `10x1`은 예상대로 작업 생성 단계에서 거부됐다. 테스트용 Docker 자원 정리를 확인했다. 전체 테스트와 원격 CI는 실행하지 않았다.
- 서울 비교를 위해 동일 빌드의 실행 묶음을 로컬에서 풀어 대상 테스트 선택까지 확인했다. 서울 콘솔에서 기존 EC2 두 대가 모두 중지 상태임을 확인했다. 이번 실행의 요금·임시 SSH·비공개 실행 묶음 전송 승인을 받기 전이라 인스턴스 기동, 전송, 보안 그룹 변경은 하지 않았다. 실제 FCM 발송과 단말 수신은 시험 범위 밖이다. 다음 측정은 서울 한 대에서 모든 구성 요소를 함께 실행하는 조건이다.

## 2026-12-15 - 서울 EC2와 로컬의 실시간 API 지연 비교

- 서울 EC2 한 대에서 이전 로컬 빌드로 JUnit의 `prepared-fcm-realtime`만 새로 실행했다. 1001(10분 16초)과 0110(10분 17초) 8회가 모두 통과했다. 매회 모의 FCM 응답 유실, 담당 Worker 강제 종료, 증빙 대기·확인을 재현했다. [조건과 해석](FCM_DEVICE_SMOKE.md#서울-ec2와-로컬의-실시간-api-지연-비교) · [원자료](experiments/prepared-fcm-seoul-realtime-polling-2026-12-15.json)
- 8회 모두 실시간 API p95 50ms를 넘겼다. 조건별 640건의 실시간 API p95는 현재 대기 조회 켬 107.057ms, 끔 105.634ms였다. 각각 470건과 480건이 50ms를 넘었다. 서버의 InnoDB 행 잠금 대기 증가량은 0이었다.
- 초과 요청 중 JDBC SQL·커밋이 API 시간의 절반을 넘긴 비율은 Mac 223/275건, 서울 17/950건이었다. 서울 3~8회에서 실시간 측정 구간에 맞춰 뽑은 표본 90개 모두에서 CPU 사용률이 95% 이상이었다. 다음 비교에서는 같은 8개 클라이언트의 캠페인 조회 요청률만 제한한다.
- 캠페인 264건, 실시간 1,344건의 유실·추가 호출·중복 수락은 0건이었다. 캠페인 커밋은 미확정 중 30, 마지막 33이었다. 실시간 커밋 합계는 매회 168이었고 재시도·DLQ는 0건이었다.
- 결과 파일 SHA-256을 대조했다. 임시 파일·리스너·인바운드 규칙 두 개를 제거했다. Docker 컨테이너·네트워크·볼륨 수가 각각 0·3·26으로 실험 전과 일치했다. 17시 21분에 기존 EC2 두 대 모두 중지 상태를 확인했다. 앱 코드를 변경하지 않았으며 전체 Gradle 테스트, 원격 CI와 실제 FCM 발송은 이번에 실행하지 않았다.

## 2026-12-15 - 대기 Worker의 캠페인 조회 요청률과 실시간 API 지연

- 테스트 전용 `-PpreparedFcmRealtimeReadRps`를 추가했다. 클라이언트 8개가 공유하는 상한이며 기본값은 제한 없음이다. `-PpreparedFcmRealtimePollOrder=0000`으로 고정해 JDBC·완료 이력만 유지했다. [재현 명령과 결과](FCM_DEVICE_SMOKE.md#캠페인-조회-요청률과-실시간-api-지연) · [실험 자료](experiments/prepared-fcm-local-realtime-read-rate-2026-12-15.json)
- 최초 3회 통과 뒤 4회차의 담당 Worker 대기 중 실시간 알림 32건이 202를 받은 뒤 10초 안에 영수증·커밋·발행의 일치를 확인하지 못했다. 세 조건의 개별 값은 남지 않았다. 만료 시 지표를 분리해 기록하고 예외를 다시 던지도록 보완했다. 별도 사본에서 예열 수락 8건보다 한 건 더 기다리게 해 원래 예외와 진단 출력(호출·영수증·커밋 합계·발행 각 8)을 확인했다.
- 로컬에서 제한 없음 → 400 → 400 → 제한 없음(8분 2초)과 역순(8분 3초)을 새로 실행해 8회 모두 정합성 검증을 통과했다. 실제 GET은 초당 3,756.3건과 327.3건, 실시간 구간의 호스트 CPU 사용률은 96.99%와 51.90%였다. 실시간 API 640건씩의 p95는 92.815ms와 37.356ms였다. 50ms 초과 요청은 126건과 21건이었다. 중단 전 완료분까지 합친 11회에서는 제한 없음 112.030ms(5회·800건), 제한 적용 69.754ms(6회·960건)였다.
- 재실행 8회에서 캠페인 264건과 예열 포함 실시간 1,344건의 유실·중복 수락·추가 호출은 0건이었다. 증빙 확인 전 캠페인 커밋은 30, 최종 33이었다. 실시간 커밋 합은 매회 168, 재시도·DLQ는 0건이었다. 최초 중단 구간 32건은 별도 미확정으로 남겼다.
- 단위 22건을 먼저 실행했고, 진단 출력 보완 후 기존 컴파일 결과를 활용해 같은 단위 22건과 통합 9건을 다시 실행했다. 최종 선택 테스트 31건은 실패·스킵 없이 통과했다. 별도 진단 사본의 의도된 실패 1건과 `--fail-fast`로 건너뛴 1건은 구분했다. 실험 전후 Docker 컨테이너·네트워크·볼륨 수가 각각 22·20·38로 같았다. 전체 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다. 다음에는 같은 호스트에서 합산 상한 200건/초와 400건/초를 교차 비교하고, 정상 구간에서 반복되는 JDBC 지연과 시간 초과 여부를 함께 확인한다.

## 2026-12-15 - 로컬 캠페인 조회 상한 초당 200건과 400건 교차 비교

- 같은 Mac에서 캠페인 조회 클라이언트 8개의 합산 상한을 200 → 400 → 400 → 200(8분 30초), 400 → 200 → 200 → 400(7분 31초) 순으로 바꿨다. MySQL 현재 대기 조회는 계속 껐고 JDBC 계측과 완료 이력은 유지했다. [조건과 해석](FCM_DEVICE_SMOKE.md#캠페인-조회-상한-200건과-400건-비교) · [요청별 자료](experiments/prepared-fcm-local-realtime-read-200-400-2026-12-15.json)
- 실제 조회량은 각각 초당 168.3건과 326.6건, 실시간 구간 호스트 CPU 사용률은 41.22%와 47.30%였다. 실시간 API 640건씩의 p95는 33.427ms와 41.035ms였다. 50ms 초과는 23건과 20건, 회차별 p95 50ms 이내는 4/4회와 4/4회였다. 인접 두 회차씩 비교하면 200건/초가 3쌍, 400건/초가 1쌍에서 더 빨랐다.
- 정상 구간 128건씩의 API p95는 62.141ms와 43.394ms였다. 50ms를 넘긴 7건과 4건 중 JDBC SQL·커밋이 API 시간의 절반을 넘긴 경우는 각각 4건과 4건이었다. InnoDB 행 잠금 대기 횟수와 누적 시간 증가량은 0이었다. 다음에는 조회 상한을 초당 400건으로 고정하고 실시간 앱의 JVM 일시 정지·스레드 대기 시점과 느린 요청을 대조한다.
- 8회 모두 캠페인 수락 미확정 상태에서 Kafka 커밋 30, 로그 끝 32를 확인했고 영수증 등록과 후속 처리 후 33까지 커밋했다. 실시간 커밋은 매회 합계 168, 재시도·DLQ는 0건이었다. 캠페인 264건과 실시간 1,344건에서 유실·추가 호출·중복 수락 및 검증 시간 초과는 없었다. 직전 실험의 미확정 32건은 이번 집계와 분리했다.
- 별도 작업 사본에서 단위 테스트 22개와 장애 통합 실험 8회를 새로 실행해 실패·건너뜀 없이 통과했다. 컴파일 결과는 두 실험에서 재사용했다. 종료 무렵 별도 MySQL 8.0.29 컨테이너가 나타났다가 사라졌다. 다른 작업의 자원을 조작하지 않았으며 최종 Docker 컨테이너·네트워크·볼륨 수는 실험 전과 같은 22·20·38이었다. 앱과 테스트 코드를 바꾸지 않았다. 전체 Gradle 테스트, 원격 CI, AWS, 실제 FCM 발송은 실행하지 않았다.

## 2026-12-15 - 로컬 실시간 API의 JFR과 MySQL 이력 대조

- 실험용 Gradle 옵션 `-PpreparedFcmRealtimeJfr=true`를 추가했다. 기본은 꺼져 있다. 실시간 앱의 필터에 합성 순번을 표시하고 JVM 정지와 요청 스레드의 대기 시간을 대조한다. 앱 본체와 발송 정책은 그대로다. [계측과 해석](FCM_DEVICE_SMOKE.md#실시간-api의-jvm-정지와-요청-스레드-대기) · [요청별 자료](experiments/prepared-fcm-local-realtime-jvm-400-2026-12-15.json)
- 조회 상한은 8개 클라이언트 합산 초당 400건, MySQL 현재 대기 조회는 껐다. 4회(7분 25초)에서 실제 GET은 초당 330.47건, 실시간 API p95는 18.628ms였다. 회차별 50ms 목표는 4/4회 충족했다. 직전 실험보다 호스트 CPU가 47.30%에서 30.06%로 낮아졌고 이번에는 초과 요청이 4건뿐이었다.
- 실시간 요청 640건 중 50ms 초과 4건에서 필터 처리 중 GC 정지는 없었다. 세이프포인트와 겹친 1건의 겹침은 2.684ms였다. MySQL 소켓 읽기가 요청 시간의 절반을 넘긴 사례는 3건, MySQL 내부 SQL 4회와 커밋이 절반을 넘긴 사례는 0건이었다. InnoDB 행 잠금 대기 증가량도 0이었다. 다음에는 같은 조회 상한에서 JDBC 호출별로 소켓 읽기 시간을 나눠 SQL 실행·커밋·자동 커밋 전환 중 어디에 대기가 몰리는지 확인한다.
- 매회 31번째 캠페인 수락 후 모의 응답을 끊고 담당 Worker를 강제 종료했다. 증빙 등록 전 캠페인 커밋은 30, 로그 끝은 32였고 후속 처리 후 33까지 커밋했다. 실시간 커밋은 매회 168, 재시도·DLQ는 0건이었다. 캠페인 132건과 실시간 672건에서 유실·추가 호출·중복 수락이나 검증 시간 초과는 없었다.
- 별도 사본에서 선택 단위 25개와 장애 통합 4회를 새로 실행해 실패·건너뜀 없이 통과했다. 통합 실험은 컴파일 결과를 재사용했다. 별도 Gradle dry-run은 기본 설정과 JFR·MySQL 동시 설정을 허용하고 JFR 단독 설정을 의도대로 거부했다. Docker 컨테이너·네트워크·볼륨 수는 전후 22·20·38이었다. 전체 테스트, 원격 CI, AWS와 실제 FCM은 실행하지 않았다.

## 2026-12-15 - 실시간 API의 JDBC 호출별 MySQL 소켓 읽기

- 기존 실험용 JFR 옵션에서 JDBC 호출의 시작·종료를 표시했다. 요청 순번·스레드와 MySQL 포트로 소켓 읽기 구간을 연결했다. 예열 포함 672건의 호출 12,096개를 검증했다. 호출별 소켓 읽기 합계는 모든 요청에서 기존 요청 단위 합계와 일치했다. [호출별 결과](FCM_DEVICE_SMOKE.md#실시간-api의-jdbc-호출별-mysql-소켓-읽기) · [요청별 자료](experiments/prepared-fcm-local-realtime-jdbc-reads-400-2026-12-15.json)
- 로컬에서 캠페인 조회 상한을 8개 클라이언트 합산 초당 400건으로 고정해 4회(7분 30초) 새로 측정했다. 실제 초당 조회 329.41건, 실시간 API p95 32.941ms, 50ms 초과 16/640건이었다. 담당 Worker가 증빙을 기다리는 구간은 p95 81.658ms, 50ms 초과 11/128건이었다.
- 640건의 기록된 소켓 읽기 합계 중 SQL 4회가 44.2%, 커밋이 39.1%, 자동 커밋 조회·변경이 16.3%였다. 50ms 초과 16건에서는 각각 51.7%, 23.3%, 24.6%였다. 14건에서 소켓 읽기가 API 시간의 절반을 넘었다. 초과 16건 중 서버 이력을 대조한 14건에서 MySQL 내부 SQL·커밋이 절반을 넘은 경우는 1건이었다. 가장 느린 두 건의 이력은 `STALE`이었다. 다음에는 MySQL 이력 조회에서 빈 결과와 다음 요청 진입을 구분하고, 가장 느린 요청도 서버 실행 시간과 대조한다.
- 담당 Worker 강제 종료 후 4회 모두 10초 이내 재할당됐다. 미확정 동안 Kafka 커밋 30·로그 끝 32가 유지됐으며 증빙 등록 후 후속 처리까지 마치고 33을 커밋했다. 실시간 커밋 합계는 매회 168, 재시도·DLQ는 0건이었다. 모의 캠페인 132건과 실시간 672건에서 누락·추가 호출·중복 수락과 검증 시간 초과는 0건이었다.
- 별도 사본에서 단위 테스트 38개와 장애 통합 실험 4회를 새로 실행해 모두 통과했다. 통합 실험은 기존 컴파일 결과를 재사용했다. 실험 전후 Docker 컨테이너·네트워크·볼륨은 22·20·38개였다. 운영 코드나 발송 정책은 변경하지 않았다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM 발송은 실행하지 않았다.

## 2026-12-15 - 실시간 API의 MySQL 완료 이력 누락 재현과 보완

- [실험과 해석](FCM_DEVICE_SMOKE.md#실시간-api의-mysql-완료-이력-누락-재현과-보완) · [요청별 자료](experiments/prepared-fcm-local-realtime-history-400-2026-12-15.json)
- MySQL 8.4.8에서 같은 연결로 두 건을 커밋할 때까지 관찰을 보류했다. 서버에 두 트랜잭션이 남았는데도 기존 계측은 `STALE`·`UNMATCHED`로 처리했다. 실험용 SQL에 합성 순번을 표시한 후 두 건 모두 SQL 4개와 커밋을 대조했다. 첫 건의 파일 대기 이력은 `PARTIAL`, 연결 종료 후 빈 조회는 `EMPTY`로 구분했다. 직전 느린 두 건의 누락 사유는 당시 기록만으로 확정할 수 없다.
- 로컬 4회(7분 18초)의 캠페인 조회 상한은 초당 400건, 실제 평균은 313.75건이었다. 예열 포함 실시간 672건에서 이력 대조에 모두 성공했다. 일반 실행 중 다음 요청이 이력 조회를 앞선 사례는 없었다. 실시간 API 640건의 p95는 12.617ms였고 4회 모두 50ms 이내였다. CPU 부하 및 실제 조회량이 달라 성능 개선으로 단정하지 않는다.
- 50ms 초과 2건의 API 시간은 90.394ms·75.995ms, MySQL 내부 네 SQL과 커밋 합계는 30.608ms·6.001ms였다. 첫 건의 바이너리 로그 동기화가 16.964ms였다. 두 번째 건의 발송 구분 변경은 JDBC 소켓 읽기 18.584ms, 서버 실행 0.704ms였다. 다음에는 같은 조건에서 자동 커밋 전환에 쓰이는 MySQL 문장의 실행 시간과 JDBC 호출 시간을 요청별로 대조한다.
- 담당 Worker 종료 후 4회 모두 10초 이내 재할당됐다. 증빙 등록 전 캠페인 Kafka 커밋은 30, 로그 끝은 32였고 후속 처리 후 33을 커밋했다. 실시간 커밋은 매회 168이었다. 캠페인 132건·실시간 672건에서 유실·추가 호출·중복 수락은 0건이었다.
- 임시 MySQL 재현 전후 각 1회, 선택 단위 테스트 42개와 장애 통합 4회를 새로 실행해 실패·건너뜀 없이 마쳤다. 통합 실험은 컴파일 결과를 재사용했다. Docker 컨테이너·네트워크·볼륨은 전후 22·20·38개였다. 전체 Gradle 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.

## 2026-12-16 - 실시간 API의 자동 커밋 전환과 MySQL 실행 시간

- [실험과 해석](FCM_DEVICE_SMOKE.md#실시간-api의-자동-커밋-전환과-mysql-실행-시간) · [요청별 자료](experiments/prepared-fcm-local-realtime-autocommit-400-2026-12-16.json)
- JDBC 커밋 직후 조회하면 자동 커밋 복원 이력이 아직 없는 상황을 로컬 MySQL 8.4.8에서 재현했다. 테스트 관찰자가 트랜잭션 정리 후 별도 연결에서 같은 요청의 자동 커밋 해제·복원을 확인하도록 바꿨다. 예열 포함 실시간 672건 모두 두 전환을 대조했다. 예열 2건의 파일 대기 이력은 일부 불확실했다.
- 캠페인 조회 상한 400건/초로 4회(7분 33초) 실행했다. 실시간 API p95는 35.500ms로 네 회 모두 50ms 이내였다. 복구 후 구간 p95는 59.100ms였다. 두 전환 합계는 p95 기준 JDBC 4.718ms·MySQL 내부 0.307ms였다. 가장 긴 해제 호출은 각각 187.254ms·1.876ms였다.
- API 50ms 초과 19/640건 중 18건에서 MySQL 소켓 읽기가 API 시간의 절반을 넘었다. 서버의 일곱 문장 합계가 절반을 넘은 경우는 1건이었다. 3회차 복구 중 별도 MySQL·Redis가 시작됐다. 그 이전 448건에서도 두 전환 p95는 JDBC 3.024ms·서버 0.282ms였다. 다음에는 다른 부하가 없는 시간에 같은 조건을 반복하면서 별도 연결의 가벼운 조회도 함께 재서, 실시간 API가 느려질 때 여러 연결의 응답 대기가 동시에 늘어나는지 확인한다.
- 모의 캠페인 132건과 예열 포함 실시간 672건에서 유실·추가 호출·중복 수락은 0건이었다. 미확정 동안 캠페인 Kafka 커밋은 30, 로그 끝은 32를 유지했고 증빙 등록과 후속 처리 후 33까지 커밋했다. 실시간 커밋은 매회 168이었다.
- 격리한 사본에서 임시 MySQL 재현 전후 각 1회, 단위 테스트 47개, 장애 통합 4회가 새로 실행돼 모두 통과했다. 테스트용 MySQL·Kafka·Redis 각각 4개가 제거된 것을 확인했다. 운영 코드·발송 정책은 유지했다. 전체 테스트, 원격 CI, AWS, 실제 FCM 발송은 실행하지 않았다.

## 2026-12-16 - 실시간 API와 별도 MySQL 연결의 동시 응답 대기

- [실험과 해석](FCM_DEVICE_SMOKE.md#실시간-api와-별도-mysql-연결의-동시-응답-대기) · [첫 4회](experiments/prepared-fcm-local-realtime-select-400-overlap-2026-12-16.json) · [재측정과 통합 분석](experiments/prepared-fcm-local-realtime-select-400-2026-12-16.json)
- 테스트용 실시간 JVM에 별도 연결 한 개를 두고 `SELECT 1`의 시작·종료와 MySQL 소켓 읽기를 기록했다. 캠페인 조회는 8개 클라이언트 합산 400건/초 상한, 실시간 API는 회차당 예열 8건과 측정 160건이다. 운영 코드와 커밋·발송 정책은 유지했다.
- 첫 실행 4/4회, 재측정 3/4회 완료. 다른 MySQL·Redis 컨테이너와 겹치지 않은 A3·A4·B1·B2의 API p95는 14.686ms로 4/4회 기준을 지켰다. 완료한 7회 전체는 37.445ms였고 A2만 88.811ms로 50ms를 넘겼다.
- 완료한 7회에서 50ms 초과 35건 모두 두 연결의 MySQL 소켓 읽기가 합계 1ms 이상 겹쳤다. 그중 17건은 10ms 초과 조회와 1ms 이상 겹쳤다. 요청 중 시작한 첫 조회가 10ms를 넘긴 비율은 느린 요청 10/35건, 나머지 1/610건이었다. 요청 중 조회를 시작하지 않은 475건은 이 비율에서 제외했다.
- 캠페인 231건과 예열 포함 실시간 1,176건은 모의 영수증·DB·Kafka를 대조했다. 유실·추가 호출·중복 수락은 0건이었다. 캠페인 커밋은 미확정 중 30에 머물렀고 증빙 등록과 후속 처리 후 33이 됐다. 실시간 커밋 합계는 매회 168이었다.
- B4는 담당 Worker의 증빙 대기 중 실시간 POST가 시간 초과됐다. 예열 8건과 정상 32건까지만 확인했다. Mac 잠자기·깨우기와 같은 회차였으나 인과는 미확정이다. 요청 도중 실패한 구간을 저장하는 계측이 다음 과제다.
- 선택 단위 테스트 52개 통과, 장애 통합 실험 8회 중 7회 통과·1회 실패. 컴파일 결과를 재사용했고 테스트용 컨테이너는 정리됐다. 전체 테스트와 원격 CI, AWS, 실제 FCM 발송은 실행하지 않았다.

## 2026-12-16 - 실시간 POST 타임아웃 기록과 두 JVM의 MySQL 응답 대조

- [실험과 재개 방법](FCM_DEVICE_SMOKE.md#실시간-post-타임아웃-기록과-두-jvm의-mysql-응답-대조) · [세 회차 원자료](experiments/prepared-fcm-local-realtime-post-timeout-cross-jvm-2026-12-16.json)
- 기존 B4에서 POST 도중 예외가 발생해 영수증 대기용 진단에 도달하지 않았다. 테스트 도구에 단계 시작·완료, 타임아웃 시점, 후속 조회 결과를 분리한 JSONL 기록을 추가했다. 단계가 바뀔 때 이전 파일을 덮어쓰지 않는다.
- 1회차는 8건 예열 후 10번째 응답만 늦췄다. 5.006초에 POST 시간 초과가 발생했으며 직전 검증 8건·202 확인 9건·미확정 순번 10·구간 내 미전송 30건을 기록했다. 이후 Mock·MySQL 영수증 10건, Kafka 커밋 4 + 4 + 2 = 10을 확인했다. 재전송·추가 호출·중복 수락·유실은 0건이었다.
- 2·3회차는 앱 JVM과 별도 테스트 JVM의 독립 연결에서 같은 MySQL로 `SELECT 1`을 보냈다. 실시간 API p95는 각각 12.935ms·14.834ms, 예열 제외 320건 합산 12.989ms였다. 유일한 50ms 초과 요청은 66.036ms, 별도 JVM과의 소켓 읽기 중첩은 16.543ms였다. 전체 320건에서 행 잠금 대기 카운터는 증가하지 않았다.
- 두 비교에서 담당 Worker 종료 후 8.847초·8.415초에 재할당됐다. 캠페인 미확정 중 Kafka 커밋 30과 로그 끝 32를 유지했고 증빙 등록과 후속 처리 후 33까지 커밋했다. 모의 캠페인 66건·실시간 336건에서 유실·중복 수락·추가 호출은 0건이었다.
- 단위 테스트 54개와 후속 56개를 순차 실행했고, 선택 통합 실험은 3/3회 통과했다. 1회차의 의도한 시간 초과 외에 추가 타임아웃은 없었다. 매회 시작 시 별도 컨테이너와 Java·DB 작업을 확인했고 이번 테스트 컨테이너는 모두 종료·제거됐다. 기존 설정·운영 코드는 유지했다. 전체 테스트·원격 CI·AWS·실제 FCM은 실행하지 않았다.
- 세 회차 모두 종료했다. 중단 시 마지막 완전한 JSONL 행과 해당 회차의 원본을 보존하고, 중단 회차는 새 격리 환경에서만 다시 측정한다. 이전 B4의 미확정 범위는 그대로 둔다. 다음 후보는 대조 조회의 서버 내부 실행 시간 계측이다.

## 2026-12-16 - 두 JVM의 SELECT 1 왕복과 MySQL 문장 실행 시간

- [측정과 해석](FCM_DEVICE_SMOKE.md#두-jvm의-select-1-왕복과-mysql-문장-실행-시간) · [세 실험 원자료](experiments/prepared-fcm-local-realtime-select-server-2026-12-16.json)
- 테스트 전용 `preparedFcmSelectHistory` 옵션으로 두 연결의 물리 세션·스레드·합성 순번에 맞는 완료 문장만 수집했다. JDBC 시간과 MySQL `TIMER_WAIT`을 같은 조회끼리 비교했다. 운영 코드와 DB 내구성 설정은 유지했다.
- 1회차 임시 MySQL 대조에서 일반·계측 384건씩의 JDBC p95는 1.652ms·1.620ms였다. 계측 384건 모두 일치했다. 네 구간의 차이는 −17.7%~+14.0%로 방향이 달랐다. 알림은 발송하지 않았다.
- 2·3회차의 관측 구간에서 독립 조회 15,362건이 모두 매칭됐다. JDBC p95 1.427ms·MySQL 내부 p95 0.140ms였다. JDBC 10ms 초과 100건 중 98건에서 MySQL 내부 시간은 절반 이하였다. 서버가 0.017819ms 길었던 표본 1건을 원값으로 보존했다.
- 실시간 320건의 API p95는 31.848ms, 50ms 초과는 9건이었다. 정상 64건은 21.559ms, 미확정 중 192건은 29.569ms, 복구 후 64건은 48.786ms였다. 회차별 지연 구간은 달랐다. 호스트 CPU와 실제 조회량이 직전보다 높아 계측 자체의 영향은 분리하지 못했다.
- 캠페인 수락 미확정 중 Kafka 커밋 30과 로그 끝 32를 유지한 뒤 증빙 등록과 후속 처리 후 33까지 커밋했다. 캠페인 66건과 실시간 336건의 영수증이 일치했다. 유실·추가 호출·중복 수락·최종 미확정 0건이었다.
- 선택 단위 테스트 58개와 통제·장애 실험 3회가 새로 실행돼 통과했다. 각 회차 진행 기록과 원자료를 대조했고 시험용 컨테이너는 모두 제거됐다. 3회 완료 상태로 종료했다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 진행하지 않았다.

## 2026-12-16 - 독립 SELECT 이력 수집 비용과 실시간 API 지연

- [실험 조건과 재개 지점](FCM_DEVICE_SMOKE.md#독립-select-이력-수집-비용과-실시간-api-지연) · [원자료와 진행 기록](experiments/prepared-fcm-local-realtime-observer-cost-2026-12-16.json)
- 로컬 합성 장애 실험을 끔 → 켬 → 끔 순으로 3회 실행했다. 첫 회차는 모든 알림 검증 뒤 독립 조회 완료 신호 대기에서 시간 초과됐다. 응답 뒤의 10ms 대기가 고정 일정과 충돌할 수 있어, 직전 시작부터 10ms 하한으로 조정하고 JVM별 800건 단위 진행 기록을 추가했다. 첫 회차의 최종 조회량은 미확정으로 두었다.
- 동일한 최종 코드로 두 회차 모두 GET 27,500건, 두 JVM의 독립 조회 각 8,800건을 확인했다. 8건 예열 뒤 실시간 각 160건의 API p95는 켬 22.067ms, 끔 11.156ms였다. 50ms 초과는 2건·0건이었다. 미확정 중 각 96건 p95는 25.548ms·12.369ms였다. 이력 조회 2,200회의 p95는 4.126ms였다.
- 해당 두 회차에서 측정 구간 호스트 CPU는 45.49%·25.72%였다. 켠 회차에만 다른 테스트가 겹쳤다. 순서 효과와 동시 부하를 분리하지 못해 계측의 영향은 유보한다. 다음 별도 묶음에서는 다른 테스트가 없는 시간에 최종 코드로 끔 → 켬을 대조한다.
- 세 회차 모두 영수증 증빙 전 캠페인 커밋 30·끝 32, 검증 후 커밋 33이었다. `recovered`까지 캠페인 99건·실시간 504건에서 유실·중복 수락·추가 호출·최종 미확정은 0건이었다. 실시간 POST 시간 초과도 없었다. 이전 B4의 미확정 건은 유지한다.
- 선택 단위 테스트는 수정 전 62개와 수정 후 63개 모두 새로 통과했다. 실험은 1회 계측 실패, 2회 성공, 건너뜀 0회였다. 세 회차의 진행 기록 36개와 JUnit 원자료를 대조했다. 테스트용 컨테이너 정리를 확인했다. 운영 코드·시스템 설정을 유지했다. 전체 테스트·CI·AWS·실제 FCM·푸시는 실행하지 않았다.

## 2026-12-16 - 다른 테스트 컨테이너 없이 독립 조회 이력 끔과 켬 비교

- [실험 문서](FCM_DEVICE_SMOKE.md#다른-테스트-컨테이너-없이-독립-조회-이력-끔과-켬-비교) · [원자료와 진행 기록](experiments/prepared-fcm-local-realtime-observer-reverse-2026-12-16.json)
- 직전 성공 회차와 같은 소스·설정 18개와 Gradle 옵션으로 로컬에서 끔 → 켬을 각각 한 번 실행했다. 110초 일정, 캠페인 GET 27,500건, 앱과 테스트 JVM에서 각 8,800건의 독립 조회, 실시간 예열 8건과 측정 160건을 맞췄다. 다른 테스트 컨테이너가 시작되지 않았다. 유휴 Java 프로세스 한 개 외에 동시 Java·DB 작업은 감지되지 않았다.
- 실시간 API p95는 끔 19.269ms·켬 26.597ms, 50ms 초과는 2건·3건이었다. 미확정 중 각 96건의 p95는 21.834ms·28.177ms였다. 측정 구간 Mac CPU는 32.26%·39.14%, 110초 전체는 36.64%·34.87%였다. 가장 긴 217.440ms 요청에서 세 MySQL 연결의 소켓 읽기가 138.170ms 겹쳤다.
- 이전 끔 회차와 이번 끔의 p95 차이 8.113ms가 이번 켬과 끔의 차이 7.328ms보다 컸다. 이전 켬은 다른 테스트와 겹쳤다. 수집 비용의 인과 판단은 유보한다. 별도 검증 시 비슷한 호스트 부하에서 켬 → 끔 순으로 비교하고 수집 스레드 CPU를 확인한다.
- 캠페인 미확정 시 커밋 30·끝 32, 복구 후 커밋 33을 확인했다. 캠페인 66건·예열 포함 실시간 336건에서 유실·추가 호출·중복 수락·최종 미확정 0건이었다. 타임아웃도 없었다. 진행 기록 24개 모두 대조했고 양쪽 모두 `recovered`까지 완료했다.
- 선택 단위 테스트 63개와 별도 합성 장애 실험 2회가 통과했다. 건너뜀은 없었다. 임시 컨테이너 정리를 확인하고 두 회차로 종료했다. 운영 코드·시스템 설정은 유지했다. 전체 테스트·CI·AWS·실제 FCM·푸시는 진행하지 않았다.

## 2026-12-16 - 독립 조회 이력 켬과 끔 역순 비교 및 수집 스레드 CPU

- [실험 문서](FCM_DEVICE_SMOKE.md#독립-조회-이력-켬과-끔-역순-비교-및-수집-스레드-cpu) · [CPU와 요청별 원자료](experiments/prepared-fcm-local-realtime-observer-cpu-2026-12-16.json)
- 다른 테스트 컨테이너 없이 켬 → 끔을 측정했다. 매회 110초 일정에 캠페인 GET 27,500건과 두 JVM의 독립 조회 각 8,800건을 확인했다. 실시간 예열 8건을 제외한 각 160건의 API p95는 20.101ms·15.837ms, 50ms 초과는 1건씩이었다. 지난 끔 → 켬에서는 19.269ms·26.597ms, 초과 2건·3건이었다.
- 이력 조회 2,200회 동안 앱·테스트 JVM의 추가 수집 스레드 CPU는 238.364ms·203.868ms였다. 합계 442.232ms는 코어 하나의 약 0.40%다. 끔에서는 두 스레드를 만들지 않았다. 켬과 끔의 p95 차이는 7.328ms에서 4.264ms로 줄었다. 실시간 구간 Mac CPU는 이번에 켬 30.41%·끔 40.51%로 방향이 바뀌었다. CPU만으로 지연 차이를 설명하기 어렵다.
- 두 회차 모두 캠페인 커밋 30·로그 끝 32에서 증빙 확인 후 커밋 33까지 진행했다. 지난 비교와 이번 비교 각각 캠페인 66건·실시간 336건의 유실·중복 수락·추가 호출·최종 미확정은 0건이었다. 진행 기록 24개를 대조했고 타임아웃 없이 `recovered` 검증까지 완료했다.
- 선택 단위 테스트 66개와 합성 장애 실험 2회가 새로 통과했고 실험 컨테이너를 모두 정리했다. 전체 테스트·원격 CI·AWS·실제 FCM·푸시는 실행하지 않았다. 테스트 수집기와 단위 테스트만 변경했고 운영 코드는 유지했다. 더 검증할 경우 이력 SQL의 서버 비용과 공통 응답 대기를 분리한다.

## 2026-12-16 - 상세 이력 조회의 서버 비용과 세 연결의 동시 대기

- [실험과 측정 범위](FCM_DEVICE_SMOKE.md#상세-이력-조회의-서버-비용과-세-연결의-동시-대기) · [재분석과 별도 SQL 대조 원자료](experiments/prepared-fcm-local-realtime-reader-sql-2026-12-16.json)
- 기존 끔 → 켬, 켬 → 끔의 JUnit과 진행 기록 48개를 대조했다. 매회 GET 27,500건과 두 JVM의 독립 조회 각 8,800건이었다. 켬 두 회차의 수집용 SELECT는 4,400회였다. 관측 구간에서 켬의 독립 조회 14,501건 중 JDBC 10ms 초과는 70건, 이 중 서버 실행도 10ms를 넘긴 건 1건이었다.
- 실시간 API 640건 중 50ms 초과 7건은 세 연결의 응답 대기가 겹쳤고 2건에서 요청 시간의 절반을 넘겼다. 켬과 끔의 평균 동시 대기 차이는 +0.802ms에서 −0.078ms로 바뀌었다. 교집합을 요청별로 빼도 p95 차이는 6.376ms·4.264ms였다. 이것은 산술 비교이며 지연 원인은 미확정이다.
- 기존 자료에 수집용 SQL 자체의 서버 시간이 없어 로컬 MySQL 8.4.8에서 짝 대조 1회를 실행했다. 예열 16쌍을 제외한 96쌍 모두 상세 조회의 문장 시간이 길었다. 짝별 차이의 중앙값은 서버 +0.457ms, JDBC +0.446ms였다. 이전 부하의 비용으로 환산하지 않았다.
- 이전 4회 모두 미확정 중 커밋 30·끝 32에서 증빙 후 커밋 33으로 복구했다. 캠페인 132건·실시간 672건의 유실·추가 호출·중복 수락·최종 미확정 0건, 실시간 재시도·DLQ 0건이다. 신규 알림 발송은 없었다.
- 테스트용 SQL 상수를 같은 패키지에서 재사용하고 대조 테스트를 추가했다. 선택 단위 66개와 별도 대조 1개가 새로 통과했다. 14개 블록을 저장하고 MySQL·Ryuk 제거를 확인했다. 전체 테스트·CI·AWS·실제 FCM·푸시는 진행하지 않았다. 이번 묶음은 종료했다. 추가 조사가 필요할 때만 동일 부하에서 수집 세션별 문장 누적 시간의 전후 차이를 검토한다.

## 2026-12-16 - 같은 부하에서 상세 이력 수집 연결별 SELECT 누적값

- [실험 문서](FCM_DEVICE_SMOKE.md#같은-부하에서-상세-이력-수집-연결별-select-누적값) · [전후 누적값과 진행 기록](experiments/prepared-fcm-local-realtime-reader-counters-2026-12-16.json)
- 테스트 수집기의 연결별 SELECT 횟수와 누적 문장 시간을 독립 연결에서 시작 전과 종료 후에 읽었다. 각 회차 GET 27,500건, 두 JVM의 독립 조회 각 8,800건을 완료했다. 네 수집 연결 모두 2회에서 1,102회로 증가했고 MySQL 반환 행 수가 클라이언트와 일치했다.
- 1회차 앱·테스트 JVM의 MySQL 증가량은 265.426ms·306.747ms, 재측정은 411.280ms·442.825ms였다. 각각 2,200건 합계 572.173ms·854.105ms였다. 실시간 API p95는 13.387ms·30.246ms, 50ms 초과는 각 160건 중 0건·4건이었다. 두 회차 모두 다른 작업이 관측돼 격리 성능 비교에서 제외했다.
- 캠페인 미확정 중 커밋 30·끝 32에서 증빙 후 커밋 33까지 복구했다. 실시간 168건씩 진행 기록 24개와 JUnit이 일치했다. 캠페인 66건·실시간 336건의 유실·중복 수락·추가 호출·최종 미확정 0건, 실시간 재시도·DLQ 0건이다.
- 선택 단위 테스트 68개와 부하 실험 2회가 새로 통과했다. 실험용 컨테이너를 정리했다. 전체 테스트·CI·AWS·실제 FCM·푸시는 진행하지 않았다. 운영 코드는 유지했다. 두 회차로 종료하고 상세 수집은 진단용으로 유지한다.

## 2026-12-16 - 독립 조회 이력 기본 설정과 전체 목표 점검

- [전체 목표 판정](PROJECT_STATUS.md)과 [기본 실행 검증](FCM_DEVICE_SMOKE.md#기본-실행에서-독립-조회-상세-이력-끄기)을 정리했다. 계획표 114개 중 112개에 완료 표시가 있다. 최초 장시간 실험에서 발생한 접수 5초 타임아웃의 원인 분석과 조건부 가상 스레드 비교가 남아 있다.
- 12월 10일 준비형 캠페인 API의 100만 건 2회 원자료를 대조했다. 마지막 Mock 수락 44.657초·40.625초, 실시간 p95 38.83ms·29.75ms로 목표를 충족했다. 이번 점검에서는 100만 건을 다시 실행하지 않았다. 실제 FCM 단건 수신, 서울 장애 실험의 50ms 미달과 구분했다.
- Gradle 기본값은 이미 꺼져 있었다. 복사 실행용 명령의 강제 활성화 옵션을 제거하고 테스트에 양쪽 JVM 이력 파일 부재 검증을 추가했다. [실행 기록](experiments/prepared-fcm-local-realtime-history-default-2026-12-16.json)에서 옵션을 생략하고 꺼짐을 확인했다. 독립 조회 각 8,800건, 캠페인 GET 27,500건, 실시간 168건과 캠페인 33건의 정합성을 확인했다.
- 로컬 통합 1개와 선택 단위 68개가 새로 통과했다. 기존 컨테이너 한 개를 유지해 격리 성능 비교에는 쓰지 않았다. 운영 코드·기본값은 유지했다. 전체 테스트·CI·실제 FCM·AWS·푸시는 실행하지 않았다. 다음 성능 검증 후보는 조회량을 제한한 서울 장애 실험이다.

## 2026-12-16 - 로컬 회귀 검증과 커밋 준비

캠페인 선점과 시도 저장을 묶는 옵션, 모의 FCM 인계·실시간 조회 진단, 이전 실험 기록을 나눠 검토했다. 로컬 `main`의 `8e67372` 위에 있던 변경을 포함해 별도 디렉터리에서 빌드했다. 실행 전후에 소스와 설정 등 입력 파일 405개의 SHA-256을 원본과 대조했다.

### 기본 회귀 테스트

Mac의 JDK 21과 로컬 Docker에서 [Tests 워크플로](../.github/workflows/test.yml)의 네 그룹을 순서대로 실행했다. 각 명령은 `./gradlew --offline --no-daemon --console=plain --max-workers=3` 뒤에 표의 인자를 붙였다. 10시 09분 32초부터 10시 49분 10초까지 총 39분 38초가 걸렸다. 원격 Ubuntu 병렬 실행 시간은 따로 확인해야 한다.

| Gradle 인자 | 통과 | 소요 시간 | 확인 범위 |
|---|---:|---:|---|
| `build -PciTestGroup=core` | 352 | 12분 15초 | 앱과 HTTP Mock 빌드, 선점 롤백, 영수증 복구, 비동기 발행과 소비 |
| `test -PciTestGroup=provider` | 82 | 12분 17초 | 모의 FCM 미확정·격리, 재시작과 영수증 등록 후 경보 해제 |
| `test -PciTestGroup=worker` | 108 | 8분 06초 | 트래픽 분리, Redis 발송 한도, 모니터링, 처리 중 DB 장애 |
| `test -PciTestGroup=recovery` | 11 | 7분 00초 | 프로세스 종료, Kafka 커밋 전후 장애와 재할당 |

네 그룹 모두 첫 실행에 통과했다. 컴파일 산출물은 다음 그룹에서 재사용했고 `test` 작업은 그룹마다 새로 실행했다. XML과 실행 로그에서 73개 클래스의 553개 사례를 대조했다. 실패·오류·건너뜀은 각각 0개였다. 별도 사본에서 `test --test-dry-run`으로 열거된 450개가 모두 실행됐다. 실행 시 펼쳐진 매개변수 사례가 103개 더 있었다. 클래스·메서드·인자를 포함한 실행 로그의 중복은 없었다.

### 추가 검증과 한계

- Worker 변경만 포함한 중간 버전과 캠페인 계측까지 포함한 중간 버전에서 각각 `testClasses` 빌드에 성공했다.
- `python3 -B -m unittest scripts/experiments/test_*.py`로 실험 도구 121개 테스트가 통과했다. 별도 합성 점검 6개로 MySQL 누적값 차이, 자료 누락·초기화 거부, 120초와 50ms 경계, p95와 초과 건수 계산을 확인했다.
- 기존 실험 JSON 78개의 형식과 문서 내부 링크를 확인했다. 재현 패치 9개는 `git apply --stat`으로 파싱했다. 패치 5개에서 빈 문맥 행을 나타내는 한 칸 공백 11개를 유지했다. 과거 실험 버전에 패치를 다시 적용하지 않았다.
- 기본 테스트에서 제외한 장시간 실험, 100만 건 발송, 서울 EC2, 실제 FCM, 원격 CI는 이번에 실행하지 않았다. [목표 달성 판정](PROJECT_STATUS.md)은 기존 측정 범위를 따른다.
