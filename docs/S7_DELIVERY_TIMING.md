# S7 JDBC와 Kafka offset 저장 비용 세분화

2026-11-02. 시작c64acf0/main. [앞선 Relay1/2개 비교](S7_RELAY_SCALING_PILOT.md)에서 일관된 처리량 증가를
확인하지 못했고 캠페인 Hikari 대기가 관측됐다. 기존 저장소 caller timer가 포함한 비용을 더 나눠 확인한다.
운영 Java/resources, 발송 한도, DB 격리 수준, ACK/offset 정책을 변경하지 않는 **테스트 전용 관찰**이다.

## 관찰 방법과 경계

`deliveryTimingPilot`만 `DeliveryTiming.Wiring`을 명시적으로 추가한다. 사전 저장 앱에는 적용하지 않는다.
라이브 역할별 실제 Hikari DataSource를 감싸되 같은 pool/transaction manager를 사용하며 풀 unwrap과 종료를 보존한다.
컨슈머 생성기의 post processor는 실제 consumer의 메서드/인수를 한 번 그대로 전달한다.
자체 offset 커밋이나 재시도는 하지 않는다. 실제 컨테이너의 RECORD ack와 syncCommits=true를 확인한다.

기존 트랜잭션 proxy의 바깥쪽에 테스트 advice를 추가해 아래 범위에만 JDBC 작업을 귀속한다.

- OUTBOX_CLAIM / OUTBOX_PUBLISHED / OUTBOX_FAILED
- WORKER_INITIAL: permit 확인 전의5인수 claim
- WORKER_ADMITTED: permit 후 재검증/시도 시작 claim
- WORKER_COMPLETE: 결과/시도 이력 저장
- CONSUMER: Kafka commit API만 관찰

API 접수와 지표 갱신 등 이 scope 밖의 SQL은 세부 JDBC 집계에서 제외한다. 전체 DB 부하를 모두 귀속한 결과는 아니다.

STORE_CALL은 트랜잭션 시작/종료를 포함한 전체 호출이다. 같은 트랜잭션의 내부 self-invocation은 별도 scope가 아니다.
세부 계측 이름은 enum으로 고정하고 SQL/파라미터/수신자/토큰/본문/레코드/commit 인수의 offset map/예외 메시지를 저장하지 않는다.
기존 최종 정합성 검증의 토픽·파티션별 end/committed 집계는 유지한다.
역할당7×14개 집계 칸에 count/failures/total/mean/max만 보관한다. 호출별 표본이나 무한 버퍼는 없다.
ThreadLocal scope는 finally에서 복구/제거하며 예외는 원래 객체를 호출자에게 전달한다.

| 구간 | 포함하는 시간과 한계 |
| --- | --- |
| ACQUIRE | Hikari getConnection 호출. checkout 대기 외에 검증/연결 준비가 포함될 수 있어 순수 queue wait로 단정하지 않음 |
| PREPARE | JDBC prepare/createStatement 호출. 서버 SQL parse 시간과 동일하지 않음 |
| EXECUTE | JDBC execute 계열. 클라이언트/네트워크/서버·잠금/결과 버퍼링을 포함할 수 있으며 DB CPU 시간이 아님 |
| COMMIT / ROLLBACK | JDBC 메서드가 반환할 때까지. commit 시간만으로 fsync 병목을 확정하지 않음 |
| AUTOCOMMIT_STATE | get/setAutoCommit. 확인·시작·복원을 함께 집계하며 설정 값은 저장하지 않음 |
| ISOLATION_STATE | get/setTransactionIsolation. 기존 READ COMMITTED 설정과 복원 비용을 포함 |
| READ_ONLY_STATE | is/setReadOnly 확인·설정 |
| CONNECTION_STATE | 위 분류 외 connection API |
| RELEASE / STATEMENT_CLOSE | 연결 반환 / statement 종료 |
| COMMIT_SYNC | consumer.commitSync의 원래 overload가 반환할 때까지 |
| COMMIT_ASYNC_SUBMIT | 호출될 경우 제출 시간만 의미. 이 실험은0이어야 하며 비동기 완료 시간으로 해석하지 않음 |

STORE_CALL과 내부 구간은 중첩되므로 함께 합산하지 않는다. 전체에서 내부 합을 뺀 값에는 결과 매핑/CPU,
미계측 API/프레임워크 처리/스케줄링과 관찰 오버헤드가 남는다. 서로 다른 스레드의 시간도 wall time 비율로 합산하지 않는다.
구간 p95는 측정하지 않으며 mean/max와 기존 실시간 API p95를 구분한다.

세부 집계 범위는 **라이브 앱 생성부터 종료까지**이며 실시간 단독50건/idle/마지막 종료 경로도 포함한다.
사전 저장은 제외한다. 기존9개 pipeline timer의 마지막 스냅샷과 종료 경계가 다를 수 있다.
컨슈머 커밋에는 할당/리밸런스 시 호출도 포함될 수 있어 count가 항상 발송 건수라고 가정하지 않는다.
앱 종료 뒤 active0/각 pool 종료/역할별 consumer3개 wrapping을 확인하고 집계한다.
Worker 각 단계의 call/acquire/commit 수, Outbox 완료 SQL 수와 consumer commit 수를 작업 수와 대조한다.

## 실험 조건과 명령

- 1000건으로 연결 검증 후10000건을 Relay1→2→2→1, 조건별2회 실행한다. 매번 새 JVM/격리 인프라다.
- 완료 저장 CAMPAIGN10/REALTIME1, Worker3/HTTP3/Redis3/Hikari4/queue0, 역할별 요청·Retry 각3파티션.
- 총1000/s·burst100, 캠페인200/s·burst20, HTTP Mock SUCCESS/1ms/max-in-flight8.
- 실시간 단독50건 뒤 응답+200ms 순차 probe. 접수5초/발송900초/표본5000개/task25분 상한.
- Java21/Boot3.5.16/Gradle8.14.5/test JVM512MiB, MySQL8.4.8(2CPU/2GiB/buffer pool512MiB),
  Kafka broker4.0.2(1CPU/1GiB)/client3.9.2, Redis7.4.11(1CPU/256MiB).
- 전체 대상/성공 시도1회/HTTP 감사/Outbox PUBLISHED/offset=end/quota를 기존 방식대로 대조한다.

```bash
caffeinate -i ./gradlew --no-daemon --console=plain deliveryTimingPilot -PdeliveryTargets=1000 -PcampaignRelays=1
caffeinate -i ./gradlew --no-daemon --console=plain deliveryTimingPilot -PcampaignRelays=1
# 원본을 별도 보존한 뒤2,2,1을 각각 실행
```

출력은 `build/reports/delivery-timing-pilot/relays-N-targets-T.json`이다.
같은 조건을 재실행하기 전 `docs/experiments/`에 별도 이름으로 복사한다.
기존 task와 test/build에는 계측을 자동 적용하지 않으며10만/100만 실행은 허용하지 않는다.

관찰을 켠 결과이므로 이전 무계측 처리량과 직접 비교해 성능 개선/오버헤드를 확정하지 않는다.
조건별2회/공유 호스트/closed-loop probe로 실시간 SLO나 여러 서버의 성능을 증명하지 않는다.

## 연결 검증과 원본

- 첫 단위 검증은6초/8개 중7개 통과·1개 실패였다. SQL 실패를 검증할 테스트 JDBC 대역이 지원하지 않는
  바인딩 인수 없는 update(String)의 Statement 경로를 호출했다. 대역에 맞는 PreparedStatement 경로로 수정한 뒤9개 모두4초/실패·오류·스킵0이었다.
  실제 운영 코드의 커밋/롤백 수정은 아니다.
- [1천 건 v1](experiments/s7-delivery-timing-2026-11-02-smoke-v1.json):42초/테스트1개 통과,
  캠페인1000+실시간97=HTTP1097건 전수 대조. 발송10.687초. 연결 상태를 한 묶음으로 관찰했다.
- [1천 건 v2](experiments/s7-delivery-timing-2026-11-02-smoke-v2.json):44초/테스트1개 통과,
  캠페인1000+실시간98=HTTP1098건 전수 대조. 발송10.671초.
  autoCommit/격리 수준/read-only를 나누고 계측 count의 누락 가드를 추가했다.
- 후속1만 건은 v2의 [동일 소스 SHA-256](experiments/s7-delivery-timing-2026-11-02-source.json)을 고정한다.
  기준c64acf0에 아직 커밋하지 않은 테스트 계측을 포함하므로c64acf0 자체의 결과라고 표현하지 않는다.

## 1만 건 실제 결과

아래 네 task는 BUILD SUCCESSFUL/종료 코드0/각1개 테스트 통과/실패·오류·스킵0이다.
소스 SHA-256은 실행 전후 동일했다. 캠페인40000+실시간1717=HTTP41717건을 전수 대조했고 중복·매핑·Mock 오류0이다.
네 독립1만 건의 합계이며 단일 연속4만 건을 뜻하지 않는다. 별도1천 건 두 번은 이 합계에 포함하지 않는다.

| 순서 / Relay | 사전 저장초 | 발송초 / 처리량 | 혼합 API p95 / 최대ms | DB 완료 p95 / 최대ms | 실시간 수 | task 전체 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 / 1개 a | 17.215 | 83.733 / 119.428/s | 13.432 / 57.451 | 475.278 / 644.722 | 440 | 2분13초 |
| 2 / 2개 a | 14.267 | 93.196 / 107.301/s | 20.123 / 145.725 | 509.584 / 693.763 | 476 | 2분19초 |
| 3 / 2개 b | 14.445 | 71.916 / 139.050/s | 9.157 / 22.851 | 488.970 / 632.409 | 387 | 1분55초 |
| 4 / 1개 b | 14.751 | 78.354 / 127.626/s | 9.665 / 69.546 | 483.965 / 599.884 | 414 | 2분1초 |

단독 API p95는19.112/20.063/20.484/26.067ms였다. 혼합 요청 표본390/426/337/364개 외 각50개 단독 요청이 있다.
Relay1 범위119.428~127.626/s, Relay2 범위107.301~139.050/s이며 일관된 개선은 확인하지 못했다.
5초 접수 timeout은 발생하지 않았지만 원래100만 건 장애 원인을 확정하거나 해소한 결과가 아니다.

### Worker 한 건에 드는 비용

각 실행에서 캠페인 WORKER_INITIAL/ADMITTED/COMPLETE의 STORE_CALL·ACQUIRE·COMMIT은 각각10000회,
ROLLBACK0회였다. JDBC EXECUTE는 각각40000/80000/40000회로 **이 설정에서 알림당16회**였다.
Kafka commitSync는10000회, commitAsync는0회였다. 세부 계측 실패 수는 두 역할 모두0이었다.
이 수치는 Redis permit 전후 두 번 claim하는 현재 정상 HTTP 발송 설정에 해당한다.
다른 프로필/재시도/완료 재소비까지 같은 횟수라고 일반화하지 않는다.

아래 값은 Worker 세 단계의 누적 caller 시간/완료 알림10000개다. 전체 wall time 비율이 아니다.
STORE_CALL은 내부 열을 포함한다. offset 저장은 기존 handler 종료 뒤의 별도 구간이다.

| 조건 | Worker 저장소 전체ms/건 | 연결 획득 합ms/건 | JDBC 실행 합ms/건 | DB 커밋 합ms/건 | autoCommit 확인·설정 합ms/건 | offset 저장 평균ms/회 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1개 a | 14.545 | 0.004 | 8.232 | 3.639 | 2.349 | 5.986 |
| 2개 a | 18.420 | 0.715 | 10.055 | 4.338 | 2.886 | 5.892 |
| 2개 b | 12.695 | 0.561 | 6.796 | 2.981 | 2.029 | 5.770 |
| 1개 b | 12.491 | 0.004 | 7.124 | 3.020 | 2.039 | 6.008 |

연결 획득은2개에서 늘었지만 전체 비용을 연결 대기 하나로 설명할 수 없다.
건별 SQL/트랜잭션 왕복과 **기존 handler timer 바깥의 offset 저장 약6ms**도 관측했다.
네 실행에서 offset 저장 평균이 비슷하게 관측됐으며 broker CPU/fsync/네트워크 중 단일 원인을 확정하지 않는다.
157개 자원 샘플이나 네 번의 실행으로 성능 차이의 통계적 유의성을 주장하지 않는다.

### Outbox 선점의 연결·트랜잭션 상태 비용

아래는 빈 폴링을 포함한 선점 호출당 누적 시간/호출 수다. READ COMMITTED를 설정하고 복원하는 비용이 나타난다.
교차 역할 잠금 방지에 필요한 격리 수준을 제거하거나 SQL 인덱스를 되돌리지 않는다.

| 조건 | 호출 수 | 전체ms/호출 | 획득 | JDBC 실행 | 커밋 | autoCommit 상태 | 격리 수준 상태 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1개 a | 10035 | 4.549 | 0.002 | 1.451 | 1.321 | 0.663 | 1.033 |
| 2개 a | 10822 | 5.963 | 0.429 | 1.710 | 1.550 | 0.841 | 1.344 |
| 2개 b | 10550 | 4.985 | 0.351 | 1.423 | 1.323 | 0.700 | 1.114 |
| 1개 b | 10063 | 3.878 | 0.002 | 1.236 | 1.083 | 0.566 | 0.910 |

PUBLISHED 저장은1008/1042/1002/1001번의 트랜잭션에 각각10000개의 기본키 단건 UPDATE를 수행했다.
UPDATE 호출은 줄이지 않고 같은 트랜잭션 안에서만 commit을 묶는 기존 구현을 유지했다.

| 조건 | 자원샘플 | heap / MySQL cgroup 최대MiB | 스레드최대 | Hikari waiting 최대 C / RT |
| --- | ---: | ---: | ---: | ---: |
| 1개 a | 40 | 103.237 / 474.211 | 99 | 0 / 0 |
| 2개 a | 44 | 103.615 / 513.266 | 100 | 1 / 0 |
| 2개 b | 35 | 103.573 / 477.828 | 100 | 1 / 0 |
| 1개 b | 38 | 101.371 / 478.016 | 99 | 0 / 0 |

MySQL cgroup max/oom/oom_kill0, Hikari 상태 결측0/maximum4를 확인했다.
각 역할 pool1개 종료와 consumer3개 wrapping, 최종 activeCalls0도 확인했다.
Hikari 표본0을 모든 순간의 대기 부재로 해석하지 않는다.

### 원본

- [1개 a](experiments/s7-delivery-timing-2026-11-02-1a.json): `bb2f5681330f7459e721e1e3f73906172ff0b91cf7ad92601c597ce914e97808`
- [2개 a](experiments/s7-delivery-timing-2026-11-02-2a.json): `262f318c337fe9a56f8d35596b59e2bd290b98f37aefeab6036b39f690170c4c`
- [2개 b](experiments/s7-delivery-timing-2026-11-02-2b.json): `d23e19b022338bf6f4eb044b3900404a8d057a6c65659fcb71fbf59f6fdd0b43`
- [1개 b](experiments/s7-delivery-timing-2026-11-02-1b.json): `2e8c5c00807f7574c5304f660a160333ba61306b0fbd784c4bbc6ab4a29d1005`

원본은 build 출력에서 수정 없이 복사했다. UUID/비유한 값/민감 필드 미포함을 확인했다.
앞선100만 건 실패 원본은 변경하지 않으며100만 건/유료 서버/실제 공급자 호출/푸시는 이번 범위에 포함하지 않는다.

## 다음 작은 실험과 한계

후보는 **DB 완료된 레코드의 offset 저장을 개수·시간 기준으로 제한해 묶는 선택적 비교**다.
RPC 횟수를 줄일 가능성과 장애 시 이미 완료한 레코드의 재소비 범위 증가를 함께 검증해야 한다.
미완료 offset을 건너뛰지 않는지, 오류·재시작·리밸런스에서 공급자 중복 호출을 차단하는지 확인하기 전 기본 RECORD를 변경하지 않는다.
현재 결과는 해당 기능을 구현하거나 속도 향상을 증명한 결과가 아니다. DB SQL/commit 비용도 계속 남는다.

## 기본 회귀

전체 `caffeinate -i ./gradlew --no-daemon --console=plain build`는 BUILD SUCCESSFUL11분36초/종료 코드0이었다.
최종36개 클래스 JUnit XML과 콘솔을 대조해 **283개 통과/실패·오류·스킵0**을 확인했다.
기존278개와 새 계측 검증5개이며 별도1천 건2회/1만 건4회와 구분한다.
운영 코드가 같아 bootJar/mockServerJar는UP-TO-DATE였고 기본 회귀는 실제 재실행했다.
종료 뒤에도 소스 해시와 원래100만 건 FAIL 원본이 같음을 확인했다.
격리 컨테이너는 정리됐고 기존 사용자 MySQL만healthy로 남았다. Git identity와 원격main을 읽기 전용으로 확인했으며 푸시하지 않았다.

## 2026-11-24 100명 묶음과 워커 2개의 단계별 시간

기존 워커 타이머로 합성 대상 1만 명을 로컬 HTTP Mock에서 1회 처리했다. 기준 커밋은 `40c3a51`이며
기존 로컬 테스트 변경을 포함한 작업 트리에서 실행했다. 새 계측과 운영 코드 변경은 없다. 노트북은 배터리 상태였다.

```bash
caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot -PdeliveryTargets=10000 -PgroupedOutbox=true -PcampaignConsumers=2 -PtraceAdmission=commit
```

Outbox 100명 묶음, 캠페인 워커 2개, 실시간 워커 3개, Kafka 토픽별 파티션 3개, 캠페인 한도 초당 200건,
Mock 기본 지연 1ms를 사용했다. MySQL 8.4.8에서 `log_bin=1`, `sync_binlog=1`,
`innodb_flush_log_at_trx_commit=1`, `innodb_flush_method=O_DIRECT`를 실행 중 직접 확인했다.

| 캠페인 워커 구간 | 호출 수 | 평균 ms/호출 |
| --- | ---: | ---: |
| 허가 전 DB 확인 | 10,004 | 1.798 |
| 허가 후 DB 선점과 시도 기록 | 10,000 | 3.591 |
| HTTP Mock 호출 | 10,000 | 1.637 |
| DB 결과 저장 | 10,000 | 2.603 |

위 네 구간의 합계 중 DB 세 구간은 83.0%였다. 알림당 누적 DB 호출 시간은 7.992ms였고, 이 중
발송 전 두 구간은 5.390ms였다. 서로 다른 워커의 누적 호출 시간이며 발송 전체 경과 시간의 비율로 환산하지 않는다.
DB 구간은 SQL·트랜잭션·연결 비용을 포함한다. 이 실행에서는 캠페인 워커의 JDBC SQL·커밋을 각각 측정하지 않았다.

캠페인 사전 저장 10.943초, 발송 65.500초(152.67건/초)였다. 혼합 구간의 실시간 310건에서 접수 p95는
7.755ms, 같은 요청의 JDBC 커밋 p95는 1.888ms였다. 이 커밋 p95는 실시간 API의 접수 트랜잭션 기준이다.
신규 실행에서 JUnit 1개가 통과했다. 캠페인 10,000건과 실시간 360건(단독 50건 포함)의 Mock 수락·DB 완료·Kafka 최종
커밋을 대조했다. 중복 수락, 재시도, DLQ는 각각 0건이다.
로컬 원본 경로는 `build/reports/campaign-outbox-comparison/grouped-5870164786042472187/result.json`이다.

다음 최적화 후보로 발송 전 DB 조회의 왕복 비용을 확인한다. 발송 허가 뒤의 재검증과 수신자별 시도 기록은
유지한 채 조회를 줄일 수 있는지 본다. 외부 공급자 지연이 달라지면 단계별 비중도 달라질 수 있다.

## 2026-11-24 워커 선점의 알림 조회 합치기

기존 워커는 알림의 기본키를 `FOR UPDATE`로 조회해 발송 경로를 확인한 뒤 같은 행을 다시 읽었다.
같은 잠금 조회에서 알림과 발송 경로를 함께 읽도록 변경했다. 기존 `JdbcTemplate`과 알림 행 매핑을
재사용했다. 기본키 조건과 `notification → delivery_task` 잠금 순서를 유지했다. MySQL은 유일 키의 단건
잠금 조회에서 찾은 레코드를 잠근다. [MySQL 8.4 잠금 읽기](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html) · [잠금 범위](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html) · [Spring JDBC 6.2](https://docs.spring.io/spring-framework/reference/6.2/data-access/jdbc/core.html)

실시간과 캠페인의 공통 선점 경로에 적용했다. 정상 발송에서 Redis 허가 전의 확인과 허가 후의 선점이
각각 조회 1회를 줄인다. 두 트랜잭션과 허가 후 재검증, 만료 및 시도 이력, 결과 저장 순서는 동일하다.

```bash
caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot -PdeliveryTargets=10000 -PgroupedOutbox=true -PcampaignConsumers=2 -PtraceAdmission=commit -PobserveChunkWait=true -PgroupedCampaignPartitions=3 -PgroupedCampaignSeed=1
```

`40c3a51`과 기존 로컬 테스트 변경을 기준으로 각 회차의 MySQL·Kafka·Redis를 새로 시작했다.
기존 → 변경 → 변경 → 기존 순서로 1만 건씩 실행했다. 전 회차가 배터리 상태였고 100명 묶음,
캠페인 워커 2개·실시간 워커 3개, 캠페인 한도 초당 200건, MySQL 내구성 설정을 맞췄다.
합성 키를 고정해 각 회차의 캠페인 요청 레코드 100개가 파티션별 32·36·32개로 배치됐다.
실시간 p95는 발송 시작 후 공통 64.082초 안에 시작하고 응답까지 받은 요청을 각각 집계했다.

| 순서 / 조건 | 발송 초 | 허가 전후 DB 시간 ms/건 | 실시간 접수 p95 ms | 실시간 JDBC 커밋 p95 ms | 공통 실시간 건수 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 / 기존 | 67.305 | 5.410 | 7.466 | 2.166 | 303 |
| 2 / 변경 | 65.884 | 5.117 | 8.287 | 1.905 | 303 |
| 3 / 변경 | 64.082 | 4.817 | 6.689 | 1.821 | 304 |
| 4 / 기존 | 67.575 | 5.447 | 7.943 | 1.994 | 304 |

변경 전후로 발송 시간은 첫 비교에서 2.1%, 역순 비교에서 5.2% 줄었다. 허가 전후 DB 호출 누적 시간은
알림당 각각 5.4%, 11.6% 줄었다. 실시간 접수 p95는 첫 비교에서 늘고 역순에서 줄었다.
각 조건 두 번의 로컬 Mock 관측이며 단말 도착이나 운영 규모의 효과는 여기서 추정하지 않는다.

본실험 JUnit 4개가 새로 실행돼 통과했다. 캠페인 4만 건과 실시간 1,453건(단독 200건 포함)의 Mock 수락,
DB 완료, 최종 Kafka 커밋을 대조했다. 중복 수락, 재시도, DLQ는 각각 0건이었다.

변경 후 집중 회귀 8개가 새로 실행돼 통과했다. 동시 선점의 시도 1회 보장, 시도 기록 실패의 롤백,
완료 후 재소비, 예정 시각 전 재시도 차단, 캠페인 묶음 부분 실패 후 재개, 두 앱의 예산 공유,
만료 작업의 허가 확인과 소진 처리, 잘못된 토픽의 오프셋 보존을 다뤘다.

로컬 원본 경로는 실행 순서대로 다음과 같다.

1. `build/reports/grouped-campaign-partitions/partitions-3-1178437896002767215/result.json`
2. `build/reports/grouped-campaign-partitions/partitions-3-9914169379750484623/result.json`
3. `build/reports/grouped-campaign-partitions/partitions-3-5981424671823369680/result.json`
4. `build/reports/grouped-campaign-partitions/partitions-3-13577354567931640158/result.json`

## 2026-11-24 워커 선점 조회 변경의 10만 건 비교

앞선 SQL 통합을 10만 건에서 기존 → 변경 순서로 각 1회 확인했다. 독립 로컬 복사본에서
`40c3a51` 기준의 `JdbcNotificationStore`와 `WorkerStore` 두 파일만 바꿨다. 테스트 계측은 양쪽에 같이 적용했다.
각 회차에 새 Docker MySQL·Kafka·Redis를 사용했다. Outbox 최대 100명, 캠페인 워커 2개,
실시간 워커 3개, 캠페인 초당 200건, 파티션 3개를 사용했다. 캠페인 요청 레코드 1,000개는
두 회차 모두 파티션별 347·338·315개였다. MySQL 8.4.8에서 `log_bin=1`, `sync_binlog=1`,
`innodb_flush_log_at_trx_commit=1`, `innodb_flush_method=O_DIRECT`를 확인했다.

```bash
caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryLoad \
  -PgroupedOutbox=true -PcampaignConsumers=2 -PtraceAdmission=commit \
  -PobserveChunkWait=true -PgroupedCampaignPartitions=3 -PgroupedCampaignSeed=1 \
  -PtraceCampaignWorkerDb=true
```

기존 테스트용 JDBC 계측을 캠페인 워커에 켰다. 허가 전 확인과 허가 후 선점은 `claim`의
`sendPermitted` 인수로 구분한다. SQL 실행은 JDBC 실행 호출의 경과 시간이며 커밋은
별도 JDBC 커밋 호출의 경과 시간이다. 각 구간의 누적 호출 시간은 완료 대상 수로 나눴다.
실시간 p95는 발송 시작 후 공통 786.130초 내에서 시작하고 응답까지 받은 요청을 집계했다.

| 지표 | 기존 | 변경 |
| --- | ---: | ---: |
| 캠페인 발송 시간 | 786.130초 | 839.610초 |
| 캠페인 발송 처리량 | 127.21건/초 | 119.10건/초 |
| 공통 구간 실시간 요청 | 3,654건 | 3,494건 |
| 실시간 API 접수 p95 | 10.954ms | 21.784ms |
| 실시간 JDBC 커밋 p95 | 6.113ms | 15.157ms |
| 허가 전 확인 SQL 실행 횟수 / 호출 | 4 | 3 |
| 허가 후 선점 SQL 실행 횟수 / 호출 | 8 | 7 |
| 허가 전후 SQL 실행 누적 시간 / 완료 건 | 3.328ms | 2.825ms |
| 허가 전후 JDBC 커밋 누적 시간 / 완료 건 | 1.610ms | 2.404ms |
| 결과 저장 JDBC 커밋 누적 시간 / 완료 건 | 1.399ms | 2.248ms |

선점 전후 SQL 실행 시간은 15.1% 줄었고 발송 완료는 약 53.5초(6.8%) 길었다. 결과 저장에서도
커밋이 길어졌다. 특히 발송 경과 200~400초에서 실시간 접수 p95는 10.96ms → 96.46ms,
JDBC 커밋 p95는 6.08ms → 55.84ms였다. 두 회차는 배터리 상태였으며 첫 시작·전환·마지막 종료에서
잔량은 31%·24%·17%였다. 각 조건 1회라 코드 변경과 실행 순서, 공유 환경의 영향을 분리하기 어렵다.
성능 개선으로 반영할 판단은 보류했다. 추가 비교가 필요하면 외부 전원에서 변경 → 기존 순서를 우선한다.

본 실험 JUnit 2개와 1,000건 예비 실행, JDBC 계측 단위 테스트 10개, 기존 1,000건
`deliveryTimingPilot` 경로가 각각 새로 실행돼 통과했다. 본 실험에서 캠페인 20만 건과 실시간
7,490건(단독 100건 포함)의 Mock 수락, DB 완료, Kafka 최종 커밋을 대조했다. 중복 수락·재시도·DLQ는
0건이었다. 로컬 원본은 `build/reports/worker-claim-100k.3hseNl/before.json`과 `build/reports/worker-claim-100k.3hseNl/after.json`에 있고,
공통 구간 계산은 같은 디렉터리의 `comparison.json`에 보관했다.

## 2026-11-24 MySQL binlog 그룹 커밋 지연 비교

커밋 비용을 줄일 후보로 MySQL 8.4.8의 `binlog_group_commit_sync_delay` 0μs와 200μs를 비교했다.
200μs는 binlog를 동기화하기 전에 다른 트랜잭션이 같은 그룹에 들어올 시간을 확보한다.
MySQL은 동기화 호출이 줄어들 수 있고 개별 트랜잭션 지연은 늘 수 있다고 설명한다.
[MySQL 그룹 커밋 설정](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html#sysvar_binlog_group_commit_sync_delay)

격리 복사본의 운영 코드는 `40c3a51`이었다. 각 회차의 MySQL·Kafka·Redis를 새로 시작했다. 100명 묶음,
캠페인 워커 2개, 실시간 워커 3개, 캠페인 초당 200건, 토픽별 3파티션을 고정했다.
캠페인 요청 100개는 워커 실행마다 파티션별 32·36·32개로 배치됐다. MySQL에서 `log_bin=1`,
`sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`, `innodb_flush_method=O_DIRECT`, 그룹 지연 건수
임계값 0 및 각 회차의 지연값을 직접 읽어 확인했다. 시작과 종료에서 배터리였으며 본실험 중 잔량은
13%에서 7%로 내려갔다.

```bash
caffeinate -i ./gradlew --no-daemon --console=plain campaignDeliveryPilot -PdeliveryTargets=10000 \
  -PgroupedOutbox=true -PcampaignConsumers=2 -PtraceAdmission=commit \
  -PobserveChunkWait=true -PgroupedCampaignPartitions=3 -PgroupedCampaignSeed=1 \
  -PtraceCampaignWorkerDb=true -PbinlogGroupCommitDelayMicros=0
```

본실험 순서는 0 → 200 → 200 → 0μs였다. 실시간 p95는 캠페인 시작 후 공통 67.665초
안에 시작해 응답받은 요청으로 계산했다. 각 회차의 공통 구간 표본은 319·318·321·321건이다.
binlog 파일 작업은 발송 시작 직전과 마지막 Kafka 오프셋 확인 직후의 `COUNT_MISC` 차이였다.
이 집계에는 `SYNC` 외에도 파일 열기·닫기 등의 작업이 포함된다. [MySQL 파일 I/O 집계](https://dev.mysql.com/doc/refman/8.4/en/performance-schema-file-summary-tables.html)

| 순서 / 지연 | 캠페인 발송 초 | 실시간 접수 p95 ms | 실시간 커밋 p95 ms | 캠페인 선점 커밋 평균 ms | 캠페인 결과 커밋 평균 ms | binlog 기타 작업 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 / 0μs | 77.670 | 10.942 | 2.601 | 1.006 | 1.010 | 21,601 |
| 2 / 200μs | 92.785 | 9.579 | 3.355 | 1.931 | 1.926 | 15,722 |
| 3 / 200μs | 81.714 | 7.510 | 2.668 | 1.776 | 1.777 | 15,366 |
| 4 / 0μs | 67.665 | 7.080 | 1.865 | 0.852 | 0.859 | 21,645 |

200μs에서 binlog 기타 작업은 두 비교에서 27.2%·29.0% 줄었다. 캠페인 평균 완료 시간은
72.667초 → 87.249초였고, 캠페인 선점과 결과 커밋 및 실시간 JDBC 커밋 p95는 두 비교에서
늘었다. 실시간 접수 p95는 비교 방향이 달랐다. 이 부하의 발송 성능 기준으로 기본값 0μs를 유지한다.

1천 건 예비 실행과 본실험 4회에서 JUnit이 각각 새로 실행돼 통과했다. 본실험에서 캠페인 4만 건과
실시간 1,710건의 Mock 수락·DB 완료·최종 Kafka 커밋을 대조했다. 중복 수락·재시도·DLQ는 0건이었다.
합성 실험의 로컬 원본 4개와 공통 구간 요약은 `build/reports/binlog-group-commit.YtuDIz/`에 저장했다.

## 2026-11-25 MySQL 호스트 비교의 로컬 기준

MySQL 위치만 바꾸는 실험을 위해 시험 전용 `mysqlHostComparison=local|tunnel`을 추가했다.
두 조건 모두 별도 MySQL 컨테이너 자원 조회를 발송 루프에서 제외하고 동일하게 계측한다.
`tunnel` 경로는 루프백의 임시 MySQL 8.4.8에 접속하며 Flyway 전에 대상 스키마가 비어 있는지 검증한다.
애플리케이션·Kafka·Redis·HTTP Mock과 부하 발생 위치는 Mac에 고정한다. 외부 호스트 비교에는
MySQL 연결 왕복 지연도 포함된다.

격리 복사본의 운영 코드 `40c3a51`, 100명 묶음, 캠페인 워커 2개, 실시간 워커 3개,
토픽별 3파티션, 캠페인 초당 200건, MySQL 기존 내구성과 그룹 커밋 지연 0μs를 사용했다.
로컬의 1만 건은 78.154초에 완료됐다. 같은 실행의 혼합 실시간 370건에서 접수 p95는 13.451ms,
JDBC 커밋 p95는 3.676ms였다. Mock 수락·DB 완료·Kafka 최종 위치 대조와 JUnit 1개가 통과했다.
동일 Mac의 별도 임시 MySQL로 루프백 연결 경로를 검증한 1천 건도 통과했고, 같은 스키마를 다시 사용했을 때는
비어 있지 않다는 사전 검사에서 기동을 막았다. 임시 DB를 종료했다.

AWS 콘솔 로그인 후 서울 EC2가 실행 중이며 상태 검사 3개를 통과한 것을 확인했다.
현재 Mac의 SSH는 동일한 서버 주소에서 인증 전에 시간 초과됐다. 외부 Linux의 1만 건 측정은
SSH 접속 대기 중이다. 두 값의 공통 구간 비교는 외부 결과가 확보되면 계산한다.
로컬의 원본은 `build/reports/mysql-host-comparison.BnJNa9/local-matched.json`, 연결 경로 검증 원본은 `build/reports/mysql-host-comparison.BnJNa9/external-smoke.json`이다.

## 2026-11-25 로컬과 서울 EC2 MySQL 1천 건 비교

현재 Mac 네트워크에서 Hiddify를 통해 EC2의 공개 DNS 이름으로 SSH에 접속했다. 승인받은 단일 IPv4
SSH 규칙을 적용하고 기존 규칙을 보존했다. 원격 MySQL 8.4.8은 EC2의 루프백에만 바인딩하고 SSH로
전달했다. Mac에서 애플리케이션, Kafka, Redis, HTTP Mock 및 부하 발생기를 실행했다.
동일 경로의 예상 소요 시간에 맞춰 양쪽 1천 건 비교를 선택했다.

본 비교는 운영 코드 `40c3a51`의 격리 복사본에서 각 1회 실행했다. 시작과 종료에 외부 전원을 확인했다.
100명 묶음, 캠페인 워커 2개, 실시간 워커 3개, 캠페인 한도 초당 200건, 기존 내구성
`log_bin=1`·`sync_binlog=1`·`innodb_flush_log_at_trx_commit=1`·`O_DIRECT`, 그룹 지연 0을 맞췄다.
캠페인 요청 레코드 10개는 파티션별 4·3·3개였다. 로컬과 EC2 모두 MySQL 컨테이너에 2 CPU·2 GiB,
버퍼 풀 512 MiB를 설정했다. 원격 조건에는 Hiddify를 거치는 SSH 터널의 왕복 비용도 포함된다.

| 지표 | 로컬 Docker MySQL | 서울 EC2 MySQL·SSH |
| --- | ---: | ---: |
| 캠페인 1천 건 발송 | 8.786초 | 864.489초 |
| 사전 저장 | 1.388초 | 163.553초 |
| 공통 8.786초 실시간 접수 p95 | 15.861ms | 1130.222ms |
| 공통 구간 실시간 JDBC 커밋 p95 | 4.215ms | 177.459ms |
| 공통 구간 실시간 표본 | 39건 | 9건 |
| 전체 발송 구간 실시간 접수 p95 | 15.861ms | 1012.535ms |
| 전체 발송 구간 실시간 JDBC 커밋 p95 | 4.215ms | 175.209ms |
| 전체 발송 구간 실시간 표본 | 39건 | 1464건 |
| 캠페인 워커 JDBC 실행 누적 시간 / 건 | 5.334ms | 775.265ms |
| 캠페인 워커 JDBC 커밋 누적 시간 / 건 | 2.296ms | 157.092ms |

공통 구간에 시작과 응답이 모두 들어온 요청을 집계했다. 원격 공통 구간의 표본이 9건이므로
원격 p95는 이 표본에서 가장 느린 요청과 같다. 각 조건 1회 실험이며 결과는 현재 앱과 DB 사이의
연결을 포함한다. 이 구성에서 MySQL만 서울 EC2로 옮기는 것은 발송 시간을 줄이는 방법으로 채택하지 않는다.

원격 첫 시도는 사전 저장 후 실시간 단독 요청 42번째에서 5초 응답 제한에 걸렸다. 다음 시도는
캠페인 1천 건을 864.568초에 완료한 뒤 실시간 요청이 남은 상태에서 기존 30초 최종 대조 대기에 걸렸다.
마지막 시도는 캠페인 발송 종료 후의 실시간 소진 대기만 150초까지 허용했다. 5초 접수 제한,
캠페인 발송 시간 계산과 워커 설정은 그대로였다. 마지막 원격 시도에서 캠페인 완료 시 실시간 129건이 남았고
이후 118.820초에 소진됐다. 로컬 기준은 대기 조정 전 측정했다. 차이는 발송 측정이 끝난 뒤의 검증과 기록 경로에 있다.

비교에 포함된 로컬과 원격 JUnit이 각각 새로 실행돼 통과했다. 캠페인 2천 건과 실시간 1,603건에서
HTTP Mock 수락, DB 완료, Kafka 최종 커밋을 대조했다. 중복 수락·재시도·DLQ는 0건이었다.
임시 MySQL 컨테이너와 SSH 터널은 종료했다. 실행 중인 EC2와 승인받은 SSH 규칙을 유지했다.
로컬 원본과 요약은 `build/reports/mysql-host-comparison.BnJNa9/`에 보관했다.

## 2026-11-25 외부 전원에서 선점 SQL 10만 건 역순 비교

11월 24일의 계측 코드와 두 SQL 버전을 복사해 이번에는 조회 통합 → 기존 순서로 10만 건씩 실행한다.
조회 통합은 같은 알림을 잠그고 다시 읽던 두 SQL을 하나로 합친 변경이다. 두 버전의 소스 해시,
실행 전후 전원 상태, 혼합 요청의 시작·응답 시각과 JDBC 커밋 시간을 기록한다. 합성 키와
3개 파티션 배정, Outbox 100명, 캠페인 워커 2개와 실시간 워커 3개, 캠페인 초당 200건을 맞춘다.
비교 구간은 양쪽 발송이 모두 진행 중인 시간이며, 그 안에서 접수 응답을 마친 요청을 집계한다.

| 실행 조건 | 캠페인 발송 | 실시간 접수 p95 | 실시간 JDBC 커밋 p95 | 공통 구간 접수 표본 |
| --- | ---: | ---: | ---: | ---: |
| 조회 통합, 첫 실행 | 856.740초 | 20.330ms | 9.577ms | 3,850 |
| 기존 SQL, 두 번째 실행 | 972.087초 | 48.936ms | 15.535ms | 3,738 |

공통 구간은 856.740초였다. 두 회차의 시작·종료와 전원 전환 로그에서 AC를 확인했다.
조회 통합의 발송 시간은 이번에 11.9% 짧았고, 배터리에서 순서를 반대로 실행한 앞선 비교에서는
6.8% 길었다. 두 비교 모두 나중에 실행한 조건이 느렸다. 정확한 원인은 분리되지 않았다.
반복해서 확인된 변화는 허가 전후 SQL 실행이 정상 호출당 합계 12회에서 10회로 줄고 그 SQL의
누적 시간이 짧아진 점이다. 이번 비교의 기존·변경 SQL 누적 시간은 각각 완료 건당 3.91ms·3.25ms였다.
발송 시간과 실시간 p95를 근거로 기본 구현을 교체할 판단은 보류한다.

본실험 JUnit 2개가 새로 통과했다. 캠페인 20만 명과 실시간 8,212건의 DB 완료·Mock 고유 수락·Kafka
최종 커밋을 대조했고 중복 수락·잘못된 참조·Retry·DLQ는 0이었다. 각 회차의 캠페인 요청 레코드는
세 파티션에 347·338·315개였다. 원본과 전원 기록은 `build/reports/worker-claim-reverse-100k.OQ8RQQ/`에 있다.

## 2026-11-25 캠페인 성공 결과 1건과 최대 5건 커밋 비교

시험용 캠페인 워커에서 그룹 이벤트의 성공 결과만 모은다. 수신자별 공급자 호출, 선점 토큰 검증,
공급자 메시지 ID, 발송 시도 이력 갱신은 기존 메서드를 사용한다. 1건 조건은 기존 저장 메서드를
직접 호출한다. 5건 조건은 저장할 때만 트랜잭션을 열고 이 메서드들을 같은 트랜잭션에서 실행한다.
첫 성공 후 100ms가 지나면 타이머가 저장을 시작하며, 그 전에 5건이 모이거나 Kafka 레코드 처리가
끝나도 저장한다. 타이머에서 실패한 경우에도 리스너가 오류를 확인한다. 실시간 워커와 개별 재시도는
기존 경로로 처리한다. 이 비교에서는 테스트 클래스 경로에 결과 묶음 구현을 등록했다.

Rpush는 발송에 성공한 알림 ID들을 모아 한 번의 UPDATE로 기록한다. 이 실험에서는 수신자별 SQL과
선점 토큰 검사를 유지하고, 성공 결과를 몇 건씩 커밋하는지에 따른 차이를 측정했다.
OneSignal Journeys는 이벤트 ID에서 멱등키를 만들어 푸시를 재호출할 때도 사용한다.
여기서는 알림 UUID로 재호출한 뒤 HTTP Mock이 돌려준 ID를 최초 수락 ID와 대조했다.
[Rpush 발송 결과 저장 코드](https://github.com/rpush/rpush/blob/v9.2.0/lib/rpush/daemon/store/active_record.rb) ·
[OneSignal Journeys의 오류 처리](https://onesignal.com/blog/building-journeys/) ·
[OneSignal 멱등 요청의 응답](https://documentation.onesignal.com/reference/idempotent-notification-requests)

성능 비교는 선점 SQL이 기존 버전인 `40c3a51`을 기반으로 로컬 Mock 1만 명씩 1 → 5 → 5 → 1 순서로
측정한다. 다음 명령의 저장 단위만 바꾸며 각 회차에 MySQL·Kafka·Redis를 새로 기동한다.

```bash
./gradlew --offline --no-daemon --console=plain campaignDeliveryPilot \
  -PdeliveryTargets=10000 -PgroupedOutbox=true -PcampaignConsumers=2 -PtraceAdmission=commit \
  -PobserveChunkWait=true -PgroupedCampaignPartitions=3 -PgroupedCampaignSeed=1 -PcampaignCompletionBatchSize=5
```

강제 종료 검증에는 독립 워커 JVM, MySQL, Kafka, Redis, HTTP Mock의 수락 기록을 사용한다. 테스트는
다섯 번째 성공의 SQL까지 실행한 뒤 커밋 전 워커를 멈춰 세운다. 이 지점에 모이도록 이 검증의
타이머만 2초로 둔다. 독립 연결로 DB와 Kafka 위치를 읽고 JVM을 강제 종료한다. 기존 30초 선점 기한이
지난 뒤 같은 소비자 그룹으로 워커를 시작해 최초 수락 ID와 복구된 DB 결과를 수신자별로 대조한다.

### 강제 종료와 복구 결과

Mock 수락 5건 후 커밋 전, 독립 DB 연결에서는 5건이 모두 `PROCESSING`, 발송 시도는 모두 `STARTED`,
Kafka 커밋 위치는 0이었다. JVM을 강제 종료한 뒤에도 DB의 수락 완료는 0건이었다. 선점 기한 만료 뒤
새 JVM이 같은 Kafka 레코드를 다시 처리했다. 총 HTTP 요청은 10회, Mock 최초 수락은 5회, 최초 결과
재응답은 5회였다. 각 수신자의 첫 시도는 `UNKNOWN`, 두 번째는 `PROVIDER_ACCEPTED`였고 DB의 공급자
ID 5개는 Mock의 최초 ID와 전부 일치했다. Kafka 요청 레코드 1개의 최종 커밋 위치는 1이었다.
중복 수락 억제는 이 멱등키를 지원한 HTTP Mock에서 확인했다.

다음 수신자의 DB 선점을 3초 지연시켰을 때 100ms 타이머가 첫 성공을 먼저 저장했고 Kafka 위치는
0이었다. 같은 상황에서 결과 쓰기를 실패시키면 완료 행 0개·커밋 위치 0으로 리스너가 멈췄다.
세 경우와 기존 묶음 부분 실패·느린 묶음 재개를 포함한 JUnit 5개가 새로 통과했다.
초기 검증에서는 자식 프로세스가 캠페인 확장 모듈까지 기동해 JVM 시간대 검사에서 종료됐다.
자식의 역할을 발송 전용으로 바로잡고 다시 검증했다.

### 1만 건 혼합 부하 결과

| 실행 순서 / 성공 결과 커밋 단위 | 캠페인 발송 | 성공 결과 커밋 | 실시간 접수 p95 | 실시간 JDBC 커밋 p95 | 공통 구간 표본 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 / 1건 | 69.997초 | 10,000회 | 8.505ms | 2.015ms | 305 |
| 2 / 최대 5건 | 64.776초 | 2,021회 | 8.039ms | 2.123ms | 305 |
| 3 / 최대 5건 | 65.159초 | 2,010회 | 7.455ms | 1.759ms | 304 |
| 4 / 1건 | 72.639초 | 10,000회 | 8.662ms | 2.185ms | 302 |

4회 공통 구간은 발송 시작 후 64.776초다. 각 요청의 시작과 접수 응답이 구간 안에 들어올 때
같은 요청의 접수·JDBC 커밋 시간을 모아 p95를 계산했다. 캠페인 발송 시간은 사전 저장을 제외한다.
각 조건 두 번의 평균은 71.318초와 64.968초였고 최대 5건 방식이 8.9% 짧았다. 정순·역순의 발송
시간 단축은 각각 7.5%·10.3%였다. 성공 결과 커밋은 약 79.8% 줄었다. 전체 DB 트랜잭션 수에는
발송 전 확인과 선점도 포함된다. 두 비교에서 실시간 접수 p95는 낮아졌고 JDBC 커밋 p95는 방향이 달랐다.

모든 회차에서 AC 전원, MySQL 8.4.8의 `log_bin=1`·`sync_binlog=1`·`innodb_flush_log_at_trx_commit=1`·`O_DIRECT`,
캠페인 2개·실시간 3개 워커와 캠페인 요청 파티션별 32·36·32개를 확인했다. JUnit 4개가 새로 통과했다.
캠페인 4만 명과 실시간 1,479건에서 DB 완료·Mock 고유 수락·Kafka 커밋을 대조했다. 중복 수락·Retry·DLQ는
0건이었다. 1만 건에서는 추가 검증할 후보로 남겨 두며, 100만 건의 단축률과 실제 FCM의 재호출 결과는 미측정이다.
원본, 실행 전원 기록, 강제 종료 검증과 공통 구간 계산은 `build/reports/campaign-completion-10k.RZ1fzF/`에 있다.

현재 작업본에서도 워커 재시작, 커밋 실패, 선점 기한, 실시간·캠페인 워커 분리 등 집중 회귀 테스트
8개를 실행해 모두 통과했다. 첫 시도에서는 Docker가 Kafka와 MySQL에 연결할 로컬 포트를 할당한
결과를 Testcontainers가 시간 내에 읽지 못했다. 로컬 포트 연결을 확인하고 같은 테스트를 재실행했다.
11월 25일 실험 당시 앱 JAR에는 테스트용 5건 저장 구현이 포함되지 않았음을 확인했다.

## 2026-11-25 캠페인 성공 결과 커밋의 10만 건 반복 비교

1만 건 실험의 실행용 복사본에서 `src/` 전체를 복사하고 186개 파일의 해시가 일치함을 확인했다.
`WorkerStore`와 `JdbcNotificationStore`는 기존 선점 SQL을 쓰는 `40c3a51` 버전이다.
Gradle의 10만 건 실험 작업에서도 기존 시험용 커밋 단위를 선택할 수 있도록 연결했다.
캠페인 10만 명을 매회 새 MySQL·Kafka·Redis와 HTTP Mock에 준비한다. Outbox 레코드는 100명씩
구성하고 캠페인 워커 2개, 실시간 워커 3개, 요청 파티션 3개, 캠페인 한도 초당 200건을 사용한다.
Mock 응답 지연은 1ms다. 실시간 접수는 직전 응답 후 200ms가 지나면 다음 요청을 보낸다.
최대 5건 조건에서는 5건이 모이거나 첫 성공 후 100ms가 지나거나 레코드 처리가 끝나는 시점 중
가장 이른 때에 저장한다. 아래 명령의 커밋 단위를 1 → 5 → 5 → 1로 바꿔 차례로 실행한다.

```bash
caffeinate -i ./gradlew --offline --no-daemon --console=plain campaignDeliveryLoad \
  -PgroupedOutbox=true -PcampaignConsumers=2 -PtraceAdmission=commit \
  -PobserveChunkWait=true -PgroupedCampaignPartitions=3 -PgroupedCampaignSeed=1 \
  -PcampaignCompletionBatchSize=5
```

발송 시간은 캠페인 워커 기동 직전부터 측정 루프가 성공 결과 저장 10만 건을 관측할 때까지다. 대상 사전 저장과
마지막 정합성 대조 시간은 별도로 집계한다. p95는 네 회차 모두 캠페인을 발송 중이던 구간에서
시작하고 응답을 받은 실시간 요청을 골라 같은 요청의 접수 시간과 JDBC 커밋 시간으로 계산한다.

### 발송 시간과 공통 구간 p95

| 실행 순서 | 성공 결과 커밋 단위 | 10만 건 발송 | 성공 결과 커밋 | 실시간 접수 p95 | 실시간 JDBC 커밋 p95 | 공통 구간 표본 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1건 | 963.492초 | 100,000회 | 36.798ms | 15.017ms | 3,484 |
| 2 | 최대 5건 | 797.393초 | 20,381회 | 20.208ms | 12.444ms | 3,486 |
| 3 | 최대 5건 | 789.039초 | 20,366회 | 24.589ms | 12.321ms | 3,470 |
| 4 | 1건 | 981.831초 | 100,000회 | 37.108ms | 21.500ms | 3,390 |

최대 5건은 두 비교에서 발송 시간이 17.2%·19.6% 짧았다. 조건별 평균은 972.661초 → 793.216초로
179.445초(18.4%) 줄었고 캠페인의 성공 결과 커밋은 79.6% 줄었다. 표에 사용한 공통 789.039초에서
실시간 접수와 JDBC 커밋 p95는 최대 5건이 두 번 모두 낮았다. 첫 세 회차는 외부 전원으로 마쳤다.
마지막 1건 회차는 16시 42분 02초(한국 시간)에 배터리로 전환됐으며 전환 시점은 공통 구간 안이었다.
외부 전원으로 두 조건을 끝까지 측정한 첫 비교의 발송 시간 차이는 166.098초(17.2%)였다.

### 네 회차 모두 외부 전원이었던 첫 10분

전원 전환이 있기 전에 각 회차의 같은 600초를 잘라 p95를 다시 계산했다. 마지막 회차의
테스트 종료 시각에서 발송 시간을 빼면 가장 늦을 수 있는 발송 시작 시각을 구할 수 있다.
그 시각부터 전원 전환까지도 665.75초였으므로 첫 600초 전체가 외부 전원 구간 안에 들어간다.

| 실행 순서와 커밋 단위 | 실시간 접수 p95 | 같은 요청의 JDBC 커밋 p95 | 실시간 표본 | 10분 직전 캠페인 완료 수 (관측 시각) |
| --- | ---: | ---: | ---: | ---: |
| 1 · 1건 | 36.770ms | 15.480ms | 2,638 | 74,378건 (598.9초) |
| 2 · 최대 5건 | 37.245ms | 18.502ms | 2,606 | 80,680건 (598.5초) |
| 3 · 최대 5건 | 39.072ms | 20.980ms | 2,615 | 82,360건 (598.9초) |
| 4 · 1건 | 79.896ms | 44.287ms | 2,532 | 70,696건 (598.0초) |

최대 5건이 두 번 모두 약 10분 동안 더 많은 캠페인 요청을 완료했다. 실시간 접수와 JDBC 커밋 p95는
이 구간에서 첫 비교는 상승했고 역순 비교는 하락했다. 마지막 회차가 배터리로 전환되기 전에 이미
관측된 차이다. 캠페인 발송 단축은 앞선 1만 건 결과와 방향이 같고, 실시간 지연 개선 여부는
관측 구간과 회차에 따라 달랐다.

각 회차의 MySQL 8.4.8에서 `log_bin=1`, `sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`,
`innodb_flush_method=O_DIRECT`를 확인했다. Kafka의 캠페인 요청 1,000개는 매회 파티션별
347·338·315개였다. 부하 테스트 4개를 새로 실행해 모두 통과했다. 캠페인 400,000건과
실시간 15,743건(기준 요청 200건 포함)의 MySQL 완료·발송 이력·HTTP Mock 고유 수락과 Kafka 최종
커밋을 대조했다. 중복 수락·재시도·DLQ는 0건이었다. 이후 적용한 프로필과 단건 복귀 절차는 [대형 캠페인 실행 문서](S7_CAMPAIGN_BATCH.md#http-mock-수락-결과를-최대-5건씩-커밋하기)에 있다.
[회차별 수치, 공통 구간, 전원 기록과 원본 해시](experiments/s7-campaign-completion-commit-100k-2026-11-25.json)

로컬 원본 JSON, JUnit XML, 실행 로그, 집계 코드는 `build/reports/campaign-completion-100k.s6or624e/`에 보관했다.

### 배터리에서 단건 커밋 재측정

같은 소스와 설정으로 성공 결과를 1건씩 커밋하는 10만 건 회차를 추가했다. 한국 시간 17시 01분부터
17시 19분까지 전원 로그에는 배터리만 기록됐으며 잔량은 100%에서 92%가 됐다. 사전 저장은
109.673초, 캠페인 발송은 923.002초(15분 23.0초, 초당 108.34건)였다.

| 단건 커밋 회차 | 10만 건 발송 | 실시간 접수 p95 | 같은 요청의 JDBC 커밋 p95 | 공통 구간 표본 |
| --- | ---: | ---: | ---: | ---: |
| 충전 | 963.492초 | 36.798ms | 15.017ms | 3,484 |
| 충전 중 시작, 배터리로 전환 | 981.831초 | 37.108ms | 21.500ms | 3,390 |
| 전 구간 배터리 | 923.002초 | 21.550ms | 11.882ms | 3,525 |

다섯 회차의 공통 발송 구간은 기존과 같은 첫 789.039초였다. 배터리 단건 발송은 앞선 단건 두 회차보다
각각 40.489초, 58.829초 빨랐다. 이번 접수 p95는 기존 최대 5건의 두 회차(20.208ms, 24.589ms) 사이였고,
JDBC 커밋 p95는 두 회차(12.444ms, 12.321ms)보다 낮았다. 최대 5건 두 회차는 모두 충전 상태였다.
같은 전원에서 커밋 단위를 비교한 첫 두 회차의 발송 단축률은 17.2%이며, 이번 회차는 배터리에서의 단건 관측값이다.

새 부하 테스트 1개가 통과했다. 캠페인 100,000건과 실시간 4,187건(기준 요청 50건 포함)의 MySQL 완료와
HTTP Mock 고유 수락을 대조했고 Kafka의 최종 커밋 위치가 각 파티션의 끝에 도달했다. 중복 수락·재시도·DLQ는
0건이었다. 원본 JSON·JUnit XML·전원 로그는 위 로컬 원본 경로의 `battery-7xptiots/`에 있다.
[배터리 재측정 수치와 원본 해시](experiments/s7-campaign-completion-commit-100k-2026-11-25.json)

## 참고

- [Spring Kafka3.3.16 listener container](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/message-listener-container.html):
  RECORD ack와 syncCommits. handler 완료와 offset commit은 다른 경계다.
- [실제3.3.16 ConsumerFactory 소스](https://github.com/spring-projects/spring-kafka/blob/v3.3.16/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaConsumerFactory.java):
  consumer post processor. 로컬 동일 버전 sources JAR의 commitSync 호출 경로도 확인했다.
- [Spring6.2.19 JDBC transaction manager](https://github.com/spring-projects/spring-framework/blob/v6.2.19/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java):
  연결 획득/설정/commit/복원/반환 경계.
- [Spring6.2 Advised API](https://docs.spring.io/spring-framework/reference/6.2/core/aop-api/advised.html):
  기존 비고정 proxy의 advice 추가. 새 트랜잭션이나 다른 전파 속성을 만들지 않는다.
