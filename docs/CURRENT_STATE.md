# 현재 작업 진입점

기준일: 2026-12-07. 이 파일은 탐색용 요약이며 완료 근거는 연결된 원본에서 확인한다.

## 현재 구현과 다음 작업

- **로컬 MySQL 병행→Mock 단독 10만 건 역순 비교에서도 병행 시 후반 수락이 느렸다.** 뒤 3만 건은 단독 35.341초·병행 60.396초(+25.056초)였다. 정순의 +21.089초와 같은 방향이다. 병행 회차 후반에 H2 파일 동기화와 MySQL 로그 동기화·I/O 대기가 늘고 CPU 대기는 줄었다. 정상 두 회차의 HTTP·H2 영수증 204,800쌍이 일치했다. 다음은 같은 내구성 설정에서 H2 영수증을 전용 Docker 데이터 볼륨에 두고 컨테이너 쓰기 계층과 비교하는 실험이다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#직접-http-역순-비교에서-본-파일-동기화와-cpu-대기) · [구간별 측정 자료](experiments/s9-local-direct-mock-mysql-reverse-100k-2026-12-07.json)

- **로컬 Mock 직접 발송과 워커 MySQL 커밋을 함께 실행해 10만 건을 수락했다.** 단독 대비 마지막 수락은 102.785→151.289초, 뒤 3만 건은 32.621→53.710초(+64.6%)였다. 뒤 3만 건의 H2 동기화 평균은 0.657→2.231ms/회로 늘었다. 실제 선점·결과 커밋 각 2만 회와 예열 포함 영수증 102,400쌍을 대조했고 유실·중복은 0건이었다. 후속 역순 비교에서 구간별 파일 I/O·CPU 대기를 측정했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#직접-http-발송과-워커-mysql-커밋-동시-실행) · [측정 자료](experiments/s9-local-direct-mock-mysql-100k-2026-12-07.json)

- **워커 없이 로컬 HTTP Mock에 10만 건을 직접 보냈다.** 동시 호출 4개·Mock 768MiB·영수증 최대 5건/1ms에서 마지막 수락은 102.785초(972.9건/초)였다. 뒤 3만 건에서 H2 동기화는 회당 0.574→0.657ms, 영수증당 쓰기는 0.874→1.030ms로 늘었다. 예열을 포함한 HTTP 응답과 다시 연 H2 원장이 102,400쌍 일치했다. 직전 전체 경로는 155.793초·실시간 API p95 20.26ms였고, 10만 건 120초까지 35.793초 단축이 남았다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#워커-없는-로컬-http-mock-10만-건-직접-발송) · [측정 자료](experiments/s9-local-direct-mock-100k-2026-12-07.json)

- **같은 계측으로 영수증 단건→최대 5건 묶음 순서의 10만 건 발송을 마쳤다.** 마지막 수락은 285.563초와 155.793초, 실시간 API p95는 37.00ms와 20.26ms였다. 직전 역순을 포함해 네 회차 모두 뒤 3만 건의 영수증당 Mock 쓰기와 커밋당 MySQL 선점·결과 저장 시간이 앞 7만 건보다 길었다. 묶음은 이번에는 129.769초 빨랐고 직전에는 21.103초 느렸다. 이번 단건의 재시도 6건은 기존 영수증과 일치했다. 두 회차 모두 캠페인 누락·추가 수락은 0건이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#영수증-동기화-정순-재측정과-마지막-3만-건의-저장-지연) · [측정 자료](experiments/s9-local-campaign-receipt-sync-forward-timed-100k-2026-12-07.json)

- **영수증을 최대 5건씩 동기화한 뒤 단건으로 바꿔 각각 10만 건을 다시 보냈다.** 마지막 수락은 묶음 160.532초, 단건 139.430초였고 실시간 API p95는 14.29ms와 20.89ms였다. 묶음은 H2 쓰기 누적 27.950초를 절약했지만 그룹 수집 대기가 55.144초 늘었다. 뒤 3만 건에서 두 회차의 시간 차이 중 20.379초가 발생했고, 이 구간에 Mock 쓰기와 워커 MySQL 선점·결과 커밋이 함께 느려졌다. 두 회차 모두 고유 수락 100,000건, 누락·중복 수락 0건이었다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#영수증-동기화-역순-비교와-묶음-대기-및-워커-커밋) · [측정 자료](experiments/s9-local-campaign-receipt-sync-reverse-100k-2026-12-07.json)

- **로컬 10만 건에서 Mock 영수증을 단건과 최대 5건 묶음으로 동기화했다.** 마지막 수락은 135.935초와 135.809초, 발송 중 실시간 API p95는 19.38ms와 15.58ms였다. 두 기준(120초·50ms)을 함께 충족한 회차는 0/2회였다. 동기화 완료 전 202가 보류됐고 수락 직후 Mock을 강제 재시작한 뒤에도 기존 영수증 1/1건과 5/5건이 일치했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-10만-건의-단건-및-묶음-영수증-동기화) · [측정 자료](experiments/s9-local-campaign-receipt-sync-100k-2026-12-06.json)

- **Mock 영수증과 MySQL 로그의 파일 동기화가 캠페인 후반에 함께 느려졌다.** 로컬 10만 건의 첫 4만 건과 뒤 6만 건을 비교하면 H2 동기화는 평균 0.57→1.75ms, MySQL 바이너리 로그 동기화는 0.58→2.14ms였다. 마지막 수락은 201.923초, 실시간 API p95는 16.89ms였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-10만-건의-구간별-파일-동기화와-i/o-대기) · [구간별 I/O 측정 자료](experiments/s9-local-campaign-file-io-100k-2026-12-06.json)

- **Mock 768MiB·4파티션·4컨슈머에서 캠페인 10만 건을 다시 보내자 4만 건 이후부터 느려졌다.** 첫 4만 건은 초당 840건, 뒤 6만 건은 391건이었다. Mock의 직렬 영수증 쓰기가 건당 0.750→2.181ms로 늘었고 MySQL 결과 커밋도 회당 1.093→4.260ms로 길어졌다. 마지막 수락 201.196초, 실시간 API p95 18.70ms였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-10만-건의-구간별-영수증-쓰기와-워커-커밋) · [구간별 측정 자료](experiments/s9-local-campaign-receipt-commit-segments-100k-2026-12-06.json)

- **Mock 메모리를 768MiB로 늘린 로컬 10만 건 캠페인에서 두 목표를 1/2회 충족했다.** 384MiB 대조는 0/2회였다. 같은 768MiB에서도 마지막 수락이 117.232초와 193.631초로 갈렸고 실시간 API p95는 네 회차 모두 50ms 이내였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리-상한과-예약-캠페인-10만-건-수락-시간) · [측정 자료](experiments/s9-local-campaign-mock-memory-100k-2026-12-06.json)

- **타임아웃 주입 없이 로컬 10만 건을 다시 비교했다.** 단건의 마지막 수락은 167.224초, 실시간 API p95는 15.76ms였다. 최대 5건 묶음의 마지막 수락은 138.289초, 실시간 API p95는 13.67ms였다. 두 회차 모두 완주했고 두 기준을 함께 충족한 회차는 0/2회였다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#타임아웃-주입-없이-재측정한-예약-캠페인-10만-건) · [측정 자료](experiments/s9-local-campaign-precheck-repeat-100k-2026-12-05.json)

- **실시간 API 타임아웃 시점의 수락 건수와 마지막 시각을 보존한다.** 로컬 4파티션·4컨슈머에서 준비한 10만 건 중 실시간 API가 5초 뒤 타임아웃될 때까지 Mock이 수락한 캠페인 알림은 2,138건이었다. 마지막 수락은 `2026-12-04T17:51:26.041578462Z`였다. 발송 전 타임아웃은 0건과 `null`로 기록됐다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#실시간-api-타임아웃-시점의-캠페인-수락-기록) · [측정 자료](experiments/s9-local-campaign-timeout-checkpoint-2026-12-05.json)

- **예약 캠페인 10만 건의 허가 전 DB 확인을 역순으로 비교했다.** 역순 첫 회차인 묶음의 마지막 수락은 115.782초, 발송 중 실시간 API p95는 8.37ms였다. 같은 조건에서 재측정한 단건은 각각 252.264초와 28.20ms였다. 마지막 수락 120초와 실시간 API p95 50ms를 함께 충족한 회차는 완주한 역순 회차 중 1/2회, 정순을 포함하면 단건 0/2회, 묶음 1/2회였다. 단건 첫 시도는 실시간 API의 5초 타임아웃으로 중단됐다. 실시간 API 타임아웃 시점의 Mock 수락 기록도 후속 실험에서 검증했다. [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-10만-건의-허가-전-db-확인-역순-비교) · [역순 측정 자료](experiments/s9-local-campaign-precheck-reverse-100k-2026-12-05.json)

- **로컬 4파티션·4컨슈머에서 예약 캠페인 10만 건씩 비교했다.** 단건의 마지막 수락은 120.480초, 발송 중 실시간 API p95는 9.47ms였다. 최대 5건 묶음은 각각 129.598초와 11.00ms였다. 두 회차 모두 두 기준을 함께 충족하지 못했다. 허가 전 DB 커밋은 100,362회에서 20,278회로 79.8% 줄었다. 이후 같은 조건에서 역순으로 측정했다. [역순 비교](S9_SEPARATE_HOST_PREPARATION.md#예약-캠페인-10만-건의-허가-전-db-확인-역순-비교) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#허가-전-db-확인-방식별-예약-캠페인-10만-건) · [측정 결과](experiments/s9-local-campaign-precheck-100k-2026-12-05.json)

- **캠페인 워커의 Redis 허가 전 DB 확인을 최대 5건씩 묶어 비교했다.** 캠페인 2만 건씩 합산하면 허가 전 DB 커밋은 20,030회에서 4,037회로 79.8% 줄었다. 단건·묶음의 수락 속도는 각각 802.08·813.83건/초였다. 마지막 수락 12초 이내와 발송 중 실시간 API p95 50ms 이내를 함께 만족한 횟수는 단건 0/2회, 묶음 1/2회였다. 두 조건의 합산 처리량 차이는 +1.47%였고 순서를 바꾸자 마지막 수락 시간 차이의 방향도 바뀌었다. 묶음 확인은 선택 옵션으로 유지한다. 후속 실험에서 단건과 묶음을 10만 건씩 발송했다. [10만 건 비교](S9_SEPARATE_HOST_PREPARATION.md#허가-전-db-확인-방식별-예약-캠페인-10만-건) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#캠페인-워커의-redis-허가-전-db-상태-확인) · [검증 JSON](experiments/s9-local-campaign-precheck-10k-2026-12-05.json)

- **Mock 메모리의 100ms 주기 수집을 따로 비교했다.** 100ms 수집을 켠 회차가 인접한 비교에서 각각 0.947초와 0.842초 빨랐다. 같은 설정을 반복했을 때도 4.60~4.71초 차이가 나서 주기 수집 자체의 속도 효과를 확정하기는 어렵다. 1만 건 마지막 수락 12초 이내와 실시간 API p95 50ms 이내를 함께 통과한 회차는 경계만 0/2회, 주기 수집 추가 1/2회였다. 후속 실험에서 Redis 허가 전 DB 확인을 단건과 최대 5건으로 비교했다. [비교 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-워커의-redis-허가-전-db-상태-확인) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리의-100ms-주기-수집-비교) · [검증 JSON](experiments/s9-local-mock-memory-boundaries-10k-2026-12-05.json)

- **Mock 메모리 계측을 켰을 때와 껐을 때의 수락 시간을 비교했다.** 첫 비교에서는 계측을 켠 회차가 마지막 수락까지 1.816초(14.12%) 더 걸렸고, 순서를 뒤집은 비교에서도 1.894초(15.51%) 더 걸렸다. 두 조건을 각각 두 번 측정한 로컬 결과다. 1만 건 마지막 수락 12초 이내와 실시간 API p95 50ms 이내를 함께 충족한 횟수는 끔 0/2회, 켬 0/2회였다. 후속 실험에서 384MiB를 유지하고 100ms 주기 수집의 영향을 따로 비교했다. [주기 수집 결과](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리의-100ms-주기-수집-비교) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#384mib-고정-mock-메모리-계측-비교) · [검증 JSON](experiments/s9-local-mock-memory-toggle-10k-2026-12-04.json)

- **같은 4 vCPU에서 Mock 메모리 상한과 페이지 회수를 측정했다.** 상한 이벤트가 난 짧은 구간의 익명 메모리 중앙값은 256MiB 두 회차에서 239.7·249.1MiB였다. 같은 구간의 파일 캐시 중앙값은 11.4·0.3MiB였고 발송 종료 시 스왑은 107.1·81.5MiB였다. 384MiB 두 회차에서는 스왑이 전 표본에서 0이었고 직접 회수량도 159.8–179.8MiB로 줄었다. 마지막 256MiB 회차가 네 회차 중 가장 빨라 발송 시간에는 메모리 여유 외의 요인도 살펴볼 필요가 있다. 1만 건 두 회씩 합산한 수락 속도는 256MiB 451.54건/초, 384MiB 573.88건/초였다. 같은 조건에서 발송 중 실시간 API의 합산 p95는 각각 49.74ms와 25.91ms였다. 후속 실험에서 384MiB로 고정해 메모리 계측을 켜고 끈 회차를 비교했다. [계측 비교 결과](S9_SEPARATE_HOST_PREPARATION.md#384mib-고정-mock-메모리-계측-비교) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리-상한과-직접-페이지-회수) · [검증 JSON](experiments/s9-local-mock-memory-10k-2026-12-04.json)

- **Mock과 두 캠페인 워커의 CPU 대기를 각각 측정했다.** 분리 네 회차에서 CPU 대기 시간 비율은 Mock 3.19–4.34%, 워커 A 2.89–3.69%, 워커 B 2.94–3.59%였다. Mock 메모리 상한 이벤트는 256MiB에서 1,153 / 1,279회, 384MiB에서 684 / 663회였다. 기존·분리 256MiB·분리 384MiB의 두 회차 합산 속도는 각각 790.60, 838.81, 799.26건/초였다. 수락 ID 75,058쌍이 일치했다. 후속 실험에서 같은 발송 구간의 Mock 메모리 구성과 직접 페이지 회수를 측정했다. [메모리 실측](S9_SEPARATE_HOST_PREPARATION.md#mock-메모리-상한과-직접-페이지-회수) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#mock과-캠페인-워커의-cpu-대기-분리-계측) · [검증 JSON](experiments/s9-local-isolated-role-cpu-10k-2026-12-04.json)

- **같은 발송 경로에서도 Mock 처리 시간과 앱의 CPU 대기가 함께 달라졌다.** 로컬 4파티션·4컨슈머로 1만 건씩 4회 실행했다. 평균 HTTP 왕복이 가장 짧은 회차와 가장 긴 회차에서 Mock 서블릿 평균은 2.21ms와 5.64ms, 앱 CPU 대기 비율은 13.1%와 40.1%였다. MySQL CPU 한도에 의한 제한은 0회였다. 50,179개 고유 수락 ID가 일치했고, 재시도에 따른 기존 수락 ID 재응답은 2회였다. 4회차는 마지막 수락까지 11.766초, 849.94건/초, 실시간 API p95 10.36ms였다. 1만 건을 12초 안에 수락하고 실시간 API p95를 50ms 이하로 유지한 회차는 1/4회였다. 후속 실험에서 Mock과 워커 각각의 CPU 대기를 측정했다. [역할별 결과](S9_SEPARATE_HOST_PREPARATION.md#mock과-캠페인-워커의-cpu-대기-분리-계측) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#기존-발송-경로에서-mock-처리와-cpu-대기) · [검증 JSON](experiments/s9-local-campaign-http-cpu-10k-2026-12-04.json)

- **캠페인 성공 결과의 SQL은 건당 4회에서 3회로 줄었고, 기본값은 기존 방식으로 유지했다.** 로컬 1만 건을 기존→변경→변경→기존 순서로 보냈다. 두 회차씩 합산한 수락 속도는 기존 610.67건/초, 변경 587.02건/초였다. 실시간 API p95는 네 회차 모두 50ms 이내였고, 예열·실시간 포함 수락 ID 50,113쌍이 일치했다. 후속 실험에서 기존 방식의 Mock 내부 처리와 CPU 대기를 함께 측정했다. [계측 결과](S9_SEPARATE_HOST_PREPARATION.md#기존-발송-경로에서-mock-처리와-cpu-대기) [비교 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-성공-결과의-조건부-갱신-비교) · [검증 JSON](experiments/s9-local-guarded-campaign-result-update-10k-2026-12-04.json)

- **로컬 4파티션·4컨슈머에서 성공 결과를 저장하는 SQL을 종류별로 측정했다.** 1만 건에서 네 SQL이 각 1만 회 실행됐다. 알림 상태 갱신이 누적 1.007초(결과 저장 SQL의 32.56%), 시도 이력 갱신이 0.832초(26.91%)였다. 마지막 Mock 수락은 12.500초(800.03건/초), 발송 중 실시간 API p95는 12.19ms였다. 후속 실험에서 조건부 갱신의 소유권·롤백과 실제 처리량을 비교했다. [검증 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-성공-결과의-조건부-갱신-비교) [SQL별 시간과 검증 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-성공-결과를-저장하는-네-sql) · [검증 JSON](experiments/s9-local-campaign-result-sql-10k-2026-12-04.json)

- **로컬 4파티션·4컨슈머에서 캠페인 HTTP 호출은 평균 2.18개가 동시에 진행됐다.** 1만 건의 마지막 Mock 수락까지 16.955초(589.81건/초)가 걸렸고, 네 호출이 동시에 진행된 시간은 2.971초(17.52%)였다. 호출이 0개였던 1.875초 중 1.782초(95.05%)에 워커의 DB 트랜잭션이 겹쳤다. 허가 후 선점과 결과 저장의 실제 커밋은 각각 평균 2.05ms와 1.96ms였다. 실시간 API p95는 29.35ms였고 유실·중복 수락은 0건이었다. 후속 실험에서 성공 결과의 네 SQL을 개별 측정했다. [SQL별 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-성공-결과를-저장하는-네-sql) [동시 호출과 DB 구간](S9_SEPARATE_HOST_PREPARATION.md#캠페인-http-동시-호출과-워커-db-트랜잭션) · [검증 JSON](experiments/s9-local-campaign-http-concurrency-db-10k-2026-12-04.json)

- **파일 저장형 HTTP Mock은 동시 요청 4개로 1만 건을 6.020초에 수락했다.** 직접 호출은 1,661.08건/초, 앞선 4파티션·4컨슈머 전체 경로는 두 회차 합산 668.28건/초였다. 예열을 포함한 12,400건 모두 HTTP 응답의 수락 ID가 다시 연 H2 파일과 일치했다. 후속 실험에서 전체 경로의 동시 HTTP 호출 수와 워커 DB 처리 시간을 함께 측정했다. [동시 호출 계측](S9_SEPARATE_HOST_PREPARATION.md#캠페인-http-동시-호출과-워커-db-트랜잭션) [실험 조건과 결과](S9_SEPARATE_HOST_PREPARATION.md#파일-저장형-http-mock-직접-호출-1만-건) · [검증 JSON](experiments/s9-local-direct-mock-10k-2026-12-04.json)

- **로컬 예약 캠페인의 다음 실험 기준을 4파티션·4컨슈머로 정했다.** 1만 건씩 6→4, 4→6 순서로 비교했을 때 4파티션은 두 워커가 5,000건씩 처리했고 마지막 Mock 수락이 각각 1.05초, 1.80초 빨랐다. 두 회차의 합산 수락 속도는 4파티션 668.28건/초, 6파티션 610.24건/초였다. 네 회차 모두 발송 중 실시간 API p95가 50ms 이내였고 누락·중복 수락은 0건이었다. 100만 건 20분에 필요한 833.34건/초까지 4파티션 기준으로 24.7%가 더 필요하다. 후속 실험에서 파일 저장형 Mock의 직접 수락 속도를 측정했다. [직접 호출 결과](S9_SEPARATE_HOST_PREPARATION.md#파일-저장형-http-mock-직접-호출-1만-건) [순서별 비교](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-요청-파티션-수를-역순으로-비교) · [검증 JSON](experiments/s9-local-unforced-campaign-partitions-reverse-10k-2026-12-03.json)

- **로컬 4컨슈머에서 캠페인 요청 4·6파티션을 비교했다.** 6→4파티션에서 워커 JVM A/B의 완료량은 6,800/3,200건에서 5,000/5,000건으로 바뀌었다. 마지막 고유 Mock 수락은 18.425초에서 17.379초로 1.046초 빨라졌고, 발송 중 실시간 API p95는 19.13ms에서 25.11ms로 5.98ms 높아졌다. 두 회차 모두 본 캠페인 10,000건의 DB·Mock 수락 ID가 일치했고 재시도·DLQ는 0건이었다. 이어 4→6 역순 두 회차를 완료했다. [역순 결과](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-요청-파티션-수를-역순으로-비교) [실험 비교](S9_SEPARATE_HOST_PREPARATION.md#요청-4파티션과-6파티션의-워커별-완료량과-수락-시간) · [4파티션 수치](experiments/s9-local-unforced-campaign-four-partitions-10k-2026-12-03.json)

- **6파티션에서 지연을 주입하지 않고 다시 측정했다.** 캠페인 요청은 예열 24묶음과 본 발송 100묶음으로 124개였고 재시도·DLQ는 모두 0개였다. 캠페인 10,000건·예열 2,400건·실시간 138건 모두 MySQL과 Mock의 수락 ID가 일치했다. 마지막 고유 Mock 수락은 18.425초(542.74건/초), 발송 중 실시간 API p95는 19.13ms(88건)였다. 같은 조건의 4파티션 회차에서 워커별 완료량과 지연을 비교했다. [비교 결과](S9_SEPARATE_HOST_PREPARATION.md#요청-4파티션과-6파티션의-워커별-완료량과-수락-시간) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-6파티션의-캠페인-레코드-대조) · [검증 JSON](experiments/s9-local-unforced-campaign-retry-10k-2026-12-03.json)

- **Mock 수락 후 단일 응답 지연을 검증했다.** 로컬 4 vCPU·6파티션·컨슈머 4개에서 캠페인 10,000건 중 한 건의 첫 Mock 응답을 지연했다. 해당 알림은 DB 시도 2회, Kafka 재시도 레코드 1개, Mock 고유 수락 1건과 같은 수락 ID의 멱등 재응답 1회로 끝났다. 앞선 6파티션 실패 회차의 추가 레코드 3개의 원인은 미확정이다. 응답 지연을 주입하지 않은 후속 회차를 완료했다. [대조 결과](S9_SEPARATE_HOST_PREPARATION.md#지연-주입-없이-6파티션의-캠페인-레코드-대조) [실험 기록](S9_SEPARATE_HOST_PREPARATION.md#6파티션에서-수락-후-응답-지연-한-건의-재시도-대조) · [검증 JSON](experiments/s9-local-campaign-single-response-retry-2026-12-03.json)

- **균등 배정에서 요청 파티션 수를 비교했다.** 로컬 4 vCPU에서 캠페인 1만 건씩 6→4→4→6 요청 파티션으로 측정했다. DB·Mock·Kafka 대조를 통과한 회차는 6파티션 1/2회, 4파티션 2/2회였다. 4파티션 두 회차의 합산 처리량은 597.76건/초, 발송 중 실시간 API p95는 20.83ms였다. 6파티션은 한 회차가 Kafka 레코드 수 검증에서 멈춰 두 회차의 합산 처리량을 확정할 수 없었다. 후속 실험에서 수락 후 응답이 지연된 한 건의 재처리를 대조했다. [실험 결과](S9_SEPARATE_HOST_PREPARATION.md#6파티션에서-수락-후-응답-지연-한-건의-재시도-대조) [회차별 측정](S9_SEPARATE_HOST_PREPARATION.md#균등-배정에서-요청-파티션-6개와-4개-비교) · [검증 JSON](experiments/s9-local-warm-campaign-partitions-10k-2026-12-03.json)

- **예열 후 캠페인 묶음 배정 네 회차를 완료했다.** 로컬 4 vCPU에서 예열한 캠페인 워커 JVM 두 개·컨슈머 네 개로 기본 키 해시와 균등 배정을 비교했다. 워커별 마지막 Mock 수락 시각 차이는 평균 13.14초에서 8.97초로 바뀌었다. 합산 처리량은 420.68→483.25건/초, 발송 중 실시간 API p95는 22.42→25.82ms였다. 본 캠페인 40,000건, 예열 9,600건, 실시간 619건의 DB 성공과 고유 Mock 수락이 일치했다. 후속 실험에서 컨슈머별 예열을 맞추고 요청 파티션 6개와 4개를 비교했다. [실험 결과](S9_SEPARATE_HOST_PREPARATION.md#균등-배정에서-요청-파티션-6개와-4개-비교) [회차별 결과](S9_SEPARATE_HOST_PREPARATION.md#예열-후-6개-파티션에서-캠페인-묶음-배정-비교) · [검증 JSON](experiments/s9-local-warm-campaign-routing-10k-2026-12-03.json)

- **캠페인 워커 JVM 두 개를 예열한 뒤 HTTP 수락 시간을 측정했다.** 각 회차에서 컨슈머 4개가 별도 캠페인 2,400건을 먼저 처리했다. 본 실험 1만 건씩 두 회의 합산 수락 속도는 471.46건/초, 발송 중 실시간 API p95는 19.77ms였다. 캠페인 한 건당 평균 HTTP 연결 풀 획득은 0.016ms, Mock의 멱등 기록 INSERT는 0.214ms, CHECKPOINT SYNC는 0.761ms였다. 본 실험 20,000건, 예열 4,800건, 실시간 303건의 DB 성공과 고유 Mock 수락이 일치했다. 후속 실험에서 같은 예열 조건으로 두 배정 방식의 워커별 마지막 수락과 실시간 API를 비교했다. [실험 결과](S9_SEPARATE_HOST_PREPARATION.md#예열-후-6개-파티션에서-캠페인-묶음-배정-비교) [회차별 측정](S9_SEPARATE_HOST_PREPARATION.md#예열한-두-워커에서-http-연결과-mock-수락-시간) · [검증 JSON](experiments/s9-local-warm-worker-http-timing-10k-2026-12-03.json)

- **로컬 4 vCPU·6파티션에서 두 캠페인 워커 프로세스의 컨슈머를 총 4개와 6개로 비교했다.** 캠페인 한도는 1,000건/초였다. 각 조건에서 1만 건을 두 번씩 보내 합산한 수락 속도는 234.25→249.26건/초(+6.41%), 발송 중 실시간 API p95는 56.59→75.88ms였다. 두 프로세스의 실제 완료 건수는 컨슈머 4개에서 7,400건/2,600건, 6개에서 5,300건/4,700건이었다. 캠페인 40,000건과 실시간 885건 모두 고유 Mock 수락과 DB 성공이 일치했다. 후속 실험에서 두 워커를 예열하고 HTTP 연결 풀과 Mock의 수락 구간을 실측했다. [진단 결과](S9_SEPARATE_HOST_PREPARATION.md#예열한-두-워커에서-http-연결과-mock-수락-시간) [회차별 측정](S9_SEPARATE_HOST_PREPARATION.md#로컬-6파티션에서-두-워커-프로세스의-컨슈머-4개와-6개-비교) · [검증 JSON](experiments/s9-local-six-partition-two-worker-processes-10k-2026-12-03.json)

- **로컬 4 vCPU·캠페인 워커 4개에서 허가 한도 400과 1,000건/초를 비교했다.** 1만 건씩 네 회차의 합산 처리량은 320.68→565.45건/초(+76.33%), 발송 중 실시간 API p95는 20.40→18.58ms였다. 조건별 2만 건의 캠페인 허가 거절은 920→0회, 워커 일시정지는 319→0회였다. 캠페인 40,000건과 실시간 664건의 DB 완료·고유 Mock 수락이 일치했다. 후속 실험에서 두 워커 프로세스의 실제 파티션 배정과 처리량을 측정했다. [비교 결과](S9_SEPARATE_HOST_PREPARATION.md#로컬-6파티션에서-두-워커-프로세스의-컨슈머-4개와-6개-비교) [회차별 결과](S9_SEPARATE_HOST_PREPARATION.md#로컬-4-vcpu에서-캠페인-허가-한도-400건과-1000건-비교) · [검증 JSON](experiments/s9-local-four-cpu-campaign-quota-400-1000-10k-2026-12-03.json)

- Java 21 / Spring Boot 3.5.16 / Gradle 기반 단일 저장소다. 기본 비동기 흐름은 요청과 Outbox 저장 후 HTTP 202, Kafka 발행, Worker의 공급자 호출과 결과 저장이다.
- S1~S8 및 S9의 로컬 다중 프로세스 검증은 [계획](../PLAN.md)에 기록돼 있다. 공급자 수락과 단말 도착을 구분한다.
- 2026-11-17 서울 EC2 한 대에서 합성 알림 20건과 후속 100건의 정상 경로를 검증했다. 후속 실행은 31.373초에 접수·DB 완료·Mock 수락 각 100건, Kafka 미처리·재시도·DLQ 0건이었다. 앱·Mock·Compose 서비스는 종료했고 EC2와 데이터 볼륨은 보존했다. [조건과 실험 결과](S9_SEPARATE_HOST_PREPARATION.md)
- 같은 날 Mac과 서울 EC2 사이의 SSH 터널 단절·재연결을 검증했다. 재연결 후 기존 접수 7건은 같은 알림 ID를 반환했고, 단절 중 도달하지 못한 3건은 한 번씩 접수됐다. 10건 모두 DB 완료·Mock 수락이 일치했고 관측한 유실·중복 수락·Kafka 미처리는 0건이었다. [재연결 실험 결과](S9_SEPARATE_HOST_PREPARATION.md#ssh-터널-단절과-재연결-검증)
- 서울 EC2 앱 JVM을 강제 종료하고 재시작하는 두 상황을 검증했다. 미발행 Outbox 5건은 유실·중복 수락 없이 복구됐다. 이미 Kafka에 발행된 3건도 모두 복구됐고, Mock 수락 직후 DB 결과 저장 전에 종료된 1건은 복구 과정에서 Mock이 한 번 더 수락했다. [강제 종료 실험 결과](S9_SEPARATE_HOST_PREPARATION.md#앱-프로세스-강제-종료와-재시작-검증)
- 같은 서울 EC2를 중지·시작한 뒤 미발행 Outbox 4건과 Kafka에 발행된 미커밋 4건을 복구했다. 재부팅 직후 앱을 켜기 전 두 그룹의 상태가 그대로였고, 최종 DB 완료·Mock 수락 각 8건, 관측한 유실·중복 수락·Kafka 미처리 0건이었다. [인스턴스 중지·시작 실험](S9_SEPARATE_HOST_PREPARATION.md#ec2-인스턴스-중지와-시작-검증)
- 서울 EC2 두 대가 같은 MySQL·Kafka를 사용한 상태에서 앱 전용 호스트 B를 중지했다. A가 Kafka 파티션 0·1을 인계받아 미처리 6건을 완료했고, B가 중지된 상태에서 신규 3건도 처리했다. 관측한 유실·HTTP Mock 중복 수락·Kafka 미처리는 0건이었다. [두 EC2의 인계 실험](S9_SEPARATE_HOST_PREPARATION.md#두-ec2-앱-호스트의-처리-인계-검증)
- 같은 서울 EC2 구성에서 공유 MySQL과 Kafka를 각각 중단·복구했다. MySQL만 복구했을 때는 두 Worker가 멈춘 상태였고, 앱 재시작 후 미처리 7건을 복구했다. Kafka를 중단한 동안 접수한 8건은 Outbox에 저장됐고 Kafka 복구만으로 처리됐다. 관측한 유실·HTTP Mock 중복 수락·최종 Kafka 미처리는 0건이었다. [공유 인프라 장애 실험](S9_SEPARATE_HOST_PREPARATION.md#공유-mysql과-kafka-중단-및-복구-검증)
- MySQL 연결 장애로 발송 작업 선점에 실패한 경우 Worker가 오프셋을 보존하고 DB 응답을 확인한 뒤 자동 재개하도록 보완했다. 로컬에서는 미처리 7건, 서울 EC2 두 대에서는 미처리 5건이 앱 재시작 없이 복구됐다. 서울 실험의 합성 요청 10건에서 DB 성공 시도는 알림당 1회였고 유실·HTTP Mock 중복 수락·Kafka 미처리는 각각 0건이었다. 임시 SSH 허용 주소는 실험 후 이전 규칙으로 되돌렸다. [MySQL 자동 재개 검증](S9_SEPARATE_HOST_PREPARATION.md#mysql-복구-후-worker-자동-재개)
- HTTP Mock 수락 뒤 DB 결과 저장 전의 MySQL 장애를 로컬과 서울 EC2에서 재현했다. 서울 EC2에서는 MySQL만 복구했을 때 Worker가 정지 상태였고, 선점 기한 만료 뒤 앱을 재시작하자 3건 모두 완료됐다. Mock 수락 4회 중 1회는 중복이었다. 해당 DB 시도 이력은 `UNKNOWN → PROVIDER_ACCEPTED`였다. 임시 SSH 허용 주소는 원래 규칙으로 복원했다. [수락 후 MySQL 장애 실험](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2의-수락-후-mysql-장애)
- HTTP 공급자 어댑터가 알림 UUID를 멱등성 키로 보내고, 같은 Mock 프로세스가 최초 수락 ID를 반환하도록 보완했다. 서울 EC2에서 수락 직후 MySQL 장애를 다시 재현했다. 앱 재시작 후 알림 3건이 완료됐고, HTTP 요청 4회 중 최초 수락 3회와 기존 결과 재응답 1회를 확인했다. 유실·중복 수락·Kafka 미처리는 각각 0건이었다. SSH 규칙은 기존 주소로 복원했다. [멱등성 적용 후 서울 EC2 실험](S9_SEPARATE_HOST_PREPARATION.md#http-mock-멱등성-적용-후-서울-ec2-재검증)
- HTTP Mock의 멱등성 키와 최초 수락 ID를 로컬 H2 파일에 저장하도록 보완했다. 서울 EC2에서 MySQL이 응답하지 않는 동안 Mock을 강제 종료했고, 새 Mock 프로세스가 같은 파일에서 수락 기록 1건을 복구했다. Worker 재시작 후 합성 알림 3건이 완료됐고 HTTP 요청 4회 중 기존 결과 재응답은 1회였다. 중복 수락·유실·Kafka 미처리는 0건이었고 SSH 규칙을 원복했다. [서울 EC2의 Mock 재시작 실험](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2에서-mock-재시작-검증)
- 2026-11-19에 Mock 수락 직후 MySQL 응답을 중단하고 서울 EC2를 중지·시작했다. 같은 EBS의 H2에 남은 최초 수락 ID가 Worker 재처리 후 MySQL에 저장된 공급자 ID와 일치했다. 합성 알림 3건 완료, Mock 최초 수락 3회·기존 결과 재응답 1회, 유실·중복 수락·Kafka 미처리 각각 0건이었다. 실험 서비스를 종료하고 SSH 규칙을 원복했다. [EC2 중지·시작 검증 결과](S9_SEPARATE_HOST_PREPARATION.md#ec2-중지시작-후-ebs-수락-기록-검증)
- Worker 자동 재개와 HTTP Mock 멱등성 변경을 포함한 로컬 전체 빌드에서 테스트 403개를 새로 실행해 모두 통과했다. [전체 회귀 검증 기록](PROGRESS.md#2026-11-19-정합성-변경-전체-회귀-검증)
- 전용 Firebase 프로젝트와 Android API 34 Google APIs 에뮬레이터를 연결했다. 콘솔 단건 검증에 이어 Notification-Lab Worker가 FCM HTTP v1로 실제 발송 1건을 수락받았다. 앱의 `smokeId`는 Worker의 알림 ID와 같고, 수신과 Kafka 요청 커밋은 각각 1회였다. 실험용 키와 발송 권한은 회수했다. [Worker 단건 결과](FCM_DEVICE_SMOKE.md#notification-lab-worker에서-fcm-http-v1로-보내기)
- 마감에 여유 있는 대형 캠페인에 `campaign-flexible` 프로필을 선택하면 초기 Outbox를 최대 100명씩 저장하고 캠페인 워커 2개를 사용한다. 로컬 멱등 HTTP Mock이 수락한 묶음 내 성공 결과는 최대 5건씩 커밋한다. 실시간 워커는 3개이며 실시간 알림과 개별 재시도는 단건 커밋을 사용한다. [실행과 단건 복귀 절차](S7_CAMPAIGN_BATCH.md#마감에-여유-있는-대형-캠페인)
- 예약 캠페인은 생성 시 `scheduledAt`을 지정하고 기존 시작 요청과 Batch 명령으로 대상을 미리 저장한다. 전체 대상의 체크포인트가 커밋되어 `preparedAt`이 기록되고 예약 시각이 도래하면 실행 중인 Relay가 발송을 시작한다. [예약 생성·준비·발송 절차](S7_CAMPAIGN_BATCH.md#예약-전에-대상을-준비하고-예약-시각에-발송하기)
- 캠페인 Relay에서 `app.async.relay.campaign-chunk-round-robin=true`로 묶음 균등 배정을 켤 수 있다. 사전 구성한 요청 토픽에서 캠페인 워커 4개를 함께 사용할 수 있다. 관련 Gradle 103개와 Kafka·MySQL·HTTP Mock 로컬 예약 캠페인 1,000건 1개를 새로 통과했다. [옵션 사용법](S7_CAMPAIGN_BATCH.md#캠페인-요청-묶음을-kafka-파티션에-균등-배정하기)
- 균등 배정 옵션을 켠 서울 EC2 4파티션·4워커에서 합성 캠페인 10만 건을 검증했다. 평균 Mock 수락은 133.14건/초, 실시간 API p95는 34.52ms였다. 95% 수락은 예약 후 716.419초, 마지막 수락은 751.098초였다. 파티션마다 25,000건이 수락됐고, DB 완료와 Kafka 최종 오프셋이 일치했다. 유실·중복 수락·재시도·DLQ는 0건이었다. 임시 SSH 서비스와 규칙을 원복했고 EC2 두 대가 중지됐다. [서울 10만 건 결과](S9_SEPARATE_HOST_PREPARATION.md#캠페인-묶음-균등-배정-구현과-서울-10만-건-검증)
- 같은 서울 EC2에서 빌드·합성 키·4파티션·4워커·최대 5건 커밋을 고정하고 기본 배정 10만 건을 검증했다. 평균 Mock 수락 133.46건/초, 실시간 API p95 31.42ms, 마지막 수락 749.273초였다. 균등 배정은 마지막 파티션만 남은 구간을 5.635초에서 0.528초로 줄였고, 전체 발송 시간 차이는 1.825초였다. 두 방식 모두 실험 목표와 정합성 검증을 통과했다. 두 회차의 공통 빌드에 별도 Worker 선점 SQL 변경도 포함됐다. 기본 해시를 기본 설정으로 둔다. 임시 SSH 규칙 및 서비스를 원복했고 EC2 두 대가 중지됐다. [10만 건 대조](S9_SEPARATE_HOST_PREPARATION.md#서울-ec2-같은-10만-건에서-기본-배정과-균등-배정-대조)

## 작업별로 읽을 자료

| 작업 | 진입점 |
| --- | --- |
| 계획·진행·과거 실행 증거 | [PLAN](../PLAN.md), [PROGRESS](PROGRESS.md)의 최신 또는 해당 날짜 절 |
| 코드 구조·학습 | [README](../README.md), [클래스 안내](CLASS_GUIDE.md) |
| 장애·정합성·성능 변경 | `notification-reliability`와 변경 경로의 실제 코드·테스트, [설계 판단](S9_DECISIONS.md) |
| 브랜치·커밋·PR | [CONTRIBUTING](../CONTRIBUTING.md) |

## 검증

- 기본: `./gradlew --no-daemon --console=plain test`. Java 21과 Docker가 필요하며 실제 MySQL/Kafka Testcontainers가 포함된다.
- CI와 같은 빌드: `./gradlew --no-daemon --console=plain build`.
- 부하·정합성 실험은 `build.gradle`의 별도 task와 해당 실험 문서를 확인한다. 기본 `test`가 모든 실험을 포함하지 않는다.
- Codex Actions는 [.codex/environments/environment.toml](../.codex/environments/environment.toml)에 있다. 자동 setup은 비워 두고 검증은 필요한 Action으로 실행한다.
- `UP-TO-DATE`와 새 테스트 실행을 구분한다. 과거 398개 통과를 새 실행 결과로 재사용하지 않는다.

진행 상태가 바뀌면 이 요약과 해당 단계/실험 근거를 함께 갱신한다. 원시 로그와 민감한 접속정보는 이 파일에 넣지 않는다.
