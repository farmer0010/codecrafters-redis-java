# 날짜별 학습 기록

CodeCrafters "Build Your Own Redis" 스테이지를 진행하며 날짜별로 다룬 내용을 정리한다.
스테이지별 상세 기록(막힌 곳, 확인한 근거, 아직 확인 안 한 것)은 Notion에 따로 남겨 두었다.

| 날짜 | 범위 | 스테이지 |
| --- | --- | --- |
| 2026-11-06 | 기본: TCP 서버 | 포트 열기, PING, 여러 PING, 동시 클라이언트 |
| 2026-11-09 | 기본: RESP, 키-값 | ECHO, SET/GET, 만료(PX) |
| 2026-11-10 | Lists | RPUSH, LRANGE(양수/음수 인덱스) |
| 2026-11-11 | Lists | LPUSH, LLEN, LPOP, BLPOP(블로킹/타임아웃) |
| 2026-11-12 | Streams | TYPE, XADD, 엔트리 ID 검증, ID 자동 생성 |
| 2026-11-13 | Streams | XRANGE, `-` / `+` |
| 2026-11-20 | Streams | XREAD(단일/여러 스트림, BLOCK, `$`) |
| 2026-11-21 | Transactions | INCR, MULTI, EXEC, DISCARD |
| 2026-11-24 | Optimistic Locking, Replication | WATCH, UNWATCH, `--port`, INFO |
| 2026-11-25 | Replication | 핸드셰이크, RDB 전송, 명령 전달, ACK, WAIT |
| 2026-11-26 | RDB, AOF Persistence | CONFIG GET, KEYS, RDB 파싱, AOF 기록/replay |
| 2026-11-27 | Pub/Sub | SUBSCRIBE, PUBLISH, UNSUBSCRIBE |
| 2026-11-30 | Sorted Sets, Bitmaps | ZADD, ZRANK, ZRANGE, ZSCORE, ZREM, SETBIT, BITCOUNT, BITOP |
| 2026-12-01 | Geospatial, Authentication | GEOADD, GEOPOS, GEODIST, GEOSEARCH, ACL WHOAMI/GETUSER/SETUSER |
| 2026-12-03 | Authentication | AUTH, NOAUTH |

---

## 2026-11-06 — TCP 서버 기초

- `ServerSocket`이 포트를 bind/listen 하고, `accept()`는 OS가 관리하는 접속 대기열(backlog)에서 이미 도착한 연결 하나를 꺼내 온다. `accept()`가 돌려주는 `Socket`은 새 포트를 차지하지 않는다.
- 아무도 listen 하지 않으면 `Connection refused`, 이미 포트를 쓰는 프로세스가 있으면 `Address already in use`로 서로 다른 상황이다.
- `setReuseAddress(true)`는 TIME_WAIT가 남아 있어도 바로 다시 bind 하게 해 주는 옵션이다.
- TCP는 메시지 경계가 없는 바이트 스트림이다. `read` 한 번이 명령 하나라는 보장이 없어서 구분자나 길이 기준으로 읽는 파서가 필요하다.
- `read`는 데이터가 올 때까지 블로킹되고, 클라이언트가 연결을 닫으면 `-1`을 돌려준다.
- 동시 클라이언트: `main`은 `accept()`만 반복하고 연결 처리는 새 스레드에 넘긴다. 스레드 방식은 구조 변경이 적지만 연결 수만큼 스택 메모리와 컨텍스트 스위칭 비용이 든다(epoll 이벤트 루프와의 트레이드오프).

## 2026-11-09 — RESP 파싱, SET/GET, 만료

- RESP 배열은 `*N`(요소 개수) → `$N`(다음 문자열의 바이트 수) → 내용 순서다. 길이는 글자 수가 아니라 바이트 수라서 `"가"`는 `$3`이다. `length()` 대신 `getBytes(UTF_8).length`를 쓴다.
- 헤더 줄은 `\r\n`까지 읽고, 내용물은 바이너리일 수 있으므로 정해진 바이트 수만큼 읽는다.
- 저장소는 모든 연결 스레드가 공유해야 하므로 `static`으로 둔다. 동시 접근은 `ConcurrentHashMap`으로 처리한다(`synchronized` 하나로 잠그면 GET끼리도 줄을 선다).
- 데이터 레이스(값 유실)와 데드락(락 대기로 멈춤)은 다른 문제다. 단일 연산은 안전해도 "읽고 → 판단하고 → 쓰기"는 사이에 다른 스레드가 끼어들 수 있다(check-then-act).
- 만료: TTL을 그대로 저장하지 않고 "현재 시각 + TTL"인 만료 시각을 `long`으로 저장한다. 값과 만료 시각은 `Entry` 하나로 묶었다.
- 만료 삭제 방식은 passive(접근 시 확인 후 삭제)와 active(주기적 삭제)가 있다. GET에서 만료 키를 지울 때는 `remove(key, value)`처럼 조건부 삭제로 새로 SET된 값을 지우지 않게 한다.
- 같은 날 정리한 CS 개념: 프로세스와 스레드, 블로킹 I/O, 파일 디스크립터, 모니터 락과 낙관적/비관적 방식, 문자열과 바이트.

## 2026-11-10 — Lists (RPUSH, LRANGE)

- 저장소 값 타입을 `Object`로 넓혀 문자열과 리스트를 한 맵에 담고, 꺼낼 때 `instanceof`로 구분한다. 타입이 맞지 않으면 `WRONGTYPE` 에러를 준다.
- RESP 정수는 `:숫자\r\n`이다. RPUSH 응답은 넣은 개수가 아니라 넣은 뒤의 전체 길이다.
- `ConcurrentHashMap`이 보장하는 것은 맵 연산까지이고, 안에 든 `ArrayList.add`는 스레드 안전하지 않다.
- LRANGE: stop은 포함, `subList`의 to는 미포함이라 `stop + 1`로 맞추고 `Math.min`으로 길이를 넘지 않게 자른다. 음수 인덱스는 `size + index`로 바꾸고, 범위를 벗어난 start는 0으로 맞춘다.

## 2026-11-11 — Lists (LPUSH, LLEN, LPOP, BLPOP)

- LPUSH는 요소를 하나씩 맨 앞에 넣어서 `LPUSH k a b c`는 `[c, b, a]`가 된다(`add(0, e)`).
- 빈 배열 `*0\r\n`과 정수 0 `:0\r\n`은 다르다. LLEN 같은 읽기 명령은 없는 키에 빈 리스트를 만들지 않는다.
- LPOP은 개수 인자가 없으면 bulk string, 있으면 꺼낸 요소가 하나여도 배열로 응답한다. 반복 횟수는 꺼낼 때마다 줄어드는 `size()`가 아니라 미리 구한 값으로 정한다.
- BLPOP: 바쁜 대기(while 확인) 대신 스레드를 재우고 RPUSH/LPUSH 쪽에서 깨운다. 키별 대기열은 `computeIfAbsent`로 원자적으로 만들고, 손님마다 `BlockingQueue`를 하나씩 둔다.
- 타임아웃: 소수 초를 ms로 환산해 `poll(timeout, unit)`을 쓰고, 0이면 `take()`로 무한 대기한다. 시간 초과로 떠난 대기자가 큐에 남으면 원소가 사라지므로 큐에서 제거한다.

## 2026-11-12 — Streams (TYPE, XADD, ID)

- TYPE은 `+string`, `+none`처럼 simple string으로 응답한다. `null` 확인을 먼저 해야 NPE를 피할 수 있다.
- 스트림 엔트리는 ID와 필드 쌍 묶음이다. 필드 순서를 지키기 위해 `LinkedHashMap`을 쓰고, 리스트와 구분하기 위해 장부를 `RedisStream`으로 감쌌다(제네릭은 `instanceof`로 구분할 수 없다).
- ID 검증: 새 ID는 마지막 엔트리 ID보다 커야 하고 `0-0`보다 커야 한다. ms 부분은 int 범위를 넘으므로 `long`으로 파싱한다. 에러 응답 뒤에는 흐름을 끊어야 한다.
- 자동 생성: `ms-*`는 마지막 ms와 같으면 seq + 1, 아니면 0이다(ms가 0이면 1부터). `*`만 오면 ms에 `System.currentTimeMillis()`를 넣고 같은 규칙을 탄다.

## 2026-11-13 — Streams (XRANGE)

- 응답은 엔트리마다 `[ID, [필드, 값, ...]]` 중첩 배열이다. 각 `*N`이 무엇의 개수인지 구분해야 한다.
- ID는 문자열로 비교하면 `"10-0" < "9-0"`이 되므로 숫자로 나눠 비교한다.
- seq를 생략한 end는 가능한 최대 seq로 본다. `-`는 처음부터, `+`는 끝까지를 뜻한다.

## 2026-11-20 — Streams (XREAD)

- XREAD는 주어진 ID보다 큰(초과) 엔트리만 돌려준다. 맨 위 배열은 스트림 개수, 그 아래는 `[키, 엔트리 배열]`이다.
- 여러 스트림: 키 개수 = ID 개수라서 인자 수로 계산할 수 있다. 키가 없으면 건너뛰지 않고 빈 결과로 처리해 배열 개수를 맞춘다.
- BLOCK: 응답을 먼저 쓰면 되돌릴 수 없으므로 결과를 모은 뒤 쓴다. XADD는 대기자에게 신호만 보내고 깨어난 쪽이 다시 읽는다.
- `BLOCK 0`은 `take()`로 무한 대기한다. "없음 확인 → 대기 등록" 사이에 XADD가 끼어드는 타이밍 문제를 실제로 겪었고, "확인 → 등록 → 다시 확인"으로 막았다.
- `$`는 첫 조회 전에 한 번만 현재 마지막 ID로 바꾼다.

## 2026-11-21 — Transactions

- INCR: 값은 문자열로 저장되어 있으므로 파싱 후 다시 문자열로 넣는다. 없는 키는 0에서 시작하고, 숫자가 아니면 에러를 주고 값은 그대로 둔다. 동시 INCR은 lost update가 생길 수 있다.
- MULTI 상태는 연결마다 따로 가져야 하므로 `static`이 아니라 연결 처리 메서드의 지역 변수로 둔다.
- MULTI 중에는 EXEC/DISCARD를 제외한 명령을 큐에 쌓고 `+QUEUED`로 응답한다.
- EXEC에서 각 명령의 응답을 `ByteArrayOutputStream`에 모아 배열로 내보내기 위해, 명령 처리를 `execute` 메서드로 분리했다(연결 상태 관리 vs 명령 하나 처리).
- 트랜잭션 안에서 실패한 명령은 그 명령만 에러가 되고 나머지는 실행된다(롤백 없음).

## 2026-11-24 — Optimistic Locking, Replication 시작

- 공유 저장소를 다루는 명령은 `execute`에, 연결별 상태를 다루는 명령(MULTI/EXEC/DISCARD/WATCH)은 연결 루프에 둔다.
- WATCH 제출 중 예전 BLPOP 스테이지가 경쟁 상태로 실패했다. "리스트 비었는지 확인"과 "대기열 등록" 사이에 RPUSH가 끼어든 것이 원인이라 BLPOP과 RPUSH를 같은 락으로 묶었다. 락을 쥔 채 `take()`로 자면 교착 상태가 되므로 대기는 락 밖에서 한다.
- 키 변경 추적은 키마다 버전을 두고 쓰기(SET/INCR) 때 올린다. WATCH 시점의 버전을 저장해 두고 EXEC 때 비교한다(`merge`로 원자적 증가). JPA `@Version`과 같은 방식이다.
- MULTI 안의 WATCH는 거절하고, EXEC/DISCARD/UNWATCH 후에는 감시 목록을 비운다.
- Replication: `--port`, `--replicaof` 인자 처리, INFO replication 응답(role, master_replid, master_repl_offset).

## 2026-11-25 — Replication

- 핸드셰이크(레플리카 → 마스터): PING → REPLCONF listening-port → REPLCONF capa psync2 → PSYNC ? -1. 각 단계에서 응답을 읽고 다음을 보낸다.
- 마스터는 `+FULLRESYNC <replid> 0` 뒤에 빈 RDB를 `$<len>\r\n<바이너리>`로 보낸다(끝에 `\r\n` 없음). 바이너리는 문자열로 합치지 않고 따로 쓴다.
- 쓰기 명령 전달은 핸드셰이크에 쓴 연결을 재사용한다. 레플리카 쪽은 같은 입력 스트림 하나로 RDB와 이후 명령을 계속 읽는다.
- ACK: 레플리카는 처리한 명령 바이트 수를 offset으로 세고, `REPLCONF GETACK *`에 `REPLCONF ACK <offset>`으로 답한다(GETACK 자신의 바이트는 답한 뒤에 더한다).
- WAIT: 마스터가 GETACK을 보내고 목표 offset 이상 ACK한 레플리카 수를 타임아웃 안에서 센다.

## 2026-11-26 — RDB, AOF Persistence

- RDB는 특정 시점의 스냅샷, AOF는 명령을 덧붙이는 기록이다. 복원 속도와 유실 범위가 선택 기준이다.
- RDB 파싱: 헤더 `REDIS0011`, 메타데이터(`FA`), DB 선택(`FE`), 해시 테이블 크기(`FB`), 키-값, 끝(`FF`)과 체크섬. 길이 인코딩은 첫 바이트 상위 2비트로 종류를 나눈다.
- 자바 `byte`는 부호가 있어서 `0xC0 >> 6`이 -1이 된다. `read()`의 0~255 int나 `& 0xFF`로 다룬다.
- 만료는 `FC`(ms, 8바이트)와 `FD`(초, 4바이트) 두 형식이며 리틀엔디언이다. `<< 32` 이상 시프트 전에는 `long`으로 바꾼다.
- AOF: `appendonly`, `appenddirname`, `appendfilename`, `appendfsync` 설정, 디렉터리와 manifest 생성, 쓰기 명령만 기록, 기동 시 replay. manifest는 RESP가 아니라서 줄 끝이 `\n`이다.
- `write()`는 OS 페이지 캐시까지이고 디스크 보장은 fsync 시점이다(appendfsync가 그 주기).

## 2026-11-27 — Pub/Sub

- SUBSCRIBE 후 연결은 구독 모드가 되어 일부 명령만 허용된다. 서버가 아무 때나 메시지를 밀어 보내므로 일반 응답과 섞이지 않게 하기 위해서다.
- 구독 모드 여부는 별도 boolean 대신 구독 채널 집합이 비었는지로 판단한다.
- PUBLISH는 채널 구독자에게 `["message", 채널, 내용]`을 보내고 받은 구독자 수로 응답한다. 같은 출력 스트림에 여러 스레드가 쓰므로 동기화한다.
- 끊긴 구독자의 출력 스트림이 남으면 계속 실패하고 GC도 되지 않으므로 IOException 시 제거한다.

## 2026-11-30 — Sorted Sets, Bitmaps

- Sorted Set은 이름 조회(해시맵)와 순서 조회(정렬 구조)가 모두 필요해서 `HashMap` + `TreeSet` 두 장부를 같이 둔다. Redis는 해시 + 스킵리스트를 쓴다.
- `TreeSet`은 비교자 기준으로 원소를 찾으므로 삭제할 때 내용이 같은 견본 객체를 넘긴다. 점수가 같으면 멤버 이름으로 정렬한다.
- ZRANGE는 LRANGE처럼 인덱스 기준, XRANGE는 ID 값 기준이다. 점수는 RESP2에 실수 타입이 없어 bulk string으로 보낸다.
- Bitmap은 예/아니오를 대량으로 싸게 저장하는 용도다. 비트 offset → 바이트 번호(`offset / 8`)와 바이트 안 위치(`offset % 8`, 왼쪽부터)로 나눠 마스크 연산한다.
- SETBIT은 필요한 만큼 바이트 배열을 늘린다. STRLEN은 바이트 수다. BITCOUNT의 범위는 바이트 단위다.
- BITOP은 결과를 dest 키에 저장하고 길이를 응답한다. 길이가 다른 키는 짧은 쪽을 0으로 채운다.

## 2026-12-01 — Geospatial, Authentication 시작

- 위치는 Sorted Set에 저장하고, 점수는 위도/경도를 각각 26비트로 정규화해 비트를 번갈아 끼운(interleave, Z-order) 52비트 정수다. 앞자리가 같을수록 지도에서 가깝다.
- 52비트 정수는 double(53비트 가수)에 손실 없이 들어간다. 위도 범위 ±85.05는 웹 메르카토르 기준이다.
- GEOPOS는 점수를 역으로 풀어 격자 칸의 중심 좌표를 돌려준다. 없는 멤버는 `*-1`, GEODIST의 없음은 `$-1`이다.
- 거리는 지구가 구라서 평면 거리 대신 하버사인 공식을 쓴다. GEOSEARCH는 반경 안 멤버를 거리로 걸러낸다.
- ACL: 서버 기동 시 `default` 사용자(nopass)를 만든다. `Set.of`는 수정 불가라 `HashSet`으로 감싼다. 비밀번호는 SHA-256 해시로 저장한다.

## 2026-12-03 — Authentication 마무리

- AUTH는 입력 비밀번호를 같은 방식으로 해시해 저장된 해시와 비교한다(해시는 되돌릴 수 없다).
- 새 연결은 `default`가 nopass면 바로 인증된 상태, 비밀번호가 걸려 있으면 미인증 상태로 시작한다. 미인증 연결은 AUTH 외 명령에 `-NOAUTH`를 받는다.
- AUTH 성공 시 연결의 현재 사용자를 바꿔 WHOAMI에 반영한다.
- 이날로 기본 과정과 모든 확장 스테이지를 마쳤다.
