# 향후 계획

기본 과정과 확장 스테이지를 모두 통과한 상태(2026-12-03)에서 이어서 할 일을 정리한다.

## 1. 복습

- 주제별 전체 복습: 네트워크/RESP, 동시성, 트랜잭션, 복제, 영속성 순으로 직접 설명해 보고 틀린 부분을 고친다.
- 문서로 확인하지 않고 넘어간 동작을 공식 문서로 확인한다(LRANGE/ZRANGE의 범위 밖 음수 stop, `WRONGTYPE` 문구, 점수 출력 형식, unsubscribe 응답 등).

## 2. 구조 개선

- 연결마다 스레드를 만드는 구조를 이벤트 루프(Java NIO `Selector`) 버전으로 바꿔 보고 두 방식을 비교한다.
- `Main.java` 한 파일에 모인 코드를 명령 처리, 저장소, 복제, 영속성 단위로 나눈다.
- `zadd` 도우미로 ZADD와 GEOADD의 중복 코드를 합친다.

## 3. 동시성 보강

- 동시 INCR의 lost update: 읽고-고치고-쓰기를 `compute` 등 한 연산으로 묶는다.
- EXEC 실행 중 다른 클라이언트 명령이 끼어들지 않게 묶는다(전역 락 vs 키별 락 + 락 순서 통일).
- 리스트, 스트림, Sorted Set, Bitmap, ACL 사용자 정보 안의 비동기화 컬렉션 보호.
- 같은 ms에 XADD가 동시에 올 때 같은 ID가 두 번 만들어지는 경우 막기.

## 4. 견고성

- 입력 검증: 잘못된 길이, 깨진 형식, 인자 개수, 숫자가 아닌 값.
- 다른 타입 키에 대한 명령에 `-WRONGTYPE` 응답, TYPE에 `list`/`zset` 반영.
- 연결이 중간에 끊길 때 대기열, 구독 목록에 남은 자원 정리.
- 바이너리 안전성: bulk string을 `String` 대신 `byte[]`로 다루기.

## 5. 기능 확장

- 모든 쓰기 명령(INCR, RPUSH, XADD, ZADD, SETBIT 등)을 AOF 기록, 복제 전달, WATCH 버전에 반영.
- AOF rewrite, `appendfsync everysec` 백그라운드 fsync.
- SET의 `EX` 옵션, ZADD 옵션(NX/XX/GT/LT), PSUBSCRIBE, GEOSEARCH 옵션 등 생략한 옵션 구현.
- GEOSEARCH를 전체 탐색 대신 격자 칸 점수 범위로 좁혀 조회.
