[![progress-banner](https://backend.codecrafters.io/progress/redis/0031299a-61fa-4dce-a115-0a53bb5dfa22)](https://app.codecrafters.io/users/farmer0010?r=2qF)

# Build Your Own Redis (Java)

[CodeCrafters "Build Your Own Redis"](https://codecrafters.io/challenges/redis) 과제를 Java로 구현한 저장소입니다.
과제 통과보다 Redis 서버가 TCP 바이트 수준에서 어떻게 동작하는지 이해하는 것을 목표로 진행했습니다.

- 기간: 2026-11-06 ~ 2026-12-03
- 진행: 기본 과정 + 확장 전체 (123 스테이지)
- 언어: Java 17, 외부 라이브러리 없음

## 구현 범위

| 영역 | 명령 / 기능 |
| --- | --- |
| 기본 | TCP 서버, RESP 파싱, 동시 클라이언트, PING, ECHO, SET/GET, PX 만료 |
| Lists | RPUSH, LPUSH, LRANGE, LLEN, LPOP, BLPOP |
| Streams | TYPE, XADD(ID 검증/자동 생성), XRANGE, XREAD(BLOCK, `$`) |
| Transactions | INCR, MULTI, EXEC, DISCARD |
| Optimistic Locking | WATCH, UNWATCH |
| Replication | `--port`, `--replicaof`, INFO, 핸드셰이크, PSYNC/RDB 전송, 명령 전달, REPLCONF ACK, WAIT |
| RDB Persistence | CONFIG GET, KEYS, RDB 파일 파싱(만료 포함) |
| AOF Persistence | AOF 디렉터리/manifest 생성, 쓰기 명령 기록, 기동 시 replay |
| Pub/Sub | SUBSCRIBE, PUBLISH, UNSUBSCRIBE, 구독 모드 |
| Sorted Sets | ZADD, ZRANK, ZRANGE, ZCARD, ZSCORE, ZREM |
| Bitmaps | SETBIT, GETBIT, STRLEN, BITCOUNT, BITOP AND/OR |
| Geospatial | GEOADD, GEOPOS, GEODIST, GEOSEARCH |
| Authentication | ACL WHOAMI, ACL GETUSER, ACL SETUSER, AUTH |

## 문서

- [날짜별 학습 기록](docs/STUDY_LOG.md)
- [향후 계획](docs/ROADMAP.md)

## 실행

```sh
./your_program.sh                                   # 기본 포트 6379
./your_program.sh --port 6380 --replicaof "localhost 6379"
```

진입점은 `src/main/java/Main.java`이며, `mvn`으로 빌드합니다.
