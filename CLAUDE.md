**모든 대답과 코드 주석은 한국어로 한다.** 코드·식별자·명령어만 원래대로 둔다.

# Langlez Rust 서버

**목차**
- [명령어](#명령어): 빌드·테스트·실행
- [구조](#구조): 크레이트 역할
- [설계 결정](#설계-결정): 왜 이렇게 했는지
- [새 도메인 옮기기](#새-도메인-옮기기): 2단계부터 따르는 절차
- [공통 기능 사용법](#공통-기능-사용법): outbox, 주기 작업, 인증 추출기, 이벤트 받기
- [규칙](#규칙): 의존, 에러·i18n, DB, 이벤트, 인증, 테스트, 코드
- [Kotlin 과 달라진 점](#kotlin-과-달라진-점), [남은 일](#남은-일)

Kotlin/Spring 서버(`api/server`)를 Rust 로 다시 만든다. 실행 파일 하나가 모든 도메인을 띄우는 모듈러 모놀리스이고,
나중에 도메인별 바이너리 + Kafka/gRPC 로 나눌 수 있게 **도메인 크레이트끼리 의존하지 않는다**.

- 원본(읽기만): `api/server/service/<도메인>`, 공통 `api/server/share/*`, 규칙 `api/CLAUDE.md`·`api/docs/*.md`
- 옮긴 도메인: attachment, user(Kotlin `member`), profile

## 명령어

`server-rust/` 에서 돈다. 테스트는 testcontainers 를 쓰므로 Docker 가 떠 있어야 한다.

```
cargo build
cargo clippy --all-targets -- -D warnings        # 경고 0 이어야 한다
cargo fmt --all
cargo test                                       # 전체
cargo test -p langlez-attachment                 # 도메인 하나(단위 + 통합)
cargo test -p langlez-attachment --test api issue_   # 통합 테스트 이름 필터
cargo test -p langlez-attachment --test api -- --list
```

macOS 샌드박스 안에서는 Docker 소켓에 못 닿으니 `cargo test` 는 샌드박스 밖에서 돌린다.

**로컬 실행**: 인프라는 Kotlin 서버와 같은 compose 다(`api/docker/start.sh`, Postgres `:5432`, MinIO `:9000`, Supabase `:54321`).

```
source ../api/.env.local                 # SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY 등
BIND_ADDR=127.0.0.1:18080 cargo run      # Kotlin 서버(8080)와 겹치지 않게
```

| 환경변수 | 기본값 | 뜻 |
|---|---|---|
| `SUPABASE_URL` | 없음(필수) | 토큰 `iss` 때문에 `http://127.0.0.1:54321` 이어야 한다 |
| `SUPABASE_SERVICE_ROLE_KEY` | 없음(필수) | user 가 Admin API 로 `app_metadata` 를 기록한다. 로그에 찍지 않는다 |
| `BIND_ADDR` | `0.0.0.0:8080` | |
| `DATABASE_URL` | `postgres://admin:admin@localhost:5432/langlez_db` | 도메인마다 이 DB 안 자기 스키마를 쓴다 |
| `DB_MAX_CONNECTIONS` | `10` | 도메인 풀 하나의 크기 |
| `ATTACHMENT_ENDPOINT`·`_REGION`·`_BUCKET`·`_ACCESS_KEY`·`_SECRET_KEY`·`_PUBLIC_BASE_URL`·`_PATH_STYLE` | 로컬 MinIO 값 | 운영은 Cloudflare R2 |
| `PROFILE_ATTACHMENT_BASE_URL` | `http://localhost:9000/langlez-attachments` | 프로필 사진·음성 URL 접두사. `ATTACHMENT_PUBLIC_BASE_URL` 과 같은 값이다 |
| `RUST_LOG` | `info,tower_http=info` | tracing 필터 |

Kotlin 서버와 같은 `langlez_db` 를 써도 테이블은 `attachment.attachments` 처럼 도메인 스키마에 생겨 `public` 과 섞이지 않는다.
`user` 는 Postgres 예약어라 psql 에서는 `"user".users` 처럼 따옴표를 쓴다.
종료는 Ctrl+C 나 SIGTERM 이고, 처리 중인 요청을 마친 뒤 끝난다.

## 구조

```
Cargo.toml            workspace: [workspace.dependencies], [workspace.lints]
rustfmt.toml          max_width 120
crates/
  server/             langlez-server  실행 파일 `langlez`. 설정 읽기, 로깅, 도메인 기동, 라우터 조립, graceful shutdown
                      tests/boundaries.rs: 도메인끼리 의존하지 않는지 검사
  share/              langlez-share   공통 기반 (Kotlin share/* 를 필요한 만큼만)
    src/web/          AppError, 메시지 키, i18n(Catalog·messages!), Json·Path 추출기, finish(라우터 마무리)
    src/auth.rs       Supabase JWT(JWKS) 검증, 추출기 User·Authenticated·Admin, Role
    src/db.rs         도메인 스키마 풀 열기, 마이그레이션, advisory lock(try_lock)
    src/events.rs     앱 안 이벤트 버스(EventBus: subscribe 핸들러, publish·deliver)
    src/outbox.rs     transactional outbox(enqueue, Outbox 릴레이·정리)
    src/scheduler.rs  주기 작업(Every, spawn). advisory lock 으로 인스턴스 하나에서만
    src/config.rs     환경변수 읽기
    i18n/             공통 문장(common.*, error.*) 12개 언어
  contracts/          langlez-contracts  도메인 사이 이벤트 타입만(serde). Event 트레이트(TOPIC, key)
  test-support/       langlez-test-support  하네스, Postgres 컨테이너, 가짜 Supabase(JWKS·토큰·Admin API 기록), eventually
domains/
  attachment/         langlez-attachment
    src/              lib(기동·공개 API), http, service, model, signature, repo, storage, consumer, config, error(키)
    i18n/             attachment.* 문장 12개 언어
    migrations/       스키마 attachment 의 sqlx 마이그레이션
    tests/api.rs      통합 테스트(harness = false)
  user/               langlez-user (Kotlin member)
    src/              lib(기동·주기 작업), http(/users/**, /admin/users/**), service, model, repo, supabase(Admin API), consumer, config, error
  profile/            langlez-profile
    src/              lib, http(/profiles/**), service, command(요청·입력 규칙), codes(국가·언어 목록), model(행·응답), repo, consumer, config, error
```

의존 방향: `server → domains/* → share → contracts`, `domains/* → contracts`. `test-support` 는 dev-dependency 로만 쓴다.

## 설계 결정

| 결정 | 이유 |
|---|---|
| 모듈러 모놀리스, 도메인 = 크레이트 | 컴파일러가 경계를 지킨다. 서비스로 나눌 때 `server/main.rs` 처럼 도메인 하나만 조립하는 바이너리를 만들면 된다 |
| 도메인 사이는 `contracts` 이벤트(JSON + 토픽)로만 | 버스를 Kafka 로 바꿔도 도메인 코드와 메시지 형식이 그대로다. JSON 필드는 Kotlin 과 같은 camelCase |
| 도메인마다 Postgres 스키마 + 풀 + 마이그레이션 | 풀의 `search_path` 가 도메인 스키마라 SQL 에 스키마 이름이 없고, `_sqlx_migrations` 도 스키마마다 따로다. 떼어낼 때 URL 만 바꾼다 |
| 공통은 `share` 크레이트 하나(모듈로 나눔) | 지금 크기에 크레이트를 잘게 나누면 관리만 늘어난다. 커지면 모듈을 크레이트로 뺀다 |
| 에러 = `AppError(상태, 키, 인자)`, 번역은 미들웨어 | 핸들러가 언어를 몰라도 된다. 라우터 405·패닉 등 키 없는 에러도 같은 JSON 형식으로 바꾼다 |
| 문장은 Kotlin properties 파일을 그대로 복사해 `include_str!` | 키와 12개 언어 문장을 다시 쓰지 않는다. 바이너리에 들어가 배포할 파일이 없다 |
| 인증은 핸들러 인자(`User`·`Authenticated`·`Admin` 추출기) | Spring 필터 체인 대신 Rust 관례. 누가 부를 수 있는지가 핸들러 타입으로 드러난다 |
| 버스는 토픽별 비동기 핸들러, 전달은 핸들러가 끝날 때까지 기다린다 | outbox 릴레이가 처리 실패를 알아야 같은 행을 다시 보낼 수 있다(Kotlin 은 받는 쪽이 같은 트랜잭션에서 돌았다). Kafka 로 나누면 핸들러가 그대로 컨슈머 본문이 된다 |
| outbox = 도메인 스키마 `outboxes` + 커밋 뒤 깨우기 + 5초 예비 주기 릴레이 | 상태 변경과 이벤트가 함께 커밋·롤백된다. 릴레이의 전달 대상(`bus.deliver`) 한 곳만 Kafka 로 바꾸면 된다 |
| 여러 인스턴스 중복 방지 = Postgres advisory lock(`pg_try_advisory_xact_lock`) | 이미 쓰는 Postgres 로 충분하다(Redis 분산락 불필요). 트랜잭션 단위라 연결이 끊기거나 panic 해도 풀린다 |
| 캐시·Redis 없음 | user·profile 조회는 기본 키·`any($1)` 조회라 DB 로 충분하다. 캐시는 정지·숨김을 늦게 보이게 하고 지움 표시 같은 장치가 따라온다. 측정해서 필요해지면 넣는다 |
| 접속 상태(heartbeat)는 `users.last_seen_at` | DB 가 이미 인스턴스 사이에 공유된다. 앱이 60초마다 보내고 30초 안의 재요청은 쓰지 않아 쓰기는 접속 회원당 분당 1회 정도다 |
| sqlx 런타임 쿼리(`query`, `query_as` + `FromRow`) | `query!` 매크로는 빌드에 DB 나 `.sqlx` 오프라인 파일이 필요하다. 쿼리는 통합 테스트가 실제 Postgres 로 검증한다 |
| 테스트 하네스 libtest-mimic | `#[tokio::test]` 는 테스트마다 런타임이 달라 컨테이너·풀·서버를 함께 못 쓴다. 런타임 하나에 한 번 띄우고 병렬로 돌린 뒤 정리한다 |
| 라이브러리 | axum 0.8, tokio, sqlx 0.9(rustls), aws-sdk-s3(presign), jsonwebtoken 12(rust_crypto), reqwest 0.13, tracing, thiserror/anyhow, testcontainers 0.29 |

**attachment 구조**: 상태 규칙이 적고 DB·S3 를 차례로 부르는 흐름이 대부분이라 계층 폴더(api/application/entity/infrastructure) 대신 역할별 파일로 나눴다.
I/O 없는 규칙(`model`, `signature`)은 단위 테스트, 흐름은 실제 컨테이너 통합 테스트로 본다. 구현이 하나인 저장소에 trait 을 두지 않는다.
도메인마다 맞는 구조를 고르고, 고른 이유를 그 크레이트 `lib.rs` 맨 위 문서 주석에 적는다.

**user 구조**: 규칙이 회원 행 하나의 상태 전이(ACTIVE·WITHDRAWN·SUSPENDED)에 모여 있고 흐름이 "행 잠금(`for update`) → 바꾸기 → outbox → 커밋 → 깨우기" 로 같아 attachment 처럼 역할별 파일이다.
자기 outbox 로 낸 상태·롤 이벤트를 스스로 받아 Supabase `app_metadata` 에 기록한다(실패하면 outbox 가 다시 보낸다).

**profile 구조**: 입력 규칙(닉네임·핸들·나이·언어·사진·첨부 URL)이 많아 I/O 없는 규칙을 `command`·`codes` 로 모아 단위 테스트하고, 흐름은 `service` 에 둔다.
`profiles.version` 은 프로필이 바뀔 때마다 1씩 오르는 변경 횟수다(동시 수정은 행 잠금으로 줄 세운다).

## 새 도메인 옮기기

예: user(Kotlin `member`), profile. 단계마다 검증이 통과해야 다음으로 간다.

1. **원본 읽기**: `api/server/service/<도메인>`(main·test·`resources/migration`), `api/docs/modules.md` 의 그 절, 쓰는 `share/*`, 내는·받는 이벤트(`share/core/.../event/<도메인>`).
   → 검증: 엔드포인트·이벤트·테이블·Kotlin 테스트 수를 목록으로 적는다.
2. **크레이트 만들기**: `domains/<도메인>/Cargo.toml`(attachment 를 복사해 이름·설명·의존만 바꾼다. 의존 버전은 `workspace = true`), `[[test]] name = "api" harness = false`, `[lints] workspace = true`.
   루트 `Cargo.toml` 의 `[workspace.dependencies]` 에 `langlez-<도메인> = { path = "domains/<도메인>" }` 를 더한다.
   → 검증: `cargo build`
3. **문장**: `api/server/share/web/src/main/resources/i18n/<도메인>/messages_*.properties` 12개를 `domains/<도메인>/i18n/` 로 복사하고,
   `src/error.rs` 에 키 상수를 두고, `lib.rs` 에 `pub const MESSAGES: Messages = langlez_share::messages!("i18n");` 를 둔다.
4. **마이그레이션**: Flyway 이력을 합친 최종 스키마를 `migrations/<yyyymmddNNNNNN>_<이름>.sql` 하나로 쓴다(새 DB 이므로 이력을 옮기지 않는다).
   `lib.rs` 에 `pub const SCHEMA: &str = "<도메인>";`, `pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");`.
5. **이벤트 계약**: 이 도메인이 내거나 받는 이벤트를 `crates/contracts/src/<토픽의 도메인>.rs` 에 둔다(`Event` 구현, `TOPIC = "<도메인>.<사건>"`, camelCase). 이미 있으면 쓴다. 아직 옮기지 않은 도메인이 낼 이벤트도 받는 쪽이 있으면 먼저 둔다(`relationship`, `matching`).
6. **코드**: `lib.rs` 에 `pub struct <도메인>` + `pub async fn start(config, pool, &Arc<EventBus>) -> anyhow::Result<Self>`(마이그레이션, 핸들러 등록, outbox·주기 작업 띄우기) + `pub fn router(&self) -> Router`.
   이벤트를 내면 마이그레이션에 `outboxes` 테이블(`share/src/outbox.rs` 문서 주석의 DDL)을 넣는다.
   설정이 있으면 `Config::from_env()`(`<도메인>_*` 환경변수, 로컬 compose 기본값, 비밀은 `Debug` 에서 뺀다).
7. **서버 조립**: `crates/server` 의존에 더하고 `main.rs` 에서 `db::connect(.., SCHEMA, ..)` → `start` → `.merge(x.router())`, `Catalog::new(&[.., x::MESSAGES])` 에 더한다.
   → 검증: `cargo run` 으로 뜨고 `psql` 에서 `<도메인>._sqlx_migrations` 가 보인다.
8. **테스트 옮기기**: Kotlin `Then` 하나를 Rust 테스트 하나로 옮긴다. HTTP·DB 는 `tests/api.rs`(attachment 를 본뜬다: `TestApp::start` 에서 컨테이너·`Supabase`·`web::finish` 로 앱을 띄운다), 순수 규칙은 `#[cfg(test)]` 단위 테스트.
   테스트끼리 상태를 나누지 않게 회원·id 를 매번 새로 만든다. 비동기 이벤트 결과는 `eventually` 로 기다린다.
   → 검증: `cargo test -p langlez-<도메인>` 이 Kotlin 테스트 수와 같은 수로 통과
9. **마무리**: `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`, `cargo test` 전체 통과. 이 파일의 "옮긴 도메인", "Kotlin 과 달라진 점", "남은 일" 을 고친다.

share 에 없는 공통 기능(Redis, Mongo 등)이 필요하면 그 도메인에 필요한 만큼만 `share` 에 더하고 테스트를 붙인다. 미리 크게 만들지 않는다.

## 공통 기능 사용법

**이벤트 내기 (outbox)**: 상태 변경과 함께 꼭 나가야 하는 이벤트는 같은 트랜잭션에 넣는다.

```rust
let mut tx = self.pool.begin().await?;
repo::set_status(&mut tx, id, Status::Suspended).await?;
outbox::enqueue(&mut tx, &UserStatusChangedEvent { user_id: id, status: UserStatus::Suspended }).await?;
tx.commit().await?;
self.outbox.wake();          // 커밋 뒤 바로 보낸다. 빠뜨려도 5초 안에 나간다
```

- `Outbox::start(pool, bus.clone(), SCHEMA)` 를 `start` 에서 한 번 부른다. 릴레이(advisory lock `<스키마>.outbox`)와 매시 정리(발행 7일 지난 행)가 함께 뜬다.
- 릴레이는 id 순으로 보내고, 받는 핸들러 하나라도 `Err` 면 그 행에서 멈췄다가 다음 주기에 다시 보낸다. 받는 쪽이 계속 실패하면 그 도메인 outbox 가 막히니 핸들러는 영구 실패를 `Err` 로 내지 않는다.
- 키는 대상 id 다. 생성과 수정은 같은 토픽에 전체 상태로 보낸다.

**이벤트 받기**: `start` 에서 핸들러를 등록한다. 같은 이벤트를 두 번 받아도 결과가 같아야 하고, 다시 받아야 하는 실패만 `Err` 로 돌려준다.

```rust
let service = service.clone();
bus.subscribe(move |event: BlockChangedEvent| {
    let service = service.clone();
    async move { service.apply_block(&event).await }
});
```

테스트는 `bus.publish(&event).await` 로 보내면 핸들러가 끝난 뒤 돌아온다(기다릴 필요 없다). outbox 를 거친 결과는 `eventually` 로 기다린다.

**주기 작업**: `scheduler::spawn(pool, "<도메인>.<작업>", Every::period(..) | Every::daily_at_utc(시, 분), || async { .. })`.
시각은 Unix 시각 기준 배수라 인스턴스들이 같은 시각에 깨고, advisory lock 을 잡은 한 곳만 돈다. 작업은 다시 돌아도 결과가 같아야 한다.

**인증 추출기** (`langlez_share::auth`)

| 추출기 | 통과 | 쓰는 곳 |
|---|---|---|
| `User { id, role }` | 토큰이 맞고 `user_status` 가 없거나 ACTIVE | 대부분의 API |
| `Authenticated { id, role, active, email }` | 토큰만 맞으면(정지·탈퇴 토큰도) | `/users/**`. 무엇을 허용할지는 user 가 DB 상태로 정한다(정지면 `GET /users/me` 만) |
| `Admin { id }` | `User` + `user_role` 이 ADMIN | `/admin/**` |

롤은 `Role::{Normal, Premium, Admin}` 이고 `role.is_premium()` 이 프리미엄 혜택(운영자 포함)이다. 토큰 값은 앱이 세션을 갱신해야 바뀐다.

**쿼리 `ids`**: 여러 id 조회는 `web::Ids` 추출기(`ids=a,b` 또는 `ids=a&ids=b`, UUID 아니면 400)로 받는다.

## 규칙

**의존**
- 도메인 크레이트는 `langlez-share`, `langlez-contracts`(+ dev `langlez-test-support`)만 의존한다. `crates/server/tests/boundaries.rs` 가 검사한다.
- 다른 도메인의 데이터가 필요하면 그 도메인 이벤트를 받아 자기 스키마에 사본 테이블을 둔다(Kotlin 규칙과 같다). 같은 이벤트를 두 번 받아도 결과가 같아야 한다.
- 외부 크레이트 버전은 루트 `[workspace.dependencies]` 에만 적는다.

**에러·i18n**
- 의도한 에러는 `AppError::bad_request(error::KEY).arg(값)` 처럼 만든다(`not_found`, `conflict`, `new(상태, 키)`). 응답은 `{"error":true,"message":"<번역>"}`.
- 예상하지 못한 실패는 `?` 로 올린다. `sqlx::Error` 는 제약 위반이면 409 `common.conflict`, 그 밖은 500 이다. `anyhow::Error` 는 500. 5xx 만 ERROR 로그를 남긴다.
- 요청 본문·경로는 `langlez_share::web::{Json, Path}` 로 받는다(형식 오류 400, JSON 아닌 Content-Type 415). axum 의 `Json` 을 직접 쓰지 않는다.
- 문장에 인자가 있으면 Java MessageFormat 처럼 `{0}` 이고 작은따옴표는 `''` 다. 숫자 인자는 천 단위 쉼표 없이 그대로 나간다.
- Accept-Language 규칙은 `share/src/web/i18n.rs` 문서 주석에 있다.

**DB**
- SQL 은 도메인의 `repo.rs` 에만 둔다. 스키마 이름을 쓰지 않는다(`search_path`).
- 생성 요청은 앱이 만든 id 로 멱등하게 하고 DB 제약 + `on conflict` 로 동시 요청을 막는다.
- 트랜잭션 안에서 외부 호출(HTTP, S3)을 하지 않는다. 트랜잭션은 service 에서 `pool.begin()` 으로 연다.
- 적용된 마이그레이션 파일은 고치지 않고 새 파일을 더한다.

**이벤트**
- 받기: `start` 에서 `bus.subscribe(핸들러)` 로 등록한다([공통 기능 사용법](#공통-기능-사용법)). 핸들러는 멱등이고, 다시 받아야 하는 실패만 `Err` 다.
- 내기: 상태 변경과 함께 나가는 이벤트는 모두 `outbox::enqueue` 로 낸다. `bus.publish` 는 테스트와 잃어도 되는 이벤트에만 쓴다.
- 트랜잭션 안에서 외부 호출을 하지 않으므로 외부 시스템 반영(Supabase 등)은 자기 outbox 이벤트를 받는 핸들러에서 한다.
- 이벤트 필드는 `Option`·기본값이 있는 것만 더하고 이름을 바꾸거나 지우지 않는다.

**인증**
- 인증이 필요한 핸들러는 첫 인자로 `user: auth::User`(또는 `Authenticated`·`Admin`)를 받는다. 401: 토큰 없음·잘못됨·sub 가 UUID 아님, 403: 활동 회원 아님·운영자 아님.
- 토큰 claim 은 `app_metadata.user_status`·`user_role` 이다(Kotlin `member_*` 에서 바꿨다). user 가 Supabase Admin API 로 쓴다.

**테스트**
- 통합 테스트는 실제 Postgres·MinIO 컨테이너(testcontainers)와 실제 HTTP 로 한다. 목(mock)을 만들지 않는다. 외부 HTTP(Supabase)는 test-support 의 가짜 서버로 확인한다(`admin_calls`, `fail_admin_for`).
- 테스트 이름은 영어 snake_case 다. Kotlin Given/Then 문장은 구역 주석(`// ---- <Given>`)이나 테스트 위 문서 주석으로 남긴다.

**코드**
- edition 2024, rustfmt(`max_width = 120`), clippy 경고 0, `unsafe` 금지.
- 주석은 한국어로, 왜 그런지 필요한 곳에만 짧게 둔다. 공개 항목은 `///` 로 동작을 적는다.
- 호출자가 하나인 trait·래퍼, 실제로 바뀌지 않는 설정값을 만들지 않는다.

## Kotlin 과 달라진 점

**공통**
- 에러 JSON 필드 순서가 `{"error":true,"message":...}` 다(의미는 같다).
- 본문 JSON 형식 오류는 axum 기본 422 대신 Kotlin 처럼 400 이다. Content-Type 이 JSON 이 아니면 415 다.
- 인증은 경로 규칙(필터 체인)이 아니라 핸들러 인자다. 그래서 없는 경로는 토큰이 없어도 401 이 아니라 404 다.
- JWKS 를 못 받으면 500 이다. Accept-Language 의 잘못된 범위는 그 범위만 건너뛴다(Java 는 헤더 전체를 버리고 en).
- actuator(health·prometheus), Loki, 분산 추적, 응답 압축은 아직 없다.

**attachment**
- 연결 이벤트 `AttachmentLinkedEvent`(`attachment.linked`)는 objectKey 가 아니라 **공개 URL** 을 담는다. attachment 가 `ATTACHMENT_PUBLIC_BASE_URL` 접두사를 떼어 objectKey 로 바꾸고, 이 버킷 URL 이 아니면 무시한다.
  Kotlin 은 chat 의 `ChatMessageSentEvent` 를 직접 받았지만, Rust 는 붙이는 도메인이 이 이벤트를 낸다.
- 마이그레이션은 Flyway 이력 7개를 최종 스키마 하나로 합쳤다(스키마 `attachment`).
- 행 id 는 UUID v7(시간순), object key 의 uuid 는 v4 그대로다.
- 연결 처리 실패는 `Err` 라 보낸 쪽 outbox 가 다시 보낸다(1단계는 로그만 남겼다). 지금은 profile 이 사진·음성 URL 을 저장할 때 낸다.

**user (Kotlin member)**

| Kotlin | Rust |
|---|---|
| 모듈·스키마 `member`, 테이블 `members`·`member_histories`·`member_agreements`·`member_suspensions`·`member_blocks`·`member_outboxes` | 크레이트 `langlez-user`, 스키마 `user`, 테이블 `users`·`user_histories`·`user_agreements`·`user_suspensions`·`user_blocks`·`outboxes` |
| `/members`, `/members/me/**`, `/members/presence` | `/users`, `/users/me/**`, `/users/presence` |
| `/admin/members/{id}/suspensions`·`/premium` | `/admin/users/{id}/suspensions`·`/premium` |
| `MemberStatusChangedEvent`·`MemberRoleChangedEvent`·`MemberFcmChangedEvent` (`member.status-changed` 등) | `UserStatusChangedEvent`·`UserRoleChangedEvent`·`UserFcmChangedEvent` (`user.status-changed`·`user.role-changed`·`user.fcm-changed`) |
| 이벤트·응답 필드 `memberId` (이벤트, `PresenceResult`, `SuspensionResult`, `ProfileSavedEvent`, `ProfileSyncRequestedEvent`) | `userId` |
| `app_metadata.member_status`·`member_role` | `app_metadata.user_status`·`user_role` |
| 에러 키 `member.*` | `user.*` (문장은 그대로) |
| 테이블 열 `member_id` | `user_id` |

- 회원·접속 Redis 캐시가 없다. 정지·롤 변경이 바로 보이고, Kotlin 의 캐시 전용 테스트 2개(롤백 뒤 캐시, 보관 뒤 옛 값 채우기)는 옮기지 않았다.
- heartbeat 는 Redis 대신 `last_seen_at` 에 쓴다. 다시 쓰는 최소 간격이 10분이 아니라 30초다(남에게 보이는 `lastSeenAt` 이 최대 30초 늦다).
- `version` 열(JPA 낙관적 락)이 없다. 상태 변경은 `for update` 로 줄 서서 동시 요청이 409 가 아니라 차례로 처리된다.
- 보관은 회원마다 트랜잭션 하나다(Kotlin 은 전체 한 트랜잭션).
- 주기 작업: 끝난 정지 닫기 매분, 탈퇴 보관 매일 04:00 KST(UTC 19:00), outbox 정리 매시. 모두 advisory lock.
- Supabase 기록 실패는 outbox 가 다시 보낸다(Kotlin 과 같다). 그동안 그 도메인의 뒤 이벤트도 기다린다.

**profile**
- 상세(`DETAIL_PROFILE`)·요약(`PROFILE_SUMMARY`) Redis 캐시가 없다. Kotlin 캐시 전용 테스트 3개는 옮기지 않았고, 캐시를 보던 테스트는 HTTP 결과로 바꿨다.
- 프리미엄 사본 테이블 `profile_premium_members` → `profile_premium_users`, 열 `member_id` → `user_id`.
- 사진·음성 URL 을 저장하면(생성, `PUT /profiles/me` 의 음성, `PUT /profiles/me/images`) outbox 로 `AttachmentLinkedEvent`(source `PROFILE`, sourceId 회원 id)를 낸다. Kotlin 에는 없던 연결이다.
- 언어 태그는 `언어[-Script][-REGION]` 정규형만 받는다. Kotlin 이 받던 변형·확장 태그(`de-DE-1996`, `en-US-u-ca-gregory`)는 400 이다. 언어·국가 목록은 JDK 21 값을 그대로 옮겼다.
- 동시 수정은 낙관적 락 409 대신 행 잠금으로 차례로 처리된다. `version` 은 변경 횟수로만 남았다.
- 닉네임·자기소개 길이는 UTF-16 단위가 아니라 문자(코드 포인트) 수다(DB `varchar` 와 같다).
- 무작위 핸들은 UUID v4 두 개의 바이트로 만든다(`rand` 의존 없음).

## 남은 일

- Redis(측정해서 캐시가 필요해지면), Mongo, health·metrics 엔드포인트, Dockerfile.
- outbox: 영구히 실패하는 이벤트가 그 도메인 outbox 를 막지 않게 하는 장치(재시도 횟수·격리 테이블). 지금은 Kotlin 처럼 그 행에서 기다린다.
- user: `UserFcmChangedEvent` 를 받는 쪽(notification)이 아직 없어 바로 발행 처리된다. relationship 이 옮겨지면 `BlockChangedEvent` 발행자가 생긴다.
- profile: matching 이 옮겨지면 `ProfileSavedEvent` 를 받고 `ProfileSyncRequestedEvent` 를 낸다. 재가입 복구(Kotlin 에도 없음).
- attachment: 삭제·취소(Kotlin 에도 TODO).
- 앱(android·ios)은 아직 `/members/**`·`memberId`·`member_role` 을 쓴다. Rust 서버로 옮길 때 함께 바꾼다.
