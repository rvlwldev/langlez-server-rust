//! HTTP 공통: 에러, i18n, 추출기, 라우터 마무리.
//!
//! 에러 응답은 늘 `application/json` 의 `{"error": true, "message": "<번역된 문장>"}` 이다.
//! 핸들러는 [`AppError`] 를 돌려주고, [`finish`] 가 붙이는 미들웨어가 요청 언어로 번역해 본문을 만든다.

mod app;
mod error;
mod extract;
pub mod i18n;
pub mod keys;

pub use app::finish;
pub use error::{AppError, AppResult};
pub use extract::{Ids, Json, Path};
pub use i18n::{Catalog, Messages};
