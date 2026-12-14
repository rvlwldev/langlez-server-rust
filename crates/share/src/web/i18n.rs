//! 메시지 번역.
//!
//! - 언어는 `ko`, `en`, `ja`, `zh_CN`, `zh_TW`, `es`, `fr`, `de`, `pt`, `ru`, `vi`, `id` 이고 `Accept-Language` 로만 정한다.
//!   `zh-Hant`·`zh-TW`·`zh-HK`·`zh-MO` 는 `zh_TW`, 그 밖의 `zh` 는 `zh_CN`, 모르는 언어는 `en` 이다.
//! - 문장 파일은 크레이트마다 `i18n/messages_<언어>.properties`(UTF-8, Java properties 형식)이고
//!   [`messages!`](crate::messages) 로 바이너리에 넣는다. 키가 없으면 `en`, `en` 에도 없으면 키를 그대로 쓴다.
//! - 인자가 있는 문장만 Java `MessageFormat` 처럼 `{0}` 을 채우고 `''` 를 `'` 로 바꾼다(Kotlin 서버와 같다).

use std::collections::HashMap;

use axum::http::HeaderMap;
use axum::http::header::ACCEPT_LANGUAGE;

/// 지원 언어 코드. 문장 파일 이름의 `<언어>` 와 같다.
pub const LANGUAGES: [&str; 12] = ["ko", "en", "ja", "zh_CN", "zh_TW", "es", "fr", "de", "pt", "ru", "vi", "id"];
pub const DEFAULT_LANGUAGE: &str = "en";

/// 한 크레이트의 문장 파일 묶음: (언어 코드, 파일 내용).
pub type Messages = &'static [(&'static str, &'static str)];

/// 호출한 크레이트의 `<dir>/messages_<언어>.properties` 12개를 넣는다.
///
/// ```ignore
/// pub const MESSAGES: Messages = langlez_share::messages!("i18n");
/// ```
#[macro_export]
macro_rules! messages {
    ($dir:literal) => {
        &[
            ("ko", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_ko.properties"))),
            ("en", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_en.properties"))),
            ("ja", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_ja.properties"))),
            ("zh_CN", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_zh_CN.properties"))),
            ("zh_TW", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_zh_TW.properties"))),
            ("es", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_es.properties"))),
            ("fr", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_fr.properties"))),
            ("de", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_de.properties"))),
            ("pt", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_pt.properties"))),
            ("ru", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_ru.properties"))),
            ("vi", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_vi.properties"))),
            ("id", include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", $dir, "/messages_id.properties"))),
        ]
    };
}

/// 공통 문장(`common.*`, `error.*`).
pub const COMMON: Messages = crate::messages!("i18n");

/// 모든 크레이트의 문장을 합친 사전. 기동할 때 한 번 만든다.
#[derive(Debug, Default)]
pub struct Catalog {
    languages: HashMap<&'static str, HashMap<String, String>>,
}

impl Catalog {
    /// 공통 문장과 도메인 문장 묶음들을 합친다. 같은 키는 뒤 묶음이 이긴다.
    pub fn new(bundles: &[Messages]) -> Self {
        let mut catalog = Self::default();
        for (language, content) in std::iter::once(COMMON).chain(bundles.iter().copied()).flatten() {
            catalog.languages.entry(language).or_default().extend(parse_properties(content));
        }
        catalog
    }

    /// `language` 로 `key` 를 번역한다. 인자가 있으면 `{n}` 을 채운다.
    pub fn translate(&self, language: &str, key: &str, args: &[String]) -> String {
        let pattern = self.lookup(language, key).or_else(|| self.lookup(DEFAULT_LANGUAGE, key)).unwrap_or_else(|| {
            tracing::warn!(key, "en 문장이 없는 메시지 키");
            key
        });
        if args.is_empty() { pattern.to_owned() } else { format_message(pattern, args) }
    }

    /// `language` 에 있는 키들(테스트·점검용).
    pub fn keys(&self, language: &str) -> Vec<&str> {
        let mut keys: Vec<&str> =
            self.languages.get(language).into_iter().flat_map(|m| m.keys().map(String::as_str)).collect();
        keys.sort_unstable();
        keys
    }

    fn lookup(&self, language: &str, key: &str) -> Option<&str> {
        self.languages.get(language)?.get(key).map(String::as_str)
    }
}

/// `Accept-Language` 에서 지원 언어를 고른다. q 가 높은 순으로 보고, 맞는 게 없으면 `en` 이다.
pub fn language_of(headers: &HeaderMap) -> &'static str {
    headers.get(ACCEPT_LANGUAGE).and_then(|value| value.to_str().ok()).map_or(DEFAULT_LANGUAGE, resolve)
}

fn resolve(header: &str) -> &'static str {
    let mut ranges: Vec<(&str, f32)> = header
        .split(',')
        .filter_map(|part| {
            let mut pieces = part.split(';');
            let range = pieces.next()?.trim();
            let weight = pieces
                .find_map(|p| p.trim().strip_prefix("q=").map(|q| q.trim().parse::<f32>()))
                .unwrap_or(Ok(1.0))
                .ok()?;
            (!range.is_empty() && weight > 0.0).then_some((range, weight))
        })
        .collect();
    ranges.sort_by(|a, b| b.1.total_cmp(&a.1));
    ranges.into_iter().find_map(|(range, _)| supported(range)).unwrap_or(DEFAULT_LANGUAGE)
}

fn supported(range: &str) -> Option<&'static str> {
    let mut subtags = range.split(['-', '_']);
    let language = subtags.next()?.to_ascii_lowercase();
    if language == "zh" {
        let traditional = subtags.any(|tag| {
            tag.eq_ignore_ascii_case("hant") || ["tw", "hk", "mo"].iter().any(|region| tag.eq_ignore_ascii_case(region))
        });
        return Some(if traditional { "zh_TW" } else { "zh_CN" });
    }
    LANGUAGES.iter().copied().find(|code| !code.starts_with("zh") && *code == language)
}

/// Java properties 형식(`key=value`, `#`·`!` 주석, `\uXXXX` 등 역슬래시 이스케이프)을 읽는다.
fn parse_properties(content: &str) -> impl Iterator<Item = (String, String)> + '_ {
    content.lines().filter_map(|line| {
        let line = line.trim_start();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            return None;
        }
        let (key, value) = line.split_once(['=', ':'])?;
        Some((unescape(key.trim_end()), unescape(value.trim_start())))
    })
}

fn unescape(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            result.push(c);
            continue;
        }
        match chars.next() {
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                result.extend(u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32));
            }
            Some('n') => result.push('\n'),
            Some('t') => result.push('\t'),
            Some('r') => result.push('\r'),
            Some(other) => result.push(other),
            None => {}
        }
    }
    result
}

/// Java `MessageFormat` 의 필요한 부분: `{n}` 치환, `''` → `'`, 작은따옴표로 감싼 글자는 그대로.
fn format_message(pattern: &str, args: &[String]) -> String {
    let mut result = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    let mut quoted = false;
    while let Some(c) = chars.next() {
        match c {
            '\'' if chars.peek() == Some(&'\'') => {
                chars.next();
                result.push('\'');
            }
            '\'' => quoted = !quoted,
            '{' if !quoted => {
                let index: String = chars.by_ref().take_while(|&c| c != '}').collect();
                match index.trim().parse::<usize>().ok().and_then(|i| args.get(i)) {
                    Some(arg) => result.push_str(arg),
                    None => {
                        result.push('{');
                        result.push_str(&index);
                        result.push('}');
                    }
                }
            }
            _ => result.push(c),
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    fn language(header: &str) -> &'static str {
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT_LANGUAGE, HeaderValue::from_str(header).unwrap());
        language_of(&headers)
    }

    #[test]
    fn accept_language_picks_supported_language_by_weight() {
        assert_eq!(language_of(&HeaderMap::new()), "en");
        assert_eq!(language("ko-KR,ko;q=0.9,en;q=0.8"), "ko");
        assert_eq!(language("xx,ja;q=0.5,ko;q=0.7"), "ko");
        assert_eq!(language("ja;q=0,fr"), "fr");
        assert_eq!(language("pt-BR"), "pt");
        assert_eq!(language("xx-YY"), "en");
        assert_eq!(language("*"), "en");
        assert_eq!(language(";;;"), "en");
    }

    #[test]
    fn chinese_is_split_into_simplified_and_traditional() {
        assert_eq!(language("zh"), "zh_CN");
        assert_eq!(language("zh-Hans"), "zh_CN");
        assert_eq!(language("zh-CN"), "zh_CN");
        assert_eq!(language("zh-Hant"), "zh_TW");
        assert_eq!(language("zh-TW"), "zh_TW");
        assert_eq!(language("zh-HK"), "zh_TW");
        assert_eq!(language("zh-Hant-CN"), "zh_TW");
    }

    #[test]
    fn every_language_has_every_common_key() {
        let catalog = Catalog::new(&[]);
        let english = catalog.keys("en");

        assert_eq!(english.len(), 12);
        for language in LANGUAGES {
            assert_eq!(catalog.keys(language), english, "{language}");
        }
    }

    #[test]
    fn translates_with_fallback_and_escapes() {
        let catalog = Catalog::new(&[&[("en", "a.only-en=English only"), ("ko", "a.arg=파일은 {0}개, ''{1}''")]]);

        assert_eq!(catalog.translate("ko", "a.only-en", &[]), "English only");
        assert_eq!(catalog.translate("ko", "a.missing", &[]), "a.missing");
        assert_eq!(catalog.translate("ko", "a.arg", &["10".into(), "x".into()]), "파일은 10개, 'x'");
        assert_eq!(
            catalog.translate("en", "common.bad-request", &[]),
            "We couldn\u{2019}t process your request. Please try again."
        );
        assert_eq!(catalog.translate("ko", "common.forbidden", &[]), "접근 권한이 없습니다.");
    }
}
