//! 국가·언어 코드. Kotlin(JDK 21)의 `Locale.getISOCountries()`, `Locale.getAvailableLocales()` 언어와 같은 목록이다.

/// ISO 3166-1 alpha-2 국가 코드(대문자, 정렬).
pub const COUNTRIES: [&str; 249] = [
    "AD", "AE", "AF", "AG", "AI", "AL", "AM", "AO", "AQ", "AR", "AS", "AT", "AU", "AW", "AX", "AZ", "BA", "BB", "BD",
    "BE", "BF", "BG", "BH", "BI", "BJ", "BL", "BM", "BN", "BO", "BQ", "BR", "BS", "BT", "BV", "BW", "BY", "BZ", "CA",
    "CC", "CD", "CF", "CG", "CH", "CI", "CK", "CL", "CM", "CN", "CO", "CR", "CU", "CV", "CW", "CX", "CY", "CZ", "DE",
    "DJ", "DK", "DM", "DO", "DZ", "EC", "EE", "EG", "EH", "ER", "ES", "ET", "FI", "FJ", "FK", "FM", "FO", "FR", "GA",
    "GB", "GD", "GE", "GF", "GG", "GH", "GI", "GL", "GM", "GN", "GP", "GQ", "GR", "GS", "GT", "GU", "GW", "GY", "HK",
    "HM", "HN", "HR", "HT", "HU", "ID", "IE", "IL", "IM", "IN", "IO", "IQ", "IR", "IS", "IT", "JE", "JM", "JO", "JP",
    "KE", "KG", "KH", "KI", "KM", "KN", "KP", "KR", "KW", "KY", "KZ", "LA", "LB", "LC", "LI", "LK", "LR", "LS", "LT",
    "LU", "LV", "LY", "MA", "MC", "MD", "ME", "MF", "MG", "MH", "MK", "ML", "MM", "MN", "MO", "MP", "MQ", "MR", "MS",
    "MT", "MU", "MV", "MW", "MX", "MY", "MZ", "NA", "NC", "NE", "NF", "NG", "NI", "NL", "NO", "NP", "NR", "NU", "NZ",
    "OM", "PA", "PE", "PF", "PG", "PH", "PK", "PL", "PM", "PN", "PR", "PS", "PT", "PW", "PY", "QA", "RE", "RO", "RS",
    "RU", "RW", "SA", "SB", "SC", "SD", "SE", "SG", "SH", "SI", "SJ", "SK", "SL", "SM", "SN", "SO", "SR", "SS", "ST",
    "SV", "SX", "SY", "SZ", "TC", "TD", "TF", "TG", "TH", "TJ", "TK", "TL", "TM", "TN", "TO", "TR", "TT", "TV", "TW",
    "TZ", "UA", "UG", "UM", "US", "UY", "UZ", "VA", "VC", "VE", "VG", "VI", "VN", "VU", "WF", "WS", "YE", "YT", "ZA",
    "ZM", "ZW",
];

/// JDK 가 아는 언어 코드(소문자, 정렬).
pub const LANGUAGES: [&str; 226] = [
    "af", "agq", "ak", "am", "ann", "ar", "as", "asa", "ast", "az", "bas", "be", "bem", "bez", "bg", "bgc", "bho",
    "bm", "bn", "bo", "br", "brx", "bs", "ca", "ccp", "ce", "ceb", "cgg", "chr", "ckb", "cs", "cv", "cy", "da", "dav",
    "de", "dje", "doi", "dsb", "dua", "dyo", "dz", "ebu", "ee", "el", "en", "eo", "es", "et", "eu", "ewo", "fa", "ff",
    "fi", "fil", "fo", "fr", "frr", "fur", "fy", "ga", "gd", "gl", "gsw", "gu", "guz", "gv", "ha", "haw", "he", "hi",
    "hr", "hsb", "hu", "hy", "ia", "id", "ig", "ii", "is", "it", "ja", "jgo", "jmc", "jv", "ka", "kab", "kam", "kde",
    "kea", "kgp", "khq", "ki", "kk", "kkj", "kl", "kln", "km", "kn", "ko", "kok", "ks", "ksb", "ksf", "ksh", "ku",
    "kw", "ky", "lag", "lb", "lg", "lkt", "ln", "lo", "lrc", "lt", "lu", "luo", "luy", "lv", "mai", "mas", "mdf",
    "mer", "mfe", "mg", "mgh", "mgo", "mi", "mk", "ml", "mn", "mni", "mr", "ms", "mt", "mua", "my", "mzn", "naq", "nb",
    "nd", "nds", "ne", "nl", "nmg", "nn", "nnh", "no", "nus", "nyn", "oc", "om", "or", "os", "pa", "pcm", "pis", "pl",
    "ps", "pt", "qu", "raj", "rm", "rn", "ro", "rof", "ru", "rw", "rwk", "sa", "sah", "saq", "sat", "sbp", "sc", "sd",
    "se", "seh", "ses", "sg", "shi", "si", "sk", "sl", "smn", "sms", "sn", "so", "sq", "sr", "su", "sv", "sw", "ta",
    "te", "teo", "tg", "th", "ti", "tk", "to", "tok", "tr", "tt", "twq", "tzm", "ug", "uk", "ur", "uz", "vai", "vi",
    "vun", "wae", "wo", "xh", "xog", "yav", "yi", "yo", "yrl", "yue", "zgh", "zh", "zu",
];

pub fn is_country(code: &str) -> bool {
    COUNTRIES.binary_search(&code).is_ok()
}

/// BCP 47 정규형 언어 태그 `언어[-Script][-REGION]` 인지. 언어는 [`LANGUAGES`] 중 하나다.
///
/// Kotlin 은 `Locale.forLanguageTag(tag).toLanguageTag() == tag` 로 봤다. 대소문자가 정규형이 아니면(`EN`, `ko-kr`)
/// 틀린 것도 같다. Kotlin 이 받던 변형·확장 태그(`de-DE-1996`, `en-US-u-ca-gregory`)는 받지 않는다.
pub fn is_language_tag(tag: &str) -> bool {
    let mut subtags = tag.split('-');
    let Some(language) = subtags.next() else { return false };
    if LANGUAGES.binary_search(&language).is_err() {
        return false;
    }
    let mut rest: Vec<&str> = subtags.collect();
    let is_script = |s: &str| {
        s.len() == 4
            && s.chars().next().is_some_and(|c| c.is_ascii_uppercase())
            && s.chars().skip(1).all(|c| c.is_ascii_lowercase())
    };
    let is_region = |s: &str| {
        (s.len() == 2 && s.chars().all(|c| c.is_ascii_uppercase()))
            || (s.len() == 3 && s.chars().all(|c| c.is_ascii_digit()))
    };
    if rest.first().is_some_and(|s| is_script(s)) {
        rest.remove(0);
    }
    if rest.first().is_some_and(|s| is_region(s)) {
        rest.remove(0);
    }
    rest.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_are_sorted_for_binary_search() {
        assert!(COUNTRIES.is_sorted());
        assert!(LANGUAGES.is_sorted());
    }

    #[test]
    fn countries_are_upper_case_iso_codes() {
        assert!(is_country("KR") && is_country("JP") && is_country("US"));
        assert!(!is_country("kr") && !is_country("XX") && !is_country("KOR"));
    }

    #[test]
    fn language_tags_follow_kotlin_rules() {
        for valid in ["ko", "en", "fil", "zh-CN", "zh-Hant-TW", "sr-Latn", "ko-KR", "es-419", "he", "id", "yi", "no"] {
            assert!(is_language_tag(valid), "{valid}");
        }
        for invalid in ["korean", "EN", "ko-kr", "zh-hant", "iw", "in", "ji", "tl", "x", "und", "", "ko-", "de-DE-1996"]
        {
            assert!(!is_language_tag(invalid), "{invalid}");
        }
    }
}
