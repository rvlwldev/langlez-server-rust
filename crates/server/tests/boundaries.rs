//! 도메인 크레이트끼리 의존하지 않는지 본다. 도메인은 contracts·share·test-support 만 의존한다.

use std::fs;
use std::path::Path;

const ALLOWED: [&str; 3] = ["langlez-contracts", "langlez-share", "langlez-test-support"];

#[test]
fn domains_depend_only_on_shared_crates() {
    let domains = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../domains");
    let mut checked = 0;
    for entry in fs::read_dir(&domains).unwrap() {
        let manifest = entry.unwrap().path().join("Cargo.toml");
        let Ok(content) = fs::read_to_string(&manifest) else { continue };
        let package = content.lines().find_map(|line| line.strip_prefix("name = ")).unwrap().trim_matches('"');
        for line in content.lines().map(str::trim).filter(|line| line.starts_with("langlez-")) {
            let dependency = line.split(['=', '.', ' ']).next().unwrap();
            assert!(
                ALLOWED.contains(&dependency),
                "{package} 가 {dependency} 를 의존한다. 도메인 사이는 이벤트로만 소통한다"
            );
        }
        checked += 1;
    }
    assert!(checked > 0, "domains/ 에서 크레이트를 찾지 못했다");
}
