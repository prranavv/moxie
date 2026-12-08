#[test]
fn test_macro_pass() {
    let t = trybuild::TestCases::new();
    t.pass("tests/macro_pass/*.rs");
}
