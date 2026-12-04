#[test]
fn test_public_api_restrictions() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
