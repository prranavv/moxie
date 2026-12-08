#[test]
fn test_macro_compile_fail() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/macro_ui/*.rs");
}
