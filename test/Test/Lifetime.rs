pub fn scenario() -> i64 {
    std::env::args()
        .nth(1)
        .unwrap_or_else(|| "0".to_owned())
        .parse()
        .expect("integer scenario")
}

pub fn panic() {
    panic!("intentional lifetime Rust panic");
}
