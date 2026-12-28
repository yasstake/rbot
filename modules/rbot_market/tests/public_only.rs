//! `RBOT_PUBLIC_ONLY` holds for the whole process, so this test has a file, and with it a process, of its own.
#[path = "../examples/read_only.rs"]
mod read_only;

use rbot_lib::common::{env_api_key, public_only, OrderSide, OrderType};
use rbot_lib::net::RestApi;
use rust_decimal_macros::dec;

#[tokio::test]
async fn orders_are_refused_also_after_the_setting_was_removed() {
    let (api, config) = (read_only::ReadOnly, read_only::market());
    std::env::remove_var("RBOT_PUBLIC_ONLY");
    assert!(!public_only());
    std::env::set_var("RBOT_PUBLIC_ONLY", "1");
    assert!(public_only());
    std::env::remove_var("RBOT_PUBLIC_ONLY");
    assert!(public_only());

    let order = api
        .new_order(&config, OrderSide::Buy, dec!(100), dec!(1), OrderType::Limit, None)
        .await
        .unwrap_err();
    let cancel = api.cancel_order(&config, "42").await.unwrap_err();
    for error in [order, cancel] {
        assert!(error.to_string().contains("RBOT_PUBLIC_ONLY"), "{error}");
    }
    std::env::set_var("PUBLICONLYTEST_API_KEY", "key");
    assert!(env_api_key("PUBLICONLYTEST", true).is_empty());
    // Market data stays available.
    assert!(api.get_board_snapshot(&config).await.is_ok());
}
