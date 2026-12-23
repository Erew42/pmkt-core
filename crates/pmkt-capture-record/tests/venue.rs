use pmkt_capture_record::venue::{Gap, Link, Seen, Venue};
use serde_json::{Value, json};

fn names(count: usize) -> Vec<String> {
    (0..count).map(|n| format!("m{n}")).collect()
}
fn parsed(messages: Vec<String>) -> Vec<Value> {
    (messages.iter())
        .map(|m| serde_json::from_str(m).unwrap())
        .collect()
}

#[test]
fn only_known_addresses_get_a_connection() {
    let kalshi = "wss://api.elections.kalshi.com/trade-api/ws/v2";
    assert!(Venue::Kalshi.allows(kalshi));
    assert!(!Venue::Polymarket.allows(kalshi));
    assert!(Venue::Kalshi.allows("ws://127.0.0.1:8080"));
    for url in [
        "ws://api.elections.kalshi.com/trade-api/ws/v2",
        "wss://api.elections.kalshi.com.example.org/trade-api/ws/v2",
        "ws://127.0.0.1:80@example.org",
    ] {
        assert!(!Venue::Kalshi.allows(url), "{url}");
    }
}

#[test]
fn polymarket_subscribes_in_parts_and_adds_new_markets() {
    let mut link = Link::new(Venue::Polymarket, true);
    let mut markets = names(5);
    let first = parsed(link.subscribe(&markets, 3));
    assert_eq!(
        first,
        [
            json!({"assets_ids": ["m0", "m1", "m2"], "type": "market", "custom_feature_enabled": true})
        ]
    );
    let second = parsed(link.subscribe(&markets, 3));
    assert_eq!(
        second,
        [
            json!({"assets_ids": ["m3", "m4"], "operation": "subscribe", "custom_feature_enabled": true})
        ]
    );
    assert!(link.subscribe(&markets, 3).is_empty());
    markets.push("new".into());
    assert_eq!(
        parsed(link.subscribe(&markets, 3))[0]["assets_ids"],
        json!(["new"])
    );
}

#[test]
fn kalshi_adds_markets_once_both_subscriptions_have_numbers() {
    let mut link = Link::new(Venue::Kalshi, false);
    let mut markets = names(2);
    let first = parsed(link.subscribe(&markets, 1));
    assert_eq!(
        first[0],
        json!({"id": 1, "cmd": "subscribe", "params": {
        "channels": ["orderbook_delta"], "market_tickers": ["m0", "m1"], "use_yes_price": true}})
    );
    assert_eq!(
        first[1],
        json!({"id": 2, "cmd": "subscribe", "params": {
        "channels": ["trade"], "market_tickers": ["m0", "m1"]}})
    );
    markets.push("new".into());
    let subscribed = |channel: &str, sid: u64| {
        json!({"type": "subscribed", "id": 1, "msg": {"channel": channel, "sid": sid}}).to_string()
    };
    link.read(&subscribed("orderbook_delta", 7), true, false)
        .unwrap();
    assert!(link.subscribe(&markets, 1).is_empty());
    link.read(&subscribed("trade", 8), true, false).unwrap();
    let added = parsed(link.subscribe(&markets, 1));
    for (update, (id, sid)) in added.iter().zip([(3, 7), (4, 8)]) {
        assert_eq!(
            *update,
            json!({"id": id, "cmd": "update_subscription", "params": {
            "sids": [sid], "market_tickers": ["new"], "action": "add_markets"}})
        );
    }
    assert_eq!(added.len(), 2);
}

#[test]
fn kalshi_counts_every_numbered_message_per_subscription() {
    // Without the lateness, book changes take a shorter way.
    for lag in [true, false] {
        let mut link = Link::new(Venue::Kalshi, false);
        let mut read = |kind: &str, sid: u64, seq: u64| {
            let head = format!(r#"{{"type":"{kind}","sid":{sid},"seq":{seq},"#);
            let text = head + r#""msg":{"market_ticker":"A"},"sending_ts_ms":9}"#;
            link.read(&text, true, lag)
        };
        assert_eq!(read("orderbook_snapshot", 1, 1).unwrap().books, ["A"]);
        read("trade", 2, 1).unwrap();
        read("ok", 1, 2).unwrap();
        let change = read("orderbook_delta", 1, 3).unwrap();
        assert_eq!(change.sent_ms, lag.then_some(9));
        assert!(read("market_lifecycle_v2", 3, 1).unwrap().announcement);
        read("trade", 2, 2).unwrap();
        let error = read("orderbook_delta", 1, 5).unwrap_err();
        assert_eq!(
            serde_json::to_value(error.downcast_ref::<Gap>().unwrap()).unwrap(),
            json!({"sid": 1, "expected": 4, "got": 5})
        );
    }
}

#[test]
fn kalshi_errors_and_unreadable_messages_end_the_connection() {
    let mut link = Link::new(Venue::Kalshi, false);
    let error = r#"{"id":1,"type":"error","msg":{"code":8,"msg":"Unknown channel"}}"#;
    let reported = link.read(error, true, true).unwrap_err().to_string();
    assert!(reported.contains("Unknown channel"), "{reported}");
    assert!(link.read("{", true, true).is_err());
}

#[test]
fn polymarket_messages_yield_books_announcements_and_send_times() {
    let mut link = Link::new(Venue::Polymarket, true);
    let books = r#"[{"event_type":"book","asset_id":"1","timestamp":"5"},{"event_type":"book","asset_id":"2"}]"#;
    let seen = link.read(books, true, true).unwrap();
    assert_eq!(
        (seen.books, seen.sent_ms),
        (vec!["1".into(), "2".into()], None)
    );
    let change = r#"{"market":"0x","price_changes":[],"timestamp":"1766789469958","event_type":"price_change"}"#;
    assert_eq!(
        link.read(change, true, true).unwrap().sent_ms,
        Some(1_766_789_469_958)
    );
    assert_eq!(link.read(change, true, false).unwrap(), Seen::default());
    let new = r#"{"id":"1","event_type":"new_market","tags":[]}"#;
    assert!(link.read(new, false, false).unwrap().announcement);
    assert!(
        !Link::new(Venue::Polymarket, false)
            .read(new, false, false)
            .unwrap()
            .announcement
    );
}
