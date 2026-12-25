use super::*;

fn entry(unknown: bool, last_seen: Option<SystemTime>) -> CachedPeer {
    CachedPeer {
        unknown,
        peer: Peer {
            id: i32::from(unknown),
            version: String::new(),
            version_short: String::new(),
            last_seen,
            city: None,
            country: None,
            latitude: None,
            longitude: None,
            node_type: 0,
        },
    }
}

#[test]
fn each_window_is_applied_to_the_same_snapshot_in_minutes() {
    let seen = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let peers = [entry(false, Some(seen)), entry(true, Some(seen))];
    let mut query = QueryParams {
        offline_timeout: 1,
        unknown_offline_timeout: 2,
        ..Default::default()
    };
    let at = |seconds| seen + Duration::from_secs(seconds);
    assert_eq!(visible_peers(&peers, &query, at(60)).len(), 2);
    let visible = visible_peers(&peers, &query, at(61));
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].id, 1);
    assert!(visible_peers(&peers, &query, at(121)).is_empty());

    query.offline_timeout = 3;
    query.unknown_offline_timeout = 1;
    let visible = visible_peers(&peers, &query, at(121));
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].id, 0);
}

#[test]
fn timeout_extremes_and_unavailable_timestamps() {
    let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let peers = [
        entry(false, None),
        entry(false, Some(UNIX_EPOCH)),
        entry(false, Some(now - Duration::from_secs(1))),
        entry(false, Some(now)),
        entry(false, Some(now + Duration::from_secs(1))),
    ];
    let mut query = QueryParams::default();
    assert_eq!(visible_peers(&peers, &query, now).len(), 1);
    query.offline_timeout = u64::MAX;
    assert_eq!(visible_peers(&peers, &query, now).len(), 2);
}

// REDIS_TEST_URL=redis://127.0.0.1:6390 cargo test -p exposed -- --ignored
#[actix_web::test]
#[ignore = "requires REDIS_TEST_URL pointing at a throwaway Redis"]
async fn peer_timeouts_apply_independently_on_refresh_and_cache_hits() {
    let con = redis::Client::open(std::env::var("REDIS_TEST_URL").unwrap())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut seed = con.clone();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut pipe = redis::pipe();
    for (id, state, age) in [
        ("recent", "online", 10),
        ("known", "online", 120),
        ("second", "online2", 120),
        ("unknown", "unknown", 120),
    ] {
        pipe.set_ex(format!("network.peer.{id}.mirana"), 0, 120)
            .set_ex(format!("peer.{state}.{id}"), "1.2.3", 120)
            .set_ex(format!("peer_info.{id}.city"), id, 120)
            .set_ex(format!("peer_info.{id}.last_seen"), now - age, 120);
    }
    // An identified peer takes precedence over a lingering unknown entry.
    pipe.set_ex("peer.unknown.second", "unknown", 120);
    pipe.query_async::<()>(&mut seed).await.unwrap();

    let app = actix_web::test::init_service(
        App::new()
            .app_data(Data::new(ServiceData {
                client: Data::new(Mutex::new(con)),
                caches: Mutex::new(HashMap::new()),
            }))
            .route("/peer", web::get().to(peer_handler)),
    )
    .await;

    for (known, unknown, expected) in [
        (1, 1, vec!["recent"]),
        (5, 1, vec!["known", "recent", "second"]),
        (1, 5, vec!["recent", "unknown"]),
        (1, 1, vec!["recent"]),
    ] {
        let uri =
            format!("/peer?network=main&offline_timeout={known}&unknown_offline_timeout={unknown}");
        let req = actix_web::test::TestRequest::get().uri(&uri).to_request();
        let peers: Vec<Peer> = actix_web::test::call_and_read_body_json(&app, req).await;
        let mut cities: Vec<_> = peers.iter().map(|p| p.city.as_deref().unwrap()).collect();
        cities.sort_unstable();
        assert_eq!(cities, expected, "{uri}");
        if known == 1 && unknown == 1 {
            // The wider request must use the original cached sighting.
            seed.set_ex::<_, _, ()>("peer_info.known.last_seen", now - 600, 120)
                .await
                .unwrap();
        }
    }
}
