use super::{
    LiveEnd, LivePollTiming, RecordingWait, SegmentMeter, SegmentShared, Track,
    refetch_live_playlist,
};
use crate::db::Db;
use crate::downloader::{DownloadSpec, RequestSpec};
use crate::recording::store::{Reconnect, spent};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const ID: &str = "live-poll";
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy, Debug)]
enum Reply {
    HeadersStall,
    BodyStall,
    Redirect,
    Unavailable,
    Invalid,
    Media,
    Cancel,
}

async fn ledger(limit: u32) -> TestResult<Db> {
    let db = Db::connect("sqlite::memory:").await?;
    db.insert_task(
        ID,
        "https://example.org/live.m3u8",
        "live.ts",
        "/tmp",
        1,
        0,
        "",
        "",
        "",
        1,
    )
    .await?;
    db.set_config("max_auto_retries", &limit.to_string())
        .await?;
    Ok(db)
}

async fn poll(
    db: &Db,
    reconnect: &Reconnect,
    replies: &[Reply],
) -> TestResult<Result<bool, LiveEnd>> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/live.m3u8", listener.local_addr()?);
    let shared = SegmentShared {
        client: reqwest::Client::builder().no_proxy().build()?,
        spec: Arc::new(DownloadSpec::new(RequestSpec::empty_get())),
        playlist_url: url.clone(),
        header_origin_url: url,
        cancel: CancellationToken::new(),
        task_id: ID.into(),
        db: db.clone(),
        sink: Arc::new(crate::NoopSink),
        key_cache: Default::default(),
        meter: SegmentMeter::new(crate::speed_limiter::SpeedLimiter::new(0)),
        progress: None,
    };
    let limit = Duration::from_secs(5);
    let clock = RecordingWait::new(limit).track(Track::Primary, limit, limit);
    clock.attempt_started()?;
    let timing = LivePollTiming {
        timeout: Duration::from_millis(300),
        retry_delay: Duration::from_millis(1),
    };
    let mut script = replies.iter();
    let serve = async {
        // Keep stalled sockets alive until the poll ends: dropping one would exercise EOF.
        let mut stalled = Vec::new();
        loop {
            let (stream, _) = listener.accept().await.expect("accept playlist request");
            let mut socket = BufReader::new(stream);
            let mut line = String::new();
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.expect("request line"), 0);
                if line == "\r\n" {
                    break;
                }
            }
            let reply = script.next().expect("unexpected playlist request");
            let (status, body) = match reply {
                Reply::HeadersStall => {
                    stalled.push(socket);
                    continue;
                }
                Reply::BodyStall => {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n#EXTM3U\n")
                        .await
                        .expect("partial playlist");
                    stalled.push(socket);
                    continue;
                }
                Reply::Cancel => {
                    shared.cancel.cancel();
                    stalled.push(socket);
                    continue;
                }
                Reply::Redirect => ("302 Found\r\nLocation: /redirected.m3u8", ""),
                Reply::Unavailable => ("503 Service Unavailable", ""),
                Reply::Invalid => ("200 OK", "not a playlist [net:timeout]"),
                Reply::Media => (
                    "200 OK",
                    "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\npart.ts\n#EXT-X-ENDLIST\n",
                ),
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.expect("reply");
        }
    };
    let result = tokio::select! {
        () = serve => unreachable!("server runs until poll completion"),
        result = refetch_live_playlist(&shared, reconnect, &clock, "video", timing) => result,
        _ = tokio::time::sleep(limit) => panic!("playlist retry did not terminate"),
    };
    assert!(
        script.as_slice().is_empty(),
        "unserved: {:?}",
        script.as_slice()
    );
    Ok(result.map(|(_, reopened)| reopened))
}

#[tokio::test]
async fn live_poll_timeout_requires_credit_before_reissue_and_after_restart() -> TestResult {
    use Reply::*;
    for stall in [HeadersStall, BodyStall] {
        for limit in [0, 1] {
            let db = ledger(limit).await?;
            let run = db.claim_run(ID, 1).await?;
            let session = Reconnect::start(&run, ID).await?;
            if limit == 0 {
                assert!(matches!(
                    poll(&run, &session, &[stall]).await?,
                    Err(LiveEnd::GaveUp(_))
                ));
            } else {
                assert!(matches!(
                    poll(&run, &session, &[stall, Media]).await?,
                    Ok(true)
                ));
            }
            assert_eq!(spent(&db, ID).await?.auto, limit);
            run.release_run().await?;

            let next = db.claim_run(ID, 2).await?;
            let resumed = Reconnect::start(&next, ID).await?;
            assert!(matches!(
                poll(&next, &resumed, &[Redirect, HeadersStall]).await?,
                Err(LiveEnd::GaveUp(_))
            ));
            assert_eq!(spent(&db, ID).await?.auto, limit);
            next.release_run().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn live_poll_status_parse_and_cancel_do_not_reopen_or_spend() -> TestResult {
    use Reply::*;
    let db = ledger(1).await?;
    let run = db.claim_run(ID, 1).await?;
    let session = Reconnect::start(&run, ID).await?;
    assert!(matches!(
        poll(&run, &session, &[Unavailable, Invalid, Media]).await?,
        Ok(false)
    ));
    assert!(matches!(
        poll(&run, &session, &[Cancel]).await?,
        Err(LiveEnd::Stopped)
    ));
    assert_eq!(spent(&db, ID).await?.auto, 0);
    run.release_run().await?;
    Ok(())
}

#[tokio::test]
async fn live_poll_only_charges_attempts_that_will_reopen() -> TestResult {
    use Reply::*;
    let db = ledger(3).await?;
    let run = db.claim_run(ID, 1).await?;
    let session = Reconnect::start(&run, ID).await?;
    assert!(matches!(
        poll(&run, &session, &[HeadersStall, BodyStall, HeadersStall]).await?,
        Err(LiveEnd::GaveUp(_))
    ));
    assert_eq!(spent(&db, ID).await?.auto, 2);
    run.release_run().await?;
    Ok(())
}
