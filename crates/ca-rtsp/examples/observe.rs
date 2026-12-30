//! Observe one RTSP source in the test process, without a worker or recording.
//! Only aggregate evidence leaves the process. Read the URL from stdin so it
//! never appears in process arguments. See tests/rtsp/README.md.

use std::io::{self, Write as _};
use std::sync::Arc;
use std::time::Duration;

use ca_codec::{
    h264::{self, nal},
    h265,
};
use ca_core::clock::{Clock as _, SystemClock};
use ca_core::codec::{CodecFamily, Kind};
use ca_core::source::{ResolvedPeer, SourceError, SourceFactory as _};
use ca_core::source_url::SourceUrl;
use ca_rtsp::RtspFactory;
use ca_testing::Harness;
use serde_json::json;

/// Annex B payload bytes for groups whose opening key picture was observed.
#[derive(Default)]
struct GopBytes {
    /// Largest group bounded by two observed key pictures.
    largest: Option<usize>,
    /// Bytes since the last key picture, including that picture.
    trailing: Option<usize>,
}

impl GopBytes {
    /// A key picture closes the previous group before contributing its own bytes.
    fn push(&mut self, key: bool, bytes: usize) {
        if key {
            self.largest = self.largest.max(self.trailing);
            self.trailing = Some(bytes);
        } else if let Some(total) = &mut self.trailing {
            *total = total.saturating_add(bytes);
        }
    }
}

/// Observe video in arrival order. Ignore the partial first GOP and report
/// the unfinished final group separately. Include both edges in silence limits.
async fn observe(harness: &mut Harness, seconds: u64) -> Result<serde_json::Value, &'static str> {
    let tracks = harness.tracks.tracks();
    let video = tracks
        .iter()
        .find(|t| t.codec().kind() == Kind::Video)
        .ok_or("no video")?;
    let audio = tracks.iter().find(|t| t.codec().kind() == Kind::Audio);
    let mut pictures = video.subscribe_frames();
    let mut sound = audio.map(|t| t.subscribe_frames());
    let family = video.codec().family();
    if !matches!(family, CodecFamily::H264 | CodecFamily::H265) {
        return Err("expected H.264 or H.265");
    }
    let start = SystemClock.now();
    let mut last = start;
    let mut key = start;
    let mut gap = Duration::ZERO;
    let mut key_gap = Duration::ZERO;
    let mut gop = GopBytes::default();
    let mut frames = 0u64;
    let mut audio_frames = 0u64;
    let mut keys = 0u64;
    let mut spacing = std::collections::BTreeSet::new();
    let mut last_index = 0;
    let mut sets = ParameterSets::default();
    let window = SystemClock.sleep(Duration::from_secs(seconds));
    tokio::pin!(window);
    loop {
        tokio::select! {
            // The harness holds tracks across source exit. Only the source
            // owns the clock sender, so draining reports also detects its
            // exit, even for a camera that never sends a sender report.
            report = harness.reports.recv() => {
                if report.is_none() {
                    return Err("source_ended");
                }
            }
            () = &mut window => break,
            frame = pictures.recv() => {
                let frame = frame.map_err(|_| "video closed or lagged")?;
                gap = gap.max(frame.arrival.duration_since(last));
                last = frame.arrival;
                let is_key = sets.inspect(family, &frame.payload, frame.keyframe);
                gop.push(is_key, frame.payload.len());
                if is_key {
                    key_gap = key_gap.max(last.duration_since(key));
                    key = last;
                    if keys > 0 {
                        spacing.insert(frames.saturating_sub(last_index));
                    }
                    last_index = frames;
                    keys = keys.saturating_add(1);
                }
                frames = frames.saturating_add(1);
            }
            result = async {
                match &mut sound {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                result.map_err(|_| "audio closed or lagged")?;
                audio_frames = audio_frames.saturating_add(1);
            }
        }
    }
    let end = SystemClock.now();
    let report = json!({
        "video": family.name(), "frames": frames,
        "audio": audio.map(|t| t.codec().family().name()), "audio_frames": audio_frames,
        "keys": keys, "spacing_frames": spacing,
        "trailing_gop_video_bytes": gop.trailing,
        "max_gop_video_bytes": gop.largest,
        "max_video_gap_ms": gap.max(end.duration_since(last)).as_millis(),
        "max_key_gap_ms": key_gap.max(end.duration_since(key)).as_millis(),
        "sps_changes": sets.sps_changes, "pps_changes": sets.pps_changes,
        "sizes": sets.sizes, "recovery_only": sets.recovery_only,
        "flag_disagreements": sets.disagreements,
    });
    Ok(report)
}

/// H.264 and H.265 parameter sets and recovery evidence from the actual Annex B frames.
#[derive(Default)]
struct ParameterSets {
    /// Last sequence parameter set.
    sps: Vec<u8>,
    /// Last picture parameter set.
    pps: Vec<u8>,
    /// Changes after the first SPS.
    sps_changes: usize,
    /// Changes after the first PPS.
    pps_changes: usize,
    /// Dimensions from distinct SPS units.
    sizes: std::collections::BTreeSet<(u32, u32)>,
    /// Recovery points without IDR or IRAP.
    recovery_only: usize,
    /// Differences between the source and decision 12.
    disagreements: usize,
}

impl ParameterSets {
    /// Count IDR and IRAP directly (H.264 and H.265 Table 7-1).
    fn inspect(&mut self, family: CodecFamily, payload: &[u8], flagged: bool) -> bool {
        let mut key = false;
        let mut recovery = false;
        for unit in nal::annex_b_units(payload) {
            let (sps, pps) = if family == CodecFamily::H265 {
                let kind = h265::nal::unit_type(unit);
                key |= kind.is_some_and(h265::nal::is_irap);
                recovery |=
                    kind == Some(h265::nal::PREFIX_SEI_NUT) && h265::has_recovery_point(unit);
                (
                    kind == Some(h265::nal::SPS_NUT),
                    kind == Some(h265::nal::PPS_NUT),
                )
            } else {
                let kind = unit.first().copied().map(nal::nal_type);
                key |= kind == Some(nal::NAL_IDR);
                recovery |= kind == Some(nal::NAL_SEI) && h264::has_recovery_point(unit);
                (kind == Some(nal::NAL_SPS), kind == Some(nal::NAL_PPS))
            };
            if sps && unit != self.sps {
                self.sps_changes = self
                    .sps_changes
                    .saturating_add(usize::from(!self.sps.is_empty()));
                self.sps = unit.to_vec();
                let size = if family == CodecFamily::H265 {
                    h265::parse_sps(unit).ok().map(|i| (i.width, i.height))
                } else {
                    h264::parse_sps(unit).ok().map(|i| (i.width, i.height))
                };
                if let Some(size) = size {
                    self.sizes.insert(size);
                }
            }
            if pps && unit != self.pps {
                self.pps_changes = self
                    .pps_changes
                    .saturating_add(usize::from(!self.pps.is_empty()));
                self.pps = unit.to_vec();
            }
        }
        self.recovery_only = self
            .recovery_only
            .saturating_add(usize::from(recovery && !key));
        self.disagreements = self
            .disagreements
            .saturating_add(usize::from(flagged != key));
        key
    }
}

/// Resolve the host and port together so bracketed IPv6 literals parse as
/// socket addresses. Keep the original host for the RTSP session.
async fn resolve(url: &SourceUrl, default: u16) -> Result<ResolvedPeer, &'static str> {
    let host = url.host();
    let port = url.port().unwrap_or(default);
    let addrs = tokio::net::lookup_host(format!("{host}:{port}"))
        .await
        .map_err(|_| "resolution failed")?
        .collect();
    Ok(ResolvedPeer {
        host: host.to_owned(),
        addrs,
    })
}

/// Run a single bounded observation with normal certificate verification.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), &'static str> {
    let mut args = std::env::args().skip(1);
    let transport = args.next().ok_or("expected tcp or udp")?;
    let seconds = args
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|n| (1..=3600).contains(n))
        .ok_or("expected 1..3600 seconds")?;
    let mut input = String::new();
    io::stdin()
        .read_line(&mut input)
        .map_err(|_| "cannot read URL")?;
    let url = SourceUrl::parse(input.trim()).map_err(|_| "invalid URL")?;
    let default = RtspFactory
        .default_port(url.scheme())
        .ok_or("expected rtsp or rtsps")?;
    let options = match (url.scheme(), transport.as_str()) {
        ("rtsps", "tcp") => json!({}),
        ("rtsp", "tcp" | "udp") => json!({"transport":transport}),
        _ => return Err("invalid transport"),
    };
    let source = RtspFactory
        .validate(&url, &options)
        .map_err(|_| "invalid source")?;
    let peer = resolve(&url, default).await?;
    let mut harness = Harness::start(source.as_ref(), peer, Arc::new(SystemClock));
    if !harness.wait_ready().await {
        return Err(harness.finish().await.code());
    }
    let result = observe(&mut harness, seconds).await;
    harness.cancel();
    let exit = harness.finish().await;
    let report = completed(&url, result, &exit)?;
    writeln!(io::stdout(), "{report}").map_err(|_| "report write failed")
}

/// A disconnect may still be tearing down when the timer expires. Publish
/// only if the RTSP source confirms our cancellation, applying the same
/// URL scrubbing as the source (even a short query can match the reason).
fn completed(
    url: &SourceUrl,
    result: Result<serde_json::Value, &'static str>,
    exit: &SourceError,
) -> Result<serde_json::Value, &'static str> {
    if *exit != SourceError::Ended("cancelled".into()).scrubbed(url) {
        return Err(exit.code());
    }
    result
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::arithmetic_side_effects,
        clippy::missing_docs_in_private_items,
        reason = "test code"
    )]

    use super::*;

    #[test]
    fn gop_bytes_exclude_the_partial_group_before_the_first_key() {
        let mut gop = GopBytes::default();
        gop.push(false, 1000);
        assert_eq!((gop.largest, gop.trailing), (None, None));
        gop.push(true, 19);
        gop.push(false, 7);
        assert_eq!((gop.largest, gop.trailing), (None, Some(26)));
        gop.push(true, 11);
        assert_eq!((gop.largest, gop.trailing), (Some(26), Some(11)));
    }

    #[test]
    fn largest_complete_gop_excludes_the_unfinished_tail() {
        let mut gop = GopBytes::default();
        for (key, bytes) in [
            (true, 3),
            (true, 11),
            (false, 5),
            (false, 7),
            (true, 9),
            (true, 31),
            (false, 13),
        ] {
            gop.push(key, bytes);
        }
        // Complete groups weigh 3, 23 and 9 bytes. The open group already exceeds all three.
        assert_eq!((gop.largest, gop.trailing), (Some(23), Some(44)));
    }

    #[test]
    fn camera_exit_during_teardown_invalidates_a_finished_report() {
        let url = SourceUrl::parse("rtsp://localhost/example?c").unwrap();
        let closed = SourceError::Ended("the camera closed the session".into()).scrubbed(&url);
        assert_eq!(completed(&url, Ok(json!({})), &closed), Err("source_ended"));
        let cancel = SourceError::Ended("cancelled".into()).scrubbed(&url);
        assert_eq!(completed(&url, Ok(json!({})), &cancel), Ok(json!({})));
    }

    #[tokio::test]
    async fn ipv6_literal_resolves_with_explicit_or_default_port_rfc3986_3_2_2() {
        for (input, port) in [
            ("rtsp://[::1]/stream", 554),
            ("rtsp://[::1]:8554/stream", 8554),
        ] {
            let url = SourceUrl::parse(input).unwrap();
            let peer = resolve(&url, 554).await.unwrap();
            assert_eq!(peer.host, "[::1]");
            assert_eq!(
                peer.addrs,
                [std::net::SocketAddr::from((
                    std::net::Ipv6Addr::LOCALHOST,
                    port
                ))]
            );
        }
    }

    #[tokio::test]
    async fn camera_hangup_does_not_count_as_silence_after_play() {
        let camera = ca_testing::FakeCamera::start(
            ca_testing::CameraConfig {
                packets_before_close: Some(8),
                ..Default::default()
            },
            Arc::new(SystemClock),
        )
        .await
        .unwrap();
        let url = SourceUrl::parse(&camera.url()).unwrap();
        let source = RtspFactory.validate(&url, &json!({})).unwrap();
        let peer = ResolvedPeer {
            host: url.host().to_owned(),
            addrs: vec![camera.addr()],
        };
        let mut harness = Harness::start(source.as_ref(), peer, Arc::new(SystemClock));
        assert!(harness.wait_ready().await);
        assert_eq!(observe(&mut harness, 4).await, Err("source_ended"));
        assert_eq!(harness.finish().await.code(), "source_ended");
        camera.stop().await;
    }

    #[test]
    fn recovery_without_idr_is_not_a_cut_h264_d_2_7() {
        let mut sets = ParameterSets::default();
        let recovery = [0, 0, 0, 1, 6, 6, 1, 0xc4, 0x80, 0, 0, 0, 1, 0x41, 1];
        assert!(!sets.inspect(CodecFamily::H264, &recovery, true));
        assert_eq!((sets.recovery_only, sets.disagreements), (1, 1));
    }

    #[test]
    fn repeated_pps_is_not_a_change_h264_7_3_2_2() {
        let mut sets = ParameterSets::default();
        for byte in [1, 1, 2] {
            sets.inspect(CodecFamily::H264, &[0, 0, 0, 1, 0x68, byte], false);
        }
        assert_eq!(sets.pps_changes, 1);
    }
}
