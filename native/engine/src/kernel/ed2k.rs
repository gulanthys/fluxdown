//! Consume complete eD2K parts, never unverified wire fragments. A restored part
//! carries the host's durable bytes, not a peer's claim or a saved completion bit.
use std::io::{self, ErrorKind};

use futures_util::{Stream, StreamExt};

use super::execution::{Member, Permit};
use crate::ed2k::{
    hash::{MD4_EMPTY, PART_SIZE, hash_part, is_single_block, normalize_hashset, part_span},
    link::parse_ed2k_link,
};

#[derive(Clone, Copy)]
pub(super) enum Origin {
    Peer,
    Restored,
}

pub(super) struct Part<B> {
    pub member: Member,
    pub index: usize,
    pub origin: Origin,
    pub bytes: B,
}

/// The stream belongs to this attempt, not the shared peer service. It can supply
/// parts in any order. EOF must account for the entire authorized interval.
pub(super) async fn execute<B: AsRef<[u8]>>(
    mut permit: Permit<'_>,
    url: &str,
    hashset: &[[u8; 16]],
    parts: impl Stream<Item = io::Result<Part<B>>>,
) -> io::Result<()> {
    permit.check()?;
    let link = parse_ed2k_link(url)
        .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "invalid eD2K file link"))?;
    let total = link.total_bytes;
    let span = permit.span();
    if span.end > total {
        return Err(ErrorKind::InvalidInput.into());
    }
    if total == 0 && link.root_hash != MD4_EMPTY {
        return Err(ErrorKind::InvalidData.into());
    }
    let hashes = if hashset.is_empty() && is_single_block(total, PART_SIZE) {
        vec![link.root_hash]
    } else {
        normalize_hashset(hashset, &link.root_hash, total, PART_SIZE)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "invalid eD2K hashset"))?
    };
    let mut covered = vec![false; hashes.len()];
    let mut remaining = span.end - span.start;
    let cancel = permit.cancellation();
    tokio::pin!(parts);
    loop {
        let next = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(ErrorKind::Interrupted.into()),
            next = parts.next() => next,
        };
        permit.check()?;
        let Some(part) = next else {
            return if remaining == 0 {
                Ok(())
            } else {
                Err(ErrorKind::UnexpectedEof.into())
            };
        };
        let part = part?;
        if part.member != permit.member() {
            return Err(ErrorKind::InvalidData.into());
        }
        let expected = hashes.get(part.index).ok_or(ErrorKind::InvalidData)?;
        if covered[part.index] {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let index = u64::try_from(part.index).map_err(io::Error::other)?;
        let (start, end) = part_span(index, total, PART_SIZE);
        let from = start.max(span.start);
        let to = end.min(span.end);
        let bytes = part.bytes.as_ref();
        if (from >= to && total != 0)
            || bytes.len() != usize::try_from(end - start).map_err(io::Error::other)?
            || hash_part(bytes) != *expected
        {
            return Err(ErrorKind::InvalidData.into());
        }
        // Even a partially resumed range needs the MD4 of the *whole* part.
        // Only the intersection may be handed off; a failed emit ends the attempt.
        permit.check()?;
        if matches!(part.origin, Origin::Peer) {
            let first = usize::try_from(from - start).map_err(io::Error::other)?;
            let last = usize::try_from(to - start).map_err(io::Error::other)?;
            permit.emit(from, &bytes[first..last])?;
        }
        covered[part.index] = true;
        remaining -= to - from;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ed2k::hash::compute_root;
    use futures_util::stream;
    use std::ops::Range;
    use tokio_util::sync::CancellationToken;

    const MEMBER: Member = Member {
        generation: 7,
        index: 2,
    };
    const ABC: &str = "ED2K://|file|a%20b|3|A448017AAF21D8525FC10AE87AA6729D|h=AICH|/";

    fn link(size: u64, root: [u8; 16]) -> String {
        format!("ed2k://|file|data.bin|{size}|{}|/", hex::encode(root))
    }

    fn peer(index: usize, bytes: &[u8]) -> Part<&[u8]> {
        Part {
            member: MEMBER,
            index,
            origin: Origin::Peer,
            bytes,
        }
    }

    async fn transfer<'a>(
        url: &str,
        span: Range<u64>,
        hashes: &[[u8; 16]],
        parts: impl IntoIterator<Item = Part<&'a [u8]>>,
        output: &mut Vec<(u64, Vec<u8>)>,
    ) -> io::Result<()> {
        let cancel = CancellationToken::new();
        let mut sink = |member: Member, offset: u64, bytes: &[u8]| {
            assert_eq!(member, MEMBER);
            output.push((offset, bytes.to_vec()));
            Ok(())
        };
        let permit = Permit::new(MEMBER, span, &cancel, &mut sink)?;
        execute(permit, url, hashes, stream::iter(parts.into_iter().map(Ok))).await
    }

    #[tokio::test]
    async fn verifies_whole_part_before_slicing_a_resumed_span() -> io::Result<()> {
        let mut out = Vec::new();
        for invalid in [
            peer(0, b"xbc"),
            peer(0, b"bc"),
            peer(0, b"abcd"),
            peer(usize::MAX, b"abc"),
            Part {
                member: Member {
                    generation: 6,
                    ..MEMBER
                },
                ..peer(0, b"abc")
            },
        ] {
            assert_eq!(
                transfer(ABC, 1..3, &[], [invalid], &mut out)
                    .await
                    .err()
                    .map(|e| e.kind()),
                Some(ErrorKind::InvalidData)
            );
        }
        assert!(out.is_empty());
        transfer(ABC, 1..3, &[], [peer(0, b"abc")], &mut out).await?;
        assert_eq!(out, [(1, b"bc".to_vec())]);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_invalid_links_sizes_hashsets_and_missing_parts() -> io::Result<()> {
        let mut out = Vec::new();
        let empty = link(0, MD4_EMPTY);
        transfer(&empty, 0..0, &[], [], &mut out).await?;
        assert!(
            transfer(&link(0, [0; 16]), 0..0, &[], [], &mut out)
                .await
                .is_err()
        );
        assert!(
            transfer(
                "ed2k://|server|bad|/",
                0..3,
                &[],
                [peer(0, b"abc")],
                &mut out
            )
            .await
            .is_err()
        );
        assert!(
            transfer(ABC, 0..4, &[], [peer(0, b"abc")], &mut out)
                .await
                .is_err()
        );
        assert!(
            transfer(ABC, 0..3, &[hash_part(b"xyz")], [peer(0, b"abc")], &mut out)
                .await
                .is_err()
        );
        assert_eq!(
            transfer(ABC, 0..3, &[], [], &mut out)
                .await
                .err()
                .map(|e| e.kind()),
            Some(ErrorKind::UnexpectedEof)
        );
        assert!(out.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn rehashes_durable_parts_and_emits_only_the_short_tail() -> io::Result<()> {
        let first = vec![0x71; PART_SIZE as usize];
        let tail = b"end";
        let hashes = [hash_part(&first), hash_part(tail)];
        let size = PART_SIZE + 3;
        let url = link(size, compute_root(&hashes));
        let mut out = Vec::new();
        let restored = Part {
            origin: Origin::Restored,
            ..peer(0, &first)
        };
        transfer(&url, 0..size, &hashes, [peer(1, tail), restored], &mut out).await?;
        assert_eq!(out, [(PART_SIZE, tail.to_vec())]);
        out.clear();
        let corrupt = Part {
            origin: Origin::Restored,
            ..peer(1, b"bad")
        };
        assert_eq!(
            transfer(&url, PART_SIZE..size, &hashes, [corrupt], &mut out)
                .await
                .err()
                .map(|e| e.kind()),
            Some(ErrorKind::InvalidData)
        );
        assert!(
            transfer(
                &url,
                PART_SIZE..size,
                &[hashes[1], hashes[0]],
                [peer(1, tail)],
                &mut out
            )
            .await
            .is_err()
        );
        assert!(
            transfer(&url, 0..PART_SIZE, &hashes, [peer(1, tail)], &mut out)
                .await
                .is_err()
        );
        assert!(out.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn phantom_tail_is_hash_input_not_a_downloadable_part() -> io::Result<()> {
        let data = vec![0x2a; PART_SIZE as usize];
        let real = hash_part(&data);
        let hashes = [real, MD4_EMPTY];
        let url = link(PART_SIZE, compute_root(&hashes));
        let span = PART_SIZE - 2..PART_SIZE;
        let mut out = Vec::new();
        for set in [&hashes[..1], &hashes[..]] {
            transfer(&url, span.clone(), set, [peer(0, &data)], &mut out).await?;
        }
        assert_eq!(
            out,
            [(span.start, vec![0x2a; 2]), (span.start, vec![0x2a; 2])]
        );
        out.clear();
        assert!(
            transfer(&url, span.clone(), &[], [peer(0, &data)], &mut out)
                .await
                .is_err()
        );
        assert!(
            transfer(
                &url,
                span.clone(),
                &[real, real],
                [peer(0, &data)],
                &mut out
            )
            .await
            .is_err()
        );
        assert_eq!(
            transfer(&url, span, &hashes, [peer(1, b"")], &mut out)
                .await
                .err()
                .map(|e| e.kind()),
            Some(ErrorKind::InvalidData)
        );
        assert!(out.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_peer_or_restored_coverage_cannot_replay_bytes() {
        for origin in [Origin::Peer, Origin::Restored] {
            let mut out = Vec::new();
            let first = Part {
                origin,
                ..peer(0, b"abc")
            };
            assert_eq!(
                transfer(ABC, 0..3, &[], [first, peer(0, b"abc")], &mut out)
                    .await
                    .err()
                    .map(|e| e.kind()),
                Some(ErrorKind::AlreadyExists)
            );
            if matches!(origin, Origin::Peer) {
                assert_eq!(out, [(0, b"abc".to_vec())]);
            } else {
                assert!(out.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn cancellation_interrupts_a_pending_source_and_partial_handoff() -> io::Result<()> {
        let cancel = CancellationToken::new();
        let mut sink =
            |_: Member, _: u64, _: &[u8]| -> io::Result<()> { panic!("no part arrived") };
        let permit = Permit::new(MEMBER, 0..3, &cancel, &mut sink)?;
        let pending = stream::poll_fn(|cx| {
            if cancel.is_cancelled() {
                return std::task::Poll::Ready(None::<io::Result<Part<&[u8]>>>);
            }
            cancel.cancel();
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        });
        assert_eq!(
            execute(permit, ABC, &[], pending)
                .await
                .err()
                .map(|e| e.kind()),
            Some(ErrorKind::Interrupted)
        );

        let cancel = CancellationToken::new();
        let data = vec![7; 128 * 1024];
        let size = data.len() as u64;
        let mut accepted = 0;
        let mut sink = |_: Member, offset: u64, bytes: &[u8]| {
            assert_eq!(offset, 0);
            accepted += bytes.len();
            cancel.cancel();
            Ok(())
        };
        let permit = Permit::new(MEMBER, 0..size, &cancel, &mut sink)?;
        let source = stream::iter([Ok(peer(0, &data))]);
        assert_eq!(
            execute(permit, &link(size, hash_part(&data)), &[], source)
                .await
                .err()
                .map(|e| e.kind()),
            Some(ErrorKind::Interrupted)
        );
        assert_eq!(accepted, 64 * 1024);
        Ok(())
    }

    #[tokio::test]
    async fn preserves_transport_and_sink_errors() -> io::Result<()> {
        let cancel = CancellationToken::new();
        let mut sink =
            |_: Member, _: u64, _: &[u8]| -> io::Result<()> { Err(ErrorKind::WriteZero.into()) };
        let permit = Permit::new(MEMBER, 0..3, &cancel, &mut sink)?;
        let source = stream::iter([Err::<Part<&[u8]>, _>(ErrorKind::ConnectionReset.into())]);
        assert_eq!(
            execute(permit, ABC, &[], source)
                .await
                .err()
                .map(|e| e.kind()),
            Some(ErrorKind::ConnectionReset)
        );
        let permit = Permit::new(MEMBER, 0..3, &cancel, &mut sink)?;
        assert_eq!(
            execute(permit, ABC, &[], stream::iter([Ok(peer(0, b"abc"))]))
                .await
                .err()
                .map(|e| e.kind()),
            Some(ErrorKind::WriteZero)
        );
        Ok(())
    }
}
