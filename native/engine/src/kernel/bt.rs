//! Handoff from the torrent verifier, not a peer-wire block receiver. The source
//! must preserve the info hash and generation from the original piece request.
use std::io;

use super::execution::{Member, Permit};
use crate::bt_task_files::TorrentLayout;

pub(super) struct Pieces<'a, 'sink> {
    layout: &'a TorrentLayout,
    generation: u64,
    selected: &'a mut [Permit<'sink>],
}

impl<'a, 'sink> Pieces<'a, 'sink> {
    /// One permit per selected member, in original torrent index order (including
    /// padding in the numbering). An absent permit never means “select all”.
    pub(super) fn new(
        layout: &'a TorrentLayout,
        selected: &'a mut [Permit<'sink>],
    ) -> io::Result<Self> {
        let generation = selected
            .first()
            .ok_or(io::ErrorKind::InvalidInput)?
            .member()
            .generation;
        if layout.piece_length == 0 || layout.info_hash.is_empty() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // File ends must be monotone for sparse, out-of-order lookups. A gap
        // between files is legal: v2 aligns files in physical piece space.
        let mut end = 0;
        for file in &layout.files {
            if file.offset < end {
                return Err(io::ErrorKind::InvalidData.into());
            }
            end = file
                .offset
                .checked_add(file.size)
                .ok_or(io::ErrorKind::InvalidData)?;
        }
        let mut previous = None;
        for permit in selected.iter() {
            permit.check()?;
            let member = permit.member();
            let file = layout
                .files
                .get(member.index as usize)
                .ok_or(io::ErrorKind::InvalidInput)?;
            if member.generation != generation
                || previous.is_some_and(|index| index >= member.index)
                || file.padding
                || permit.span().end > file.size
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            previous = Some(member.index);
        }
        Ok(Self {
            layout,
            generation,
            selected,
        })
    }

    /// Only whole, verified pieces enter here. The host sink owns duplicate and
    /// stale coverage checks, including coverage accepted before this handoff.
    pub(super) fn emit_verified(
        &mut self,
        info_hash: &str,
        generation: u64,
        index: u32,
        bytes: &[u8],
    ) -> io::Result<()> {
        if generation != self.generation || info_hash != self.layout.info_hash {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let start = u64::from(index)
            .checked_mul(self.layout.piece_length)
            .ok_or(io::ErrorKind::InvalidData)?;
        let limit = start.saturating_add(self.layout.piece_length);
        let files = &self.layout.files;
        let upper = files.partition_point(|file| file.offset < limit);
        let last = files[..upper].last().ok_or(io::ErrorKind::InvalidData)?;
        let end = limit.min(last.offset + last.size);
        // Explicit BEP 47 padding contributes to piece length. For an implicit
        // v2 gap, accept a short payload or the verifier's full physical frame.
        let length = u64::try_from(bytes.len()).map_err(io::Error::other)?;
        if end <= start
            || (length != end - start && !(upper < files.len() && length == limit - start))
        {
            return Err(io::ErrorKind::InvalidData.into());
        }

        let first = self.selected.partition_point(|permit| {
            files[permit.member().index as usize].offset + permit.span().end <= start
        });
        for permit in &mut self.selected[first..] {
            let Member { index, .. } = permit.member();
            let file = &files[index as usize];
            if file.offset >= end {
                break;
            }
            let span = permit.span();
            let from = start.max(file.offset + span.start);
            let to = end.min(file.offset + span.end);
            if from < to {
                // Both slice indices are bounded by the checked frame length.
                let data = &bytes[(from - start) as usize..(to - start) as usize];
                permit.emit(from - file.offset, data)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bt_task_files::layout_from_torrent_bytes;
    use sha1::{Digest, Sha1};
    use tokio_util::sync::CancellationToken;

    const SIZE: usize = 16_384;
    const GENERATION: u64 = 7;

    fn member(index: u32) -> Member {
        Member {
            generation: GENERATION,
            index,
        }
    }

    fn fixture() -> (TorrentLayout, Vec<u8>) {
        let mut data = vec![b'-'; SIZE + 4];
        data[..10].copy_from_slice(b"abc\0\0defgh");
        data[SIZE - 2..].copy_from_slice(b"ijwxyz");
        let mut torrent = b"d4:infod5:filesl\
            d6:lengthi3e4:pathl1:aee\
            d4:attr1:p6:lengthi2e4:pathl4:.pad1:2ee\
            d6:lengthi3e4:pathl1:bee\
            d6:lengthi16380e4:pathl1:ceee\
            4:name1:t12:piece lengthi16384e6:pieces40:"
            .to_vec();
        for piece in data.chunks(SIZE) {
            torrent.extend_from_slice(&Sha1::digest(piece));
        }
        torrent.extend_from_slice(b"ee");
        (
            layout_from_torrent_bytes(&torrent).expect("multi-file torrent"),
            data,
        )
    }

    #[test]
    fn out_of_order_pieces_preserve_physical_gaps_and_member_spans() -> io::Result<()> {
        let (layout, data) = fixture();
        let cancel = CancellationToken::new();
        let mut a = Vec::new();
        let mut c = Vec::new();
        let mut first = |id: Member, offset: u64, bytes: &[u8]| {
            a.push((id, offset, bytes.to_vec()));
            Ok(())
        };
        let mut last = |id: Member, offset: u64, bytes: &[u8]| {
            c.push((id, offset, bytes.to_vec()));
            Ok(())
        };
        let mut selected = [
            Permit::new(member(0), 1..3, &cancel, &mut first)?,
            Permit::new(member(3), 1..16379, &cancel, &mut last)?,
        ];
        let mut pieces = Pieces::new(&layout, &mut selected)?;
        pieces.emit_verified(&layout.info_hash, GENERATION, 1, &data[SIZE..])?;
        pieces.emit_verified(&layout.info_hash, GENERATION, 0, &data[..SIZE])?;
        assert_eq!(a, [(member(0), 1, b"bc".to_vec())]);
        assert_eq!(
            c,
            [
                (member(3), 16376, b"wxy".to_vec()),
                (member(3), 1, data[9..SIZE].to_vec())
            ]
        );
        Ok(())
    }

    #[test]
    fn invalid_or_delayed_frames_never_reach_sink() -> io::Result<()> {
        let (layout, data) = fixture();
        let cancel = CancellationToken::new();
        let mut reject =
            |_: Member, _: u64, _: &[u8]| -> io::Result<()> { panic!("unauthorized handoff") };
        let mut selected = [Permit::new(member(3), 0..16380, &cancel, &mut reject)?];
        let mut pieces = Pieces::new(&layout, &mut selected)?;
        let hash = layout.info_hash.as_str();
        for (source, generation, index, bytes) in [
            ("other", GENERATION, 0, &data[..SIZE]),
            (hash, GENERATION - 1, 0, &data[..SIZE]),
            (hash, GENERATION, 0, &data[..SIZE - 1]),
            (hash, GENERATION, 0, &data[..SIZE + 1]),
            (hash, GENERATION, 1, &data[SIZE..SIZE + 3]),
            (hash, GENERATION, 1, &data[SIZE - 1..]),
            (hash, GENERATION, u32::MAX, &data[..SIZE]),
        ] {
            assert_eq!(
                pieces
                    .emit_verified(source, generation, index, bytes)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
        cancel.cancel();
        assert_eq!(
            pieces
                .emit_verified(hash, GENERATION, 1, &data[SIZE..])
                .unwrap_err()
                .kind(),
            io::ErrorKind::Interrupted
        );
        Ok(())
    }

    #[test]
    fn rejects_padding_invalid_spans_and_ambiguous_authority() -> io::Result<()> {
        let (layout, _) = fixture();
        let cancel = CancellationToken::new();
        for (id, end) in [
            (member(1), 2),
            (member(4), 1),
            (member(3), 16381),
            (member(0), 3),
            (
                Member {
                    generation: GENERATION + 1,
                    index: 3,
                },
                1,
            ),
        ] {
            let mut first =
                |_: Member, _: u64, _: &[u8]| -> io::Result<()> { panic!("invalid selection") };
            let mut second =
                |_: Member, _: u64, _: &[u8]| -> io::Result<()> { panic!("invalid selection") };
            let mut selected = [
                Permit::new(member(0), 0..3, &cancel, &mut first)?,
                Permit::new(id, 0..end, &cancel, &mut second)?,
            ];
            assert!(
                matches!(Pieces::new(&layout, &mut selected), Err(e) if e.kind() == io::ErrorKind::InvalidInput)
            );
        }
        Ok(())
    }

    #[test]
    fn implicit_alignment_is_not_part_of_either_member() -> io::Result<()> {
        use crate::bt_task_files::TorrentFileFact;

        // v2 layout facts: no padding member, second file starts at piece 1.
        let layout = TorrentLayout {
            info_hash: "1234567890abcdef1234567890abcdef12345678".into(),
            piece_length: SIZE as u64,
            files: vec![
                TorrentFileFact {
                    size: 3,
                    ..Default::default()
                },
                TorrentFileFact {
                    offset: SIZE as u64,
                    size: 4,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let cancel = CancellationToken::new();
        let mut received = Vec::new();
        let mut sink = |id: Member, offset: u64, bytes: &[u8]| {
            received.push((id, offset, bytes.to_vec()));
            Ok(())
        };
        let mut selected = [Permit::new(member(1), 0..4, &cancel, &mut sink)?];
        let mut pieces = Pieces::new(&layout, &mut selected)?;
        pieces.emit_verified(&layout.info_hash, GENERATION, 0, b"abc")?;
        let mut aligned = vec![0; SIZE];
        aligned[..3].copy_from_slice(b"abc");
        pieces.emit_verified(&layout.info_hash, GENERATION, 0, &aligned)?;
        pieces.emit_verified(&layout.info_hash, GENERATION, 1, b"wxyz")?;
        assert_eq!(received, [(member(1), 0, b"wxyz".to_vec())]);
        Ok(())
    }

    #[test]
    fn duplicate_sink_error_stops_before_next_member() -> io::Result<()> {
        let (layout, data) = fixture();
        let cancel = CancellationToken::new();
        let mut accepted = None;
        let mut first = |_: Member, offset: u64, bytes: &[u8]| {
            if accepted.is_some() {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            accepted = Some((offset, bytes.to_vec()));
            Ok(())
        };
        let mut calls = 0;
        let mut last = |_: Member, _: u64, _: &[u8]| {
            calls += 1;
            Ok(())
        };
        let mut selected = [
            Permit::new(member(0), 0..3, &cancel, &mut first)?,
            Permit::new(member(3), 0..16380, &cancel, &mut last)?,
        ];
        let mut pieces = Pieces::new(&layout, &mut selected)?;
        pieces.emit_verified(&layout.info_hash, GENERATION, 0, &data[..SIZE])?;
        let err = pieces
            .emit_verified(&layout.info_hash, GENERATION, 0, &data[..SIZE])
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(accepted, Some((0, b"abc".to_vec())));
        assert_eq!(calls, 1);
        Ok(())
    }

    #[test]
    fn cancellation_during_split_stops_next_member() -> io::Result<()> {
        let (layout, data) = fixture();
        let cancel = CancellationToken::new();
        let mut first = |_: Member, _: u64, bytes: &[u8]| {
            assert_eq!(bytes, b"abc");
            cancel.cancel();
            Ok(())
        };
        let mut last =
            |_: Member, _: u64, _: &[u8]| -> io::Result<()> { panic!("cancelled member") };
        let mut selected = [
            Permit::new(member(0), 0..3, &cancel, &mut first)?,
            Permit::new(member(3), 0..16380, &cancel, &mut last)?,
        ];
        let mut pieces = Pieces::new(&layout, &mut selected)?;
        let err = pieces
            .emit_verified(&layout.info_hash, GENERATION, 0, &data[..SIZE])
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Interrupted);
        Ok(())
    }
}
