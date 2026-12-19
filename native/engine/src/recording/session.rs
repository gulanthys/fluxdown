//! Framing evidence for one decrypted HLS media segment, never its separate MAP.
//! This is not a codec probe: an unbounded video PES has no declared end, and
//! sample sizes inherited from the initialization segment are not available here.

use std::collections::BTreeMap;
use std::io;
use std::ops::Range;

pub(crate) fn validate_unit(data: &[u8]) -> io::Result<()> {
    let valid = match data.first() {
        Some(0x47) => transport_stream(data),
        Some(0xff | 0x0b | b'I') => packed_audio(data),
        _ => fragmented_mp4(data),
    };
    valid.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid HLS media segment"))
}

// A PES header may itself straddle packets. Count only payload on the same PID;
// PSI, adaptation fields and null packets cannot complete a short PES.
#[derive(Default)]
struct Pes {
    header: [u8; 9],
    bytes: usize,
}

impl Pes {
    fn append(&mut self, payload: &[u8]) {
        if self.bytes < self.header.len() {
            let n = payload.len().min(self.header.len() - self.bytes);
            self.header[self.bytes..self.bytes + n].copy_from_slice(&payload[..n]);
        }
        self.bytes += payload.len();
    }

    fn media(&self) -> Option<bool> {
        let [a, b, c, id, hi, lo, marker, flags, extra] = self.header;
        if [a, b, c] != [0, 0, 1] || !matches!(id, 0xbd | 0xc0..=0xef | 0xfd) {
            return Some(false);
        }
        let length = usize::from(u16::from_be_bytes([hi, lo]));
        let timing = match flags >> 6 {
            0 => 0,
            2 => 5,
            3 => 10,
            _ => return None,
        };
        let complete = if length == 0 {
            matches!(id, 0xe0..=0xef)
        } else {
            self.bytes == 6 + length
        };
        (complete
            && marker & 0xc0 == 0x80
            && extra >= timing
            && self.bytes > 9 + usize::from(extra))
        .then_some(true)
    }
}

fn transport_stream(data: &[u8]) -> Option<()> {
    let mut streams = BTreeMap::<u16, Pes>::new();
    let mut media = false;
    let (packets, remainder) = data.as_chunks::<188>();
    if !remainder.is_empty() {
        return None;
    }
    for packet in packets {
        let control = packet[3];
        if packet[0] != 0x47 || packet[1] & 0x80 != 0 || control & 0xc0 != 0 {
            return None;
        }
        let payload = match control & 0x30 {
            0x10 => &packet[4..],
            0x20 if packet[4] == 183 => continue,
            0x30 if packet[4] < 183 => &packet[5 + usize::from(packet[4])..],
            _ => return None,
        };
        let pid = u16::from_be_bytes([packet[1] & 0x1f, packet[2]]);
        if !(0x10..0x1fff).contains(&pid) {
            continue;
        }
        if packet[1] & 0x40 != 0 {
            let pes = streams.entry(pid).or_default();
            media |= pes.media()?;
            *pes = Pes::default();
            pes.append(payload);
        } else if let Some(pes) = streams.get_mut(&pid) {
            pes.append(payload);
        }
    }
    for pes in streams.values() {
        media |= pes.media()?;
    }
    media.then_some(())
}

fn take<'a, const N: usize>(data: &mut &'a [u8]) -> Option<&'a [u8; N]> {
    let (head, rest) = data.split_first_chunk::<N>()?;
    *data = rest;
    Some(head)
}

fn word(data: &mut &[u8]) -> Option<u32> {
    Some(u32::from_be_bytes(*take(data)?))
}

fn next_box<'a>(data: &mut &'a [u8]) -> Option<(&'a [u8; 4], &'a [u8])> {
    let available = data.len();
    let size = word(data)?;
    let kind = take(data)?;
    let size = match size {
        0 => available,
        1 => usize::try_from(u64::from_be_bytes(*take(data)?)).ok()?,
        _ => size as usize,
    };
    let payload = size.checked_sub(available - data.len())?;
    Some((kind, data.split_off(..payload)?))
}

fn fragmented_mp4(mut data: &[u8]) -> Option<()> {
    let mut media = false;
    let mut ranges = Vec::new();
    while !data.is_empty() {
        let start = data.len();
        let (kind, moof) = next_box(&mut data)?;
        match kind {
            b"moof" => (),
            b"mdat" => return None,
            _ => continue,
        }
        // HLS uses movie-fragment-relative addressing. A later moof must
        // supply its own data; its mdat cannot rescue a truncated first one.
        ranges.clear();
        while !data.is_empty() {
            let mut rest = data;
            let (kind, body) = next_box(&mut rest)?;
            if kind == b"moof" {
                break;
            }
            if kind == b"mdat" {
                let end = start - rest.len();
                ranges.push(end - body.len()..end);
            }
            data = rest;
        }
        validate_fragment(moof, &ranges)?;
        media = true;
    }
    media.then_some(())
}

fn validate_fragment(mut moof: &[u8], ranges: &[Range<usize>]) -> Option<()> {
    let mut cursor = ranges.first()?.start;
    let mut used = 0usize;
    while !moof.is_empty() {
        let (kind, mut traf) = next_box(&mut moof)?;
        if kind != b"traf" {
            continue;
        }
        let mut default_size = None;
        while !traf.is_empty() {
            let (kind, mut body) = next_box(&mut traf)?;
            match kind {
                b"tfhd" => {
                    let flags = word(&mut body)?;
                    word(&mut body)?; // track_ID
                    if flags & 1 != 0 {
                        return None; // absolute base-data-offset is not HLS
                    }
                    for flag in [0x02, 0x08, 0x10, 0x20] {
                        if flags & flag != 0 {
                            let value = word(&mut body)?;
                            if flag == 0x10 {
                                default_size = Some(value as usize);
                            }
                        }
                    }
                }
                b"trun" => {
                    let (offset, bytes) = sample_run(body, default_size)?;
                    let start = offset.unwrap_or(cursor);
                    let index = ranges.partition_point(|range| range.end <= start);
                    let range = ranges.get(index)?;
                    cursor = start.checked_add(bytes)?;
                    if start < range.start || cursor > range.end {
                        return None;
                    }
                    used = used.checked_add(bytes)?;
                }
                _ => (),
            }
        }
    }
    (used > 0 && used <= ranges.iter().map(Range::len).sum::<usize>()).then_some(())
}

fn sample_run(mut body: &[u8], default_size: Option<usize>) -> Option<(Option<usize>, usize)> {
    let flags = word(&mut body)?;
    let count = word(&mut body)? as usize;
    let offset = if flags & 1 != 0 {
        Some(usize::try_from(word(&mut body)? as i32).ok()?)
    } else {
        None
    };
    if flags & 4 != 0 {
        word(&mut body)?; // first_sample_flags
    }
    let stride = (flags & 0xf00).count_ones() as usize * 4;
    if flags & !0x0100_0f05 != 0 || count.checked_mul(stride)? != body.len() {
        return None;
    }
    let bytes = if flags & 0x200 != 0 {
        let size_index = if flags & 0x100 != 0 { 4 } else { 0 };
        body.chunks_exact(stride).try_fold(0usize, |sum, sample| {
            sum.checked_add(word(&mut &sample[size_index..])? as usize)
        })?
    } else {
        // Without the MAP's trex, require at least one byte per sample.
        count.checked_mul(default_size.unwrap_or(1))?
    };
    Some((offset, bytes))
}

fn packed_audio(mut data: &[u8]) -> Option<()> {
    while data.starts_with(b"ID3") {
        let (header, rest) = data.split_at_checked(10)?;
        if !(2..=4).contains(&header[3]) || header[6..].iter().any(|b| b & 0x80 != 0) {
            return None;
        }
        let size = header[6..]
            .iter()
            .fold(0usize, |n, &b| (n << 7) | b as usize);
        data = rest.get(size..)?;
        if header[3] == 4 && header[5] & 0x10 != 0 {
            let (footer, rest) = data.split_at_checked(10)?;
            if !footer.starts_with(b"3DI") || footer[3..] != header[3..] {
                return None;
            }
            data = rest;
        }
    }
    let frame_length = match data {
        [0xff, b, ..] if b & 0xf6 == 0xf0 => adts_length,
        [0xff, ..] => mp3_length,
        [0x0b, 0x77, ..] => dolby_length,
        _ => return None,
    };
    while !data.is_empty() {
        data = data.get(frame_length(data)?..)?;
    }
    Some(())
}

fn adts_length(data: &[u8]) -> Option<usize> {
    let &[sync, flags, profile, a, b, c, _] = data.first_chunk::<7>()?;
    if sync != 0xff || flags & 0xf6 != 0xf0 || (profile >> 2) & 15 > 12 {
        return None;
    }
    let header = if flags & 1 == 0 { 9 } else { 7 };
    let size = (usize::from(a & 3) << 11) | (usize::from(b) << 3) | usize::from(c >> 5);
    (size > header).then_some(size)
}

fn mp3_length(data: &[u8]) -> Option<usize> {
    let &[sync, flags, rate, _] = data.first_chunk::<4>()?;
    let version = (flags >> 3) & 3;
    if sync != 0xff || flags & 0xe6 != 0xe2 || version == 1 || rate >> 4 == 0 {
        return None;
    }
    let rates = if version == 3 {
        [
            32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320,
        ]
    } else {
        [8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160]
    };
    let &kbps = rates.get(usize::from((rate >> 4) - 1))?;
    let &hz = [44100, 48000, 32000].get(usize::from((rate >> 2) & 3))?;
    let scale: usize = if version == 0 { 288000 } else { 144000 };
    Some(scale * kbps / hz + usize::from((rate >> 1) & 1))
}

fn dolby_length(data: &[u8]) -> Option<usize> {
    let &[0x0b, 0x77, a, b, rate, id, _] = data.first_chunk::<7>()? else {
        return None;
    };
    match id >> 3 {
        0..=10 => {
            let code = rate & 0x3f;
            let rates = [
                32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 384, 448, 512, 576,
                640,
            ];
            let &kbps = rates.get(usize::from(code / 2))?;
            let words = match rate >> 6 {
                0 => kbps * 2,
                1 => kbps * 320 / 147 + usize::from(code & 1),
                2 => kbps * 3,
                _ => return None,
            };
            Some(words * 2)
        }
        11..=16 if a >> 6 != 3 && rate >> 4 != 15 => {
            let size = (usize::from(u16::from_be_bytes([a & 7, b])) + 1) * 2;
            (size > 7).then_some(size)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reject(data: &[u8]) {
        assert_eq!(
            validate_unit(data).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn packet_payload_must_complete_a_media_pes() {
        let mut packet = [0xff; 188];
        packet[..13].copy_from_slice(&[0x47, 0x41, 0, 0x10, 0, 0, 1, 0xe0, 0, 178, 0x80, 0, 0]);
        packet[13] = 42;
        validate_unit(&packet).unwrap();
        reject(&packet[..187]);
        let mut changed = packet;
        changed[12] = 175; // Entire declared body is a header.
        reject(&changed);
        changed = packet;
        changed[7] = 0xbe; // padding stream
        reject(&changed);
        changed = packet;
        changed[3] = 0x30;
        changed[4] = 183;
        reject(&changed);
        packet[8..10].copy_from_slice(&362u16.to_be_bytes());
        reject(&packet);
        let mut continuation = [0xff; 188];
        continuation[..4].copy_from_slice(&[0x47, 1, 0, 0x11]);
        validate_unit(&[packet, continuation].concat()).unwrap();
        continuation[2] = 1;
        reject(&[packet, continuation].concat());
    }

    fn atom(kind: &[u8; 4], body: &[u8]) -> Vec<u8> {
        let size = (body.len() as u32 + 8).to_be_bytes();
        [&size[..], kind, body].concat()
    }

    #[test]
    fn runs_need_real_samples_in_their_own_fragment() {
        let fragment = |count: u8, size: u8| {
            let run = atom(b"trun", &[0, 0, 2, 0, 0, 0, 0, count, 0, 0, 0, size]);
            atom(b"moof", &atom(b"traf", &run))
        };
        let mdat = atom(b"mdat", &[1, 2, 3]);
        let good = [fragment(1, 3), mdat.clone()].concat();
        validate_unit(&good).unwrap();
        reject(&good[..good.len() - 1]);
        reject(&[atom(b"ftyp", b"iso6"), atom(b"moov", &[])].concat());
        reject(&[atom(b"moof", &[]), mdat.clone()].concat());
        reject(&[fragment(1, 0), mdat.clone()].concat());
        reject(&[fragment(2, 1), mdat.clone()].concat());
        reject(&[fragment(1, 4), mdat].concat());
        reject(&[good, fragment(1, 3)].concat());
    }

    #[test]
    fn fragment_offsets_are_relative_to_moof_not_the_segment() {
        let fragment = |offset: u8| {
            let tfhd = atom(b"tfhd", &[0, 2, 0, 16, 0, 0, 0, 1, 0, 0, 0, 2]);
            let run = atom(b"trun", &[0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, offset]);
            let moof = atom(b"moof", &atom(b"traf", &[tfhd, run].concat()));
            [atom(b"styp", b"msdh"), moof, atom(b"mdat", &[1, 2, 3, 4])].concat()
        };
        validate_unit(&fragment(64)).unwrap();
        reject(&fragment(63));
        reject(&fragment(65));
    }

    #[test]
    fn packed_audio_checks_every_frame_after_id3() {
        let tag = b"ID3\x04\0\0\0\0\0\x03abc";
        reject(tag);
        for (header, length) in [
            (&[0xff, 0xf1, 0x50, 0x80, 1, 0x1f, 0xfc][..], 8),
            (&[0xff, 0xfb, 0x90, 0], 417),
            (&[0x0b, 0x77, 0, 0, 0, 0x40, 0], 128),
            (&[0x0b, 0x77, 0, 63, 0, 0x80, 0], 128),
        ] {
            let mut frame = header.to_vec();
            frame.resize(length, 1);
            validate_unit(&frame).unwrap();
            let unit = [&tag[..], &frame, &frame].concat();
            validate_unit(&unit).unwrap();
            reject(&unit[..unit.len() - 1]);
        }
        reject(&[0xff, 0xf1, 0x50, 0x80, 0, 0xff, 0xfc]);
        reject(b"ID3\x04\0\0\0\0\0\x80");
        reject(b"<html>authentication required</html>");
        reject(&[]);
    }
}
