//! Protocols own transport resources, not paths, transactions, retries or completion.
//! The host supplies one non-cloneable permit per member and generation. A successful
//! sink call accepts the entire borrowed slice; only the host can persist a watermark.
use std::io;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Member {
    pub generation: u64,
    pub index: u32,
}

pub(super) trait Sink {
    // Reject stale generations, duplicate or conflicting coverage before accepting bytes.
    fn accept(&mut self, member: Member, offset: u64, data: &[u8]) -> io::Result<()>;
}

impl<F> Sink for F
where
    F: FnMut(Member, u64, &[u8]) -> io::Result<()>,
{
    fn accept(&mut self, member: Member, offset: u64, data: &[u8]) -> io::Result<()> {
        self(member, offset, data)
    }
}

pub(super) struct Permit<'a> {
    member: Member,
    start: u64,
    end: u64,
    cancel: &'a CancellationToken,
    sink: &'a mut (dyn Sink + Send),
}

impl<'a> Permit<'a> {
    pub fn new(
        member: Member,
        span: std::ops::Range<u64>,
        cancel: &'a CancellationToken,
        sink: &'a mut (dyn Sink + Send),
    ) -> io::Result<Self> {
        if member.generation == 0 || span.start > span.end {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            member,
            start: span.start,
            end: span.end,
            cancel,
            sink,
        })
    }

    pub fn member(&self) -> Member {
        self.member
    }
    pub fn span(&self) -> std::ops::Range<u64> {
        self.start..self.end
    }
    pub fn cancellation(&self) -> &'a CancellationToken {
        self.cancel
    }

    pub fn check(&self) -> io::Result<()> {
        if self.cancel.is_cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }

    // File-relative offsets support sparse verified pieces as well as linear streams.
    // Split large blocks without allocating or retaining a caller's transport buffer.
    pub fn emit(&mut self, mut offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.check()?;
        let length = u64::try_from(bytes.len()).map_err(io::Error::other)?;
        if offset < self.start || offset.checked_add(length).is_none_or(|end| end > self.end) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        for part in bytes.chunks(64 * 1024) {
            self.check()?;
            self.sink.accept(self.member, offset, part)?;
            offset += u64::try_from(part.len()).map_err(io::Error::other)?;
        }
        Ok(())
    }
}
