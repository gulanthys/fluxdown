use std::iter::Fuse;
use std::task::Poll;

// 响应事实由 PreprobedInfo 与原响应一起移交。此处只移动已读块和未读流；
// 计量、解码、短写与断点仍归同一个 HTTP 消费者，不能再开一个写端。
#[must_use]
pub(crate) struct ResponseTransfer<I: Iterator, S> {
    prefix: Fuse<I>,
    unread: Option<S>,
}

impl<I: Iterator, S> ResponseTransfer<I, S> {
    pub(crate) fn new(prefix: I, unread: S) -> Self {
        Self {
            prefix: prefix.fuse(),
            unread: Some(unread),
        }
    }

    pub(crate) fn poll_chunk<E>(
        &mut self,
        read: impl FnOnce(&mut S) -> Poll<Option<Result<I::Item, E>>>,
    ) -> Poll<Option<Result<I::Item, E>>> {
        if let Some(chunk) = self.prefix.next() {
            return Poll::Ready(Some(Ok(chunk)));
        }
        let Some(stream) = self.unread.as_mut() else {
            return Poll::Ready(None);
        };
        let next = read(stream);
        if matches!(next, Poll::Ready(None | Some(Err(_)))) {
            self.unread = None;
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::ResponseTransfer;
    use std::task::Poll::{Pending, Ready};

    #[test]
    fn cancelled_poll_never_replays_prefix_or_loses_tail() {
        let prefix = [b"#EX".as_slice(), b"", b"E\0\xff"];
        let mut body = ResponseTransfer::new(prefix.into_iter(), Some(b"tail".as_slice()));
        let mut received = Vec::new();
        for _ in prefix {
            let Ready(Some(Ok(chunk))) = body.poll_chunk::<()>(|_| panic!("read ahead")) else {
                panic!("missing prefix");
            };
            received.extend_from_slice(chunk);
        }
        assert_eq!(body.poll_chunk::<()>(|_| Pending), Pending);
        let read = |tail: &mut Option<&'static [u8]>| Ready(tail.take().map(Ok::<_, ()>));
        let Ready(Some(Ok(tail))) = body.poll_chunk(read) else {
            panic!("missing tail");
        };
        received.extend_from_slice(tail);
        assert_eq!(received, b"#EXE\0\xfftail");
        assert_eq!(body.poll_chunk(read), Ready(None));
        assert_eq!(
            body.poll_chunk::<()>(|_| panic!("read past EOF")),
            Ready(None)
        );
    }

    #[test]
    fn failed_response_never_exposes_a_later_chunk() {
        let mut stream = [Err("reset"), Ok(9)].into_iter();
        let mut body = ResponseTransfer::new(std::iter::once(7), &mut stream);
        assert_eq!(body.poll_chunk(|s| Ready(s.next())), Ready(Some(Ok(7))));
        assert_eq!(
            body.poll_chunk(|s| Ready(s.next())),
            Ready(Some(Err("reset")))
        );
        assert_eq!(body.poll_chunk(|s| Ready(s.next())), Ready(None));
        assert_eq!(stream.next(), Some(Ok(9)));
    }
}
