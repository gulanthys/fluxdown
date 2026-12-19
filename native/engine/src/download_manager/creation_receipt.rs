//! Strong creation receipts are independent of the legacy batch-key namespace.

// The RSS owner issues a fresh, opaque operation for an immutable input.
// Its result lives on the item, not in the seven-day legacy batch namespace.
// A GUID (which may itself contain credentials) never enters the receipt.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ItemReceipt<'a> {
    pub(crate) operation: &'a str,
    pub(crate) task: &'a str,
    pub(crate) created: bool,
}

impl ItemReceipt<'_> {
    pub(crate) fn encode(&self) -> Option<String> {
        if !valid_field(self.operation.as_bytes()) || !valid_field(self.task.as_bytes()) {
            return None;
        }
        let mut bytes = MAGIC.to_vec();
        bytes.push(u8::from(self.created));
        put_field(&mut bytes, self.operation.as_bytes());
        put_field(&mut bytes, self.task.as_bytes());
        Some(hex::encode(bytes))
    }

    /// Recover only the exact original operation, never a task found by URL.
    pub(crate) fn recover(operation: &str, stored: &str) -> Option<(String, bool)> {
        let bytes = hex::decode(stored).ok()?;
        let (&tag, mut fields) = bytes.strip_prefix(MAGIC)?.split_first()?;
        if tag > 1 || operation.is_empty() || take_field(&mut fields)? != operation.as_bytes() {
            return None;
        }
        let task = std::str::from_utf8(take_field(&mut fields)?).ok()?;
        (fields.is_empty() && !task.is_empty()).then(|| (task.to_owned(), tag == 1))
    }

    pub(crate) fn confirms(&self, stored: &str) -> bool {
        let Ok(bytes) = hex::decode(stored) else {
            return false;
        };
        let Some((tag, mut rest)) = bytes
            .strip_prefix(MAGIC)
            .and_then(|body| body.split_first())
        else {
            return false;
        };
        *tag == u8::from(self.created)
            && take_field(&mut rest) == Some(self.operation.as_bytes())
            && take_field(&mut rest) == Some(self.task.as_bytes())
            && rest.is_empty()
    }
}

/// Evidence is opaque, canonical identity material from the creation entry point,
/// not display paths, normalized URLs or a search for similar tasks. Item evidence
/// is in the original request order, including repetitions.
#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) struct Binding<'a> {
    pub(crate) operation_id: &'a str,
    pub(crate) directory_anchor: &'a [u8],
    pub(crate) root: &'a [u8],
    pub(crate) request_evidence: &'a [u8],
    pub(crate) item_evidence: &'a [&'a [u8]],
}

#[cfg(test)]
pub(crate) enum Request<'a> {
    Legacy { batch_key: Option<&'a str> },
    Submit(Binding<'a>),
    Recover(Binding<'a>),
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Created(String),
    Referenced(String),
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Reply<L> {
    Legacy(L),
    Receipt(Vec<Outcome>),
}

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error<E> {
    Unsupported,
    InvalidRequest,
    Conflict,
    InvalidReceipt,
    NotRecorded,
    Storage(E),
    /// The transaction may already be durable. Only recover by the original ID.
    CommitUnknown(E),
}

#[cfg(test)]
pub(crate) trait CreationPort {
    type Error;
    type LegacyReply;
    type Transaction<'a>: CreationTransaction<Error = Self::Error>
    where
        Self: 'a;

    fn legacy(&mut self, batch_key: Option<&str>) -> Result<Self::LegacyReply, Self::Error>;
    fn supports_receipt_v1(&self) -> bool;
    fn lookup(&self, operation_id: &str) -> Result<Option<Vec<u8>>, Self::Error>;

    /// Serialize on operation ID alone, including when the row is absent. Load its
    /// receipt under that lock; a failed read must never be treated as absence.
    fn begin(&mut self, binding: Binding<'_>) -> Result<Self::Transaction<'_>, Self::Error>;
}

/// Stage the bound request's entries under the verified directory anchor/root.
/// Commit task rows, references and the immutable receipt together. Dropping an
/// uncommitted transaction must leave no effects visible.
#[cfg(test)]
pub(crate) trait CreationTransaction {
    type Error;

    fn existing(&self) -> Option<&[u8]>;
    fn create_or_reference(
        &mut self,
        ordinal: usize,
        evidence: &[u8],
    ) -> Result<Outcome, Self::Error>;
    fn commit(self, receipt: Vec<u8>) -> Result<(), Self::Error>;
}

#[cfg(test)]
pub(crate) fn execute<P: CreationPort>(
    port: &mut P,
    request: Request<'_>,
) -> Result<Reply<P::LegacyReply>, Error<P::Error>> {
    let binding = match request {
        Request::Legacy { batch_key } => {
            return port
                .legacy(batch_key)
                .map(Reply::Legacy)
                .map_err(Error::Storage);
        }
        Request::Submit(binding) | Request::Recover(binding) => binding,
    };
    if !port.supports_receipt_v1() {
        return Err(Error::Unsupported);
    }
    if binding.operation_id.trim().is_empty()
        || binding
            .fields()
            .into_iter()
            .any(|field| !valid_field(field))
        || binding.item_evidence.is_empty()
        || u32::try_from(binding.item_evidence.len()).is_err()
        || binding
            .item_evidence
            .iter()
            .any(|field| !valid_field(field))
    {
        return Err(Error::InvalidRequest);
    }
    if matches!(request, Request::Recover(_)) {
        let bytes = port
            .lookup(binding.operation_id)
            .map_err(Error::Storage)?
            .ok_or(Error::NotRecorded)?;
        return decode(binding, &bytes).map(Reply::Receipt);
    }

    let mut tx = port.begin(binding).map_err(Error::Storage)?;
    if let Some(bytes) = tx.existing() {
        return decode(binding, bytes).map(Reply::Receipt);
    }

    let mut bytes = MAGIC.to_vec();
    for field in binding.fields() {
        put_field(&mut bytes, field);
    }
    bytes.extend_from_slice(&(binding.item_evidence.len() as u32).to_be_bytes());
    let mut outcomes = Vec::with_capacity(binding.item_evidence.len());
    for (ordinal, evidence) in binding.item_evidence.iter().enumerate() {
        let outcome = tx
            .create_or_reference(ordinal, evidence)
            .map_err(Error::Storage)?;
        let (tag, id) = match &outcome {
            Outcome::Created(id) => (0, id),
            Outcome::Referenced(id) => (1, id),
        };
        if id.trim().is_empty() || !valid_field(id.as_bytes()) {
            return Err(Error::InvalidReceipt);
        }
        put_field(&mut bytes, evidence);
        bytes.push(tag);
        put_field(&mut bytes, id.as_bytes());
        outcomes.push(outcome);
    }
    tx.commit(bytes).map_err(Error::CommitUnknown)?;
    Ok(Reply::Receipt(outcomes))
}

// Versioned, length-prefixed binary fields retain exact identity even when an
// anchor contains non-UTF-8 bytes or the evidence contains delimiters or NUL.
const MAGIC: &[u8] = b"FDCR\x01";

#[cfg(test)]
impl<'a> Binding<'a> {
    fn fields(self) -> [&'a [u8]; 4] {
        [
            self.operation_id.as_bytes(),
            self.directory_anchor,
            self.root,
            self.request_evidence,
        ]
    }
}

fn valid_field(field: &[u8]) -> bool {
    !field.is_empty() && u32::try_from(field.len()).is_ok()
}

fn put_field(bytes: &mut Vec<u8>, field: &[u8]) {
    bytes.extend_from_slice(&(field.len() as u32).to_be_bytes());
    bytes.extend_from_slice(field);
}

fn take_u32(bytes: &mut &[u8]) -> Option<u32> {
    let (value, rest) = bytes.split_first_chunk::<4>()?;
    *bytes = rest;
    Some(u32::from_be_bytes(*value))
}

fn take_field<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = take_u32(bytes)? as usize;
    let (field, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    Some(field)
}

#[cfg(test)]
fn decode<E>(binding: Binding<'_>, bytes: &[u8]) -> Result<Vec<Outcome>, Error<E>> {
    let mut bytes = bytes.strip_prefix(MAGIC).ok_or(Error::InvalidReceipt)?;
    for expected in binding.fields() {
        if take_field(&mut bytes).ok_or(Error::InvalidReceipt)? != expected {
            return Err(Error::Conflict);
        }
    }
    if take_u32(&mut bytes).ok_or(Error::InvalidReceipt)? as usize != binding.item_evidence.len() {
        return Err(Error::Conflict);
    }
    let mut outcomes = Vec::with_capacity(binding.item_evidence.len());
    for &expected in binding.item_evidence {
        if take_field(&mut bytes).ok_or(Error::InvalidReceipt)? != expected {
            return Err(Error::Conflict);
        }
        let (&tag, rest) = bytes.split_first().ok_or(Error::InvalidReceipt)?;
        bytes = rest;
        let id = std::str::from_utf8(take_field(&mut bytes).ok_or(Error::InvalidReceipt)?)
            .map_err(|_| Error::InvalidReceipt)?;
        if id.trim().is_empty() {
            return Err(Error::InvalidReceipt);
        }
        outcomes.push(match tag {
            0 => Outcome::Created(id.to_owned()),
            1 => Outcome::Referenced(id.to_owned()),
            _ => return Err(Error::InvalidReceipt),
        });
    }
    if !bytes.is_empty() {
        return Err(Error::InvalidReceipt);
    }
    Ok(outcomes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const REQUEST: Binding<'static> = Binding {
        operation_id: "rss:42",
        directory_anchor: b"\xffdir\0a",
        root: b"root:7",
        request_evidence: b"feed:1\0episode:2",
        item_evidence: &[b"episode:2", b"episode:1", b"episode:2"],
    };

    #[derive(Default)]
    struct Store {
        receipts: BTreeMap<String, Vec<u8>>,
        tasks: Vec<String>,
        begins: usize,
        calls: usize,
        unsupported: bool,
        lose_reply: bool,
        fail_at: Option<usize>,
    }

    struct Tx<'a> {
        store: &'a mut Store,
        key: String,
        staged: Vec<String>,
    }

    impl CreationPort for Store {
        type Error = &'static str;
        type LegacyReply = Option<String>;
        type Transaction<'a> = Tx<'a>;

        fn legacy(&mut self, key: Option<&str>) -> Result<Self::LegacyReply, Self::Error> {
            Ok(key.map(str::to_owned))
        }

        fn supports_receipt_v1(&self) -> bool {
            !self.unsupported
        }

        fn lookup(&self, id: &str) -> Result<Option<Vec<u8>>, Self::Error> {
            Ok(self.receipts.get(id).cloned())
        }

        fn begin(&mut self, binding: Binding<'_>) -> Result<Tx<'_>, Self::Error> {
            self.begins += 1;
            Ok(Tx {
                store: self,
                key: binding.operation_id.to_owned(),
                staged: Vec::new(),
            })
        }
    }

    impl CreationTransaction for Tx<'_> {
        type Error = &'static str;

        fn existing(&self) -> Option<&[u8]> {
            self.store.receipts.get(&self.key).map(Vec::as_slice)
        }

        fn create_or_reference(
            &mut self,
            ordinal: usize,
            evidence: &[u8],
        ) -> Result<Outcome, Self::Error> {
            self.store.calls += 1;
            if self.store.fail_at == Some(ordinal) {
                return Err("write refused");
            }
            if evidence == b"episode:1" {
                return Ok(Outcome::Referenced("old:001".into()));
            }
            let id = format!("new:{ordinal}");
            self.staged.push(id.clone());
            Ok(Outcome::Created(id))
        }

        fn commit(self, receipt: Vec<u8>) -> Result<(), Self::Error> {
            assert!(self.store.receipts.insert(self.key, receipt).is_none());
            self.store.tasks.extend(self.staged);
            if self.store.lose_reply {
                Err("disconnected")
            } else {
                Ok(())
            }
        }
    }

    fn expected() -> Reply<Option<String>> {
        Reply::Receipt(vec![
            Outcome::Created("new:0".into()),
            Outcome::Referenced("old:001".into()),
            Outcome::Created("new:2".into()),
        ])
    }

    #[test]
    fn lost_ack_recovers_exact_order_without_issuing_another_creation() {
        let mut store = Store {
            lose_reply: true,
            ..Store::default()
        };
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Err(Error::CommitUnknown("disconnected"))
        );
        assert_eq!(
            execute(&mut store, Request::Recover(REQUEST)),
            Ok(expected())
        );
        let other = Binding {
            operation_id: "rss:43",
            ..REQUEST
        };
        assert_eq!(
            execute(&mut store, Request::Recover(other)),
            Err(Error::NotRecorded)
        );
        assert_eq!(store.begins, 1);
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Ok(expected())
        );
        assert_eq!(store.calls, 3);
        assert_eq!(store.tasks, ["new:0", "new:2"]);
    }

    #[test]
    fn a_similar_request_cannot_claim_or_replace_the_original() {
        let mut store = Store::default();
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Ok(expected())
        );
        for changed in [
            Binding {
                directory_anchor: b"\xffdir\0b",
                ..REQUEST
            },
            Binding {
                root: b"root:8",
                ..REQUEST
            },
            Binding {
                request_evidence: b"feed:2\0episode:2",
                ..REQUEST
            },
            Binding {
                item_evidence: &[b"episode:1", b"episode:2", b"episode:2"],
                ..REQUEST
            },
            Binding {
                item_evidence: &[b"episode:2", b"episode:1"],
                ..REQUEST
            },
        ] {
            assert_eq!(
                execute(&mut store, Request::Submit(changed)),
                Err(Error::Conflict)
            );
            assert_eq!(
                execute(&mut store, Request::Recover(changed)),
                Err(Error::Conflict)
            );
        }
        let wrong_key = Binding {
            operation_id: "rss:43",
            ..REQUEST
        };
        let original = store.receipts[REQUEST.operation_id].clone();
        assert!(
            store
                .receipts
                .insert(wrong_key.operation_id.into(), original)
                .is_none()
        );
        assert_eq!(
            execute(&mut store, Request::Recover(wrong_key)),
            Err(Error::Conflict)
        );
        assert_eq!(
            execute(&mut store, Request::Recover(REQUEST)),
            Ok(expected())
        );
        assert_eq!(store.calls, 3);
    }

    #[test]
    fn legacy_keys_are_not_operation_ids_and_strong_requests_never_downgrade() {
        let mut store = Store {
            unsupported: true,
            ..Store::default()
        };
        for batch_key in [None, Some(""), Some(REQUEST.operation_id)] {
            assert_eq!(
                execute(&mut store, Request::Legacy { batch_key }),
                Ok(Reply::Legacy(batch_key.map(str::to_owned)))
            );
        }
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Err(Error::Unsupported)
        );
        assert_eq!(
            execute(&mut store, Request::Recover(REQUEST)),
            Err(Error::Unsupported)
        );
        store.unsupported = false;
        assert_eq!(
            execute(&mut store, Request::Recover(REQUEST)),
            Err(Error::NotRecorded)
        );
        assert_eq!(
            execute(
                &mut store,
                Request::Submit(Binding {
                    root: b"",
                    ..REQUEST
                })
            ),
            Err(Error::InvalidRequest)
        );
        assert_eq!(store.begins, 0);
    }

    #[test]
    fn partial_failure_does_not_publish_a_prefix_or_mint_a_recovery_request() {
        let mut store = Store {
            fail_at: Some(1),
            ..Store::default()
        };
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Err(Error::Storage("write refused"))
        );
        assert!(store.tasks.is_empty());
        assert_eq!(
            execute(&mut store, Request::Recover(REQUEST)),
            Err(Error::NotRecorded)
        );
        assert_eq!(store.begins, 1);
        store.fail_at = None;
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Ok(expected())
        );
    }

    #[test]
    fn damaged_rows_are_not_treated_as_absent_or_partial_success() {
        let mut store = Store::default();
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Ok(expected())
        );
        let original = &store.receipts[REQUEST.operation_id];
        for len in 0..original.len() {
            assert_eq!(
                decode::<()>(REQUEST, &original[..len]),
                Err(Error::InvalidReceipt)
            );
        }
        store
            .receipts
            .get_mut(REQUEST.operation_id)
            .unwrap()
            .push(0);
        assert_eq!(
            execute(&mut store, Request::Submit(REQUEST)),
            Err(Error::InvalidReceipt)
        );
        assert_eq!(
            execute(&mut store, Request::Recover(REQUEST)),
            Err(Error::InvalidReceipt)
        );
        assert_eq!(store.calls, 3);
    }
}
