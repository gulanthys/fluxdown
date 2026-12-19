use super::{Action, Checkpoint, Member, Opened, Pair, Plan, Prefix, Reservation, invalid};
use std::io;

/// A placement receipt from the file transaction, not an instruction to claim
/// an existing file. `target` names a pre-reserved slot, `member` its original.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Product {
    pub(crate) target: u128,
    pub(crate) member: u128,
    pub(crate) version: u128,
    pub(crate) content: Prefix,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Delivery {
    pub(crate) checkpoint: Checkpoint,
    pub(crate) products: Pair<Product>,
}

impl Delivery {
    pub(super) fn validate(&self, plan: Plan) -> io::Result<()> {
        self.checkpoint.validate(plan, true)?;
        if self.products.primary.target != plan.targets.primary
            || self.products.secondary.map(|p| p.target) != plan.targets.secondary
            || self
                .products
                .secondary
                .is_some_and(|p| p.member == self.products.primary.member)
        {
            return Err(invalid("recording product set differs from frozen plan"));
        }
        for product in std::iter::once(&self.products.primary).chain(&self.products.secondary) {
            if product.member == plan.intent
                || product.member == plan.tracks.primary.member
                || plan
                    .tracks
                    .secondary
                    .is_some_and(|s| s.member == product.member)
                || product.content.bytes == 0
            {
                return Err(invalid("invalid or overlapping recording product"));
            }
        }
        Ok(())
    }

    pub(super) fn verify<L: Reservation>(&self, files: &Opened<'_, L>) -> io::Result<()> {
        let verify = |product: Product| -> io::Result<Member> {
            let mut member = Member::open(files.lease, &files.run, product.member, false)?;
            if member.version != product.version
                || member.file.metadata()?.len() != product.content.bytes
            {
                return Err(invalid("placed recording product changed"));
            }
            member.verify::<L::Hash>(product.content)?;
            Ok(member)
        };
        // Keep every verified handle pinned until the last short version check.
        // The transaction still has to CAS these versions and the entire set.
        let primary = verify(self.products.primary)?;
        let secondary = self.products.secondary.map(verify).transpose()?;
        primary.check(files.lease, &files.run)?;
        if let Some(member) = secondary {
            member.check(files.lease, &files.run)?;
        }
        files.authorize(Action::ProposeDelivery)
    }
}
