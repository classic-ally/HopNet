//! Re-wrapping (RFC-028 §Re-Key): how the host moves grants from a key to a
//! newer one, wherever they are stored.
//!
//! Every table that holds grants registers a [`GrantHolder`]. The host opens
//! and seals; a holder only lists its rows and stores the replacement, so no
//! projection handles a key for a rotation.
//!
//! A holder that is missing is data loss in waiting: a key retires once
//! nothing is counted under it. The boot tripwire therefore checks that every
//! declared holder is registered ([`crate::Projection::grant_holders`]).

use hopnet_crypto::{Grant, KeyId, WrapDomain};
use rusqlite::{Connection, Transaction};

use crate::{DatabaseError, HandlerResult};

/// One stored grant, and what it takes to re-seal it.
pub struct HeldGrant {
    /// Names the row within its holder.
    pub row: Vec<u8>,
    pub grant: Grant,
    pub domain: WrapDomain,
    /// The id the grant is bound to.
    pub id: [u8; 16],
}

/// A table column that holds grants.
pub trait GrantHolder: Send + Sync {
    /// Rides in transactions: never rename a released one.
    fn name(&self) -> &'static str;

    /// Up to `limit` grants addressed to `from`, passing over the first
    /// `skip`, in an order that new and moved rows do not disturb.
    fn list(
        &self,
        conn: &Connection,
        from: &KeyId,
        limit: u32,
        skip: u32,
    ) -> Result<Vec<HeldGrant>, DatabaseError>;

    /// The grant in `row`, if it is there and addressed to `from`. `row` comes
    /// off the wire.
    fn get(
        &self,
        conn: &Connection,
        from: &KeyId,
        row: &[u8],
    ) -> Result<Option<Grant>, DatabaseError>;

    /// Put `grant` in the place of the one [`GrantHolder::get`] returned.
    fn replace(&self, tx: &Transaction, from: &KeyId, row: &[u8], grant: &Grant) -> HandlerResult;

    /// How much is still sealed to `from`. Rows a holder cannot list, but
    /// which need the key to be read, count too.
    fn count(&self, conn: &Connection, from: &KeyId) -> Result<u64, DatabaseError>;
}

inventory::collect!(&'static dyn GrantHolder);

/// Every registered holder.
pub fn holders() -> impl Iterator<Item = &'static dyn GrantHolder> {
    inventory::iter::<&'static dyn GrantHolder>
        .into_iter()
        .copied()
}

/// The holder called `name`.
pub fn holder(name: &str) -> Option<&'static dyn GrantHolder> {
    holders().find(|h| h.name() == name)
}
