//! TLS key exchange: the crypto providers HopNet's TLS endpoints use,
//! and a tally of the groups connections actually negotiate (RFC-028
//! §Transport).
//!
//! The provider is iroh's: ring, with the post-quantum hybrid
//! X25519MLKEM768 offered and preferred first (ML-KEM-768 from RustCrypto,
//! no C toolchain beyond ring's), the classical groups after it. Between nodes
//! the hybrid is the only group. Everywhere else classical stays accepted
//! until the cut: a client without hybrid support must still connect.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

pub use rustls::crypto::CryptoProvider;
pub use rustls::NamedGroup;

/// The provider for the TLS endpoints clients and other services meet: the
/// pinned-HTTPS server, and our own TLS clients. Built once; callers pass it
/// explicitly, nothing relies on a process-default provider.
pub fn tls_provider() -> Arc<CryptoProvider> {
    static PROVIDER: OnceLock<Arc<CryptoProvider>> = OnceLock::new();
    PROVIDER.get_or_init(iroh::tls::default_provider).clone()
}

/// The provider for the iroh endpoint: [`tls_provider`] with the hybrid group
/// alone. Every node, relay and discovery server we talk to supports it, so a
/// classical handshake could only be an attacker's downgrade, or a build from
/// before 2026.12.3.
pub fn node_provider() -> Arc<CryptoProvider> {
    static PROVIDER: OnceLock<Arc<CryptoProvider>> = OnceLock::new();
    PROVIDER
        .get_or_init(|| {
            let mut provider = Arc::unwrap_or_clone(tls_provider());
            provider.kx_groups.retain(|g| is_hybrid(g.name()));
            Arc::new(provider)
        })
        .clone()
}

/// Whether a negotiated group is a post-quantum hybrid.
pub fn is_hybrid(group: NamedGroup) -> bool {
    group == NamedGroup::X25519MLKEM768
}

/// One row of a [`KxTally`] snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KxCount {
    /// Who opened the connection, from this node's side.
    pub direction: &'static str,
    /// The negotiated group's name, or "unknown" when the handshake data
    /// carried none.
    pub group: String,
    pub hybrid: bool,
    pub count: u64,
}

/// Counts completed handshakes per (direction, negotiated group).
#[derive(Debug, Default)]
pub struct KxTally {
    counts: Mutex<BTreeMap<(&'static str, Option<u16>), u64>>,
}

impl KxTally {
    pub const fn new() -> Self {
        Self {
            counts: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn record(&self, direction: &'static str, group: Option<NamedGroup>) {
        let key = (direction, group.map(u16::from));
        *self
            .counts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(key)
            .or_default() += 1;
    }

    pub fn snapshot(&self) -> Vec<KxCount> {
        self.counts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|(&(direction, group), &count)| {
                let group = group.map(NamedGroup::from);
                KxCount {
                    direction,
                    group: group.map_or_else(|| "unknown".to_string(), |g| format!("{g:?}")),
                    hybrid: group.is_some_and(is_hybrid),
                    count,
                }
            })
            .collect()
    }
}

/// Handshakes on the iroh endpoint, by direction ("inbound" / "outbound").
pub static IROH_KX: KxTally = KxTally::new();

/// The group an iroh connection negotiated, read from its handshake data.
pub(crate) fn iroh_group(conn: &iroh::endpoint::Connection) -> Option<NamedGroup> {
    conn.handshake_data()?
        .downcast::<noq::crypto::rustls::HandshakeData>()
        .ok()?
        .negotiated_key_exchange_group
}

/// A snapshot of [`IROH_KX`].
pub fn iroh_kx_snapshot() -> Vec<KxCount> {
    IROH_KX.snapshot()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: the hybrid group must lead the list, or a client offering
    // both negotiates classical and harvested traffic stays decryptable.
    // Should: offer X25519MLKEM768 first.
    // Should: still offer classical X25519 for clients without hybrid
    // support.
    #[test]
    fn provider_prefers_hybrid_and_keeps_classical() {
        let provider = tls_provider();
        let groups: Vec<NamedGroup> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(groups.first(), Some(&NamedGroup::X25519MLKEM768));
        assert!(groups.contains(&NamedGroup::X25519));
    }

    // Impact: a fallback between nodes is a downgrade an attacker on the path
    // could force.
    // Should: offer nothing but the hybrid group between nodes.
    #[test]
    fn nodes_offer_only_the_hybrid_group() {
        let provider = node_provider();
        let groups: Vec<NamedGroup> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(groups, [NamedGroup::X25519MLKEM768]);
    }

    // Should: count handshakes per direction and group, flagging the
    // hybrid group and naming a missing group "unknown".
    #[test]
    fn tally_counts_per_direction_and_group() {
        let tally = KxTally::new();
        tally.record("inbound", Some(NamedGroup::X25519MLKEM768));
        tally.record("inbound", Some(NamedGroup::X25519MLKEM768));
        tally.record("inbound", Some(NamedGroup::secp384r1));
        tally.record("outbound", None);

        let rows = tally.snapshot();
        let find = |direction: &str, group: &str| {
            rows.iter()
                .find(|r| r.direction == direction && r.group == group)
                .cloned()
        };
        let hybrid = find("inbound", "X25519MLKEM768").unwrap();
        assert_eq!((hybrid.count, hybrid.hybrid), (2, true));
        let classical = find("inbound", "secp384r1").unwrap();
        assert_eq!((classical.count, classical.hybrid), (1, false));
        let unknown = find("outbound", "unknown").unwrap();
        assert_eq!((unknown.count, unknown.hybrid), (1, false));
        assert_eq!(rows.len(), 3);
    }
}
