//! The private half of a KEM key, of any supported suite. Each is made from
//! 32 bytes, which is all a group grant or a root derivation has to carry.

use std::sync::Arc;

use x25519_dalek::{PublicKey as X25519Public, StaticSecret};
use zeroize::Zeroizing;

use crate::{KemSuite, PublicKeyBundle, xwing};

#[derive(Clone)]
pub(crate) enum KemSecret {
    X25519(StaticSecret),
    XWing(Arc<xwing::DecapsulationKey>),
}

impl KemSecret {
    pub(crate) fn from_seed(suite: KemSuite, seed: &[u8; 32]) -> Self {
        match suite {
            KemSuite::X25519V1 => KemSecret::X25519(StaticSecret::from(*seed)),
            KemSuite::XWing768V1 => {
                KemSecret::XWing(Arc::new(xwing::DecapsulationKey::from_seed(seed)))
            }
        }
    }

    pub(crate) fn seed(&self) -> Zeroizing<[u8; 32]> {
        Zeroizing::new(match self {
            KemSecret::X25519(secret) => secret.to_bytes(),
            KemSecret::XWing(key) => *key.seed(),
        })
    }

    pub(crate) fn public_key(&self) -> PublicKeyBundle {
        match self {
            KemSecret::X25519(secret) => {
                PublicKeyBundle::x25519_v1(*X25519Public::from(secret).as_bytes())
            }
            KemSecret::XWing(key) => PublicKeyBundle::xwing768_v1(key.public_key()),
        }
    }
}
