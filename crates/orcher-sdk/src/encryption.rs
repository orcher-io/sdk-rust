//! Payload encryption and compression, as clients and workers are given them.
//!
//! ```rust
//! use orcher_sdk::{Compression, Encryption};
//!
//! let key = Encryption::generate_key();
//! let encryption = Encryption::new(key).key_id("2026-12");
//! let config = orcher_sdk::client::ClientConfig::new("http://localhost:50051")
//!     .encryption(encryption)
//!     .compression(Compression::Gzip);
//! # let _ = config;
//! ```
//!
//! A client and every worker that exchange payloads must be given the same
//! key. With both set, a payload is compressed first and encrypted last.

use std::fmt;
use std::sync::Arc;

use crate::payload::codec::{CodecChain, EncryptionPayloadCodec, GzipPayloadCodec};

/// AES-256-GCM encryption of every payload a client or worker exchanges with
/// the engine. The engine stores the ciphertext and never holds the key.
///
/// Debug output shows the key ids, never a key.
#[derive(Clone)]
pub struct Encryption {
    key: [u8; 32],
    key_id: Option<String>,
    decryption_keys: Vec<(String, [u8; 32])>,
}

impl Encryption {
    /// Encrypts with `key`, 32 bytes kept where secrets are kept.
    pub fn new(key: [u8; 32]) -> Self {
        Self {
            key,
            key_id: None,
            decryption_keys: Vec::new(),
        }
    }

    /// A new random key, from the operating system's generator.
    pub fn generate_key() -> [u8; 32] {
        use rand::RngCore;
        let mut key = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut key);
        key
    }

    /// Names the key. The name is stored, not encrypted, beside every payload
    /// it encrypts, so a reader holding several keys picks the right one. It
    /// must not be derived from the key.
    pub fn key_id(mut self, key_id: impl Into<String>) -> Self {
        self.key_id = Some(key_id.into());
        self
    }

    /// Keeps `key` for reading payloads that name `key_id`; nothing is
    /// encrypted with it. This keeps payloads written before a rotation
    /// readable.
    pub fn decryption_key(mut self, key_id: impl Into<String>, key: [u8; 32]) -> Self {
        let key_id = key_id.into();
        self.decryption_keys.retain(|(id, _)| *id != key_id);
        self.decryption_keys.push((key_id, key));
        self
    }

    fn codec(&self) -> EncryptionPayloadCodec {
        let mut codec = EncryptionPayloadCodec::new(&self.key);
        if let Some(key_id) = &self.key_id {
            codec = codec.with_key_id(key_id.clone());
        }
        for (key_id, key) in &self.decryption_keys {
            codec = codec.with_decryption_key(key_id.clone(), key);
        }
        codec
    }
}

impl fmt::Debug for Encryption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ids: Vec<&str> = self
            .decryption_keys
            .iter()
            .map(|(id, _)| id.as_str())
            .collect();
        f.debug_struct("Encryption")
            .field("key", &"<hidden>")
            .field("key_id", &self.key_id)
            .field("decryption_key_ids", &ids)
            .finish()
    }
}

/// Compression of every payload a client or worker exchanges with the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    /// gzip.
    Gzip,
}

/// The codec chain for these settings: compression first, encryption last
/// (ciphertext does not compress). `None` when neither is set.
pub(crate) fn codec_chain(
    encryption: Option<&Encryption>,
    compression: Option<Compression>,
) -> Option<Arc<CodecChain>> {
    let mut chain = CodecChain::new();
    if compression == Some(Compression::Gzip) {
        chain = chain.with_codec(GzipPayloadCodec::default());
    }
    if let Some(encryption) = encryption {
        chain = chain.with_codec(encryption.codec());
    }
    (!chain.is_empty()).then(|| Arc::new(chain))
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_sdk_core::payload::PayloadSeal;

    const PLAIN: &[u8] = br#"{"card":"SEAL-TEST"}"#;

    fn seal(encryption: Option<&Encryption>, compression: Option<Compression>) -> PayloadSeal {
        PayloadSeal::from(codec_chain(encryption, compression).unwrap())
    }

    #[test]
    fn nothing_set_is_no_chain() {
        assert!(codec_chain(None, None).is_none());
    }

    #[test]
    fn an_encrypted_payload_opens_only_with_the_key() {
        let key = Encryption::generate_key();
        let sealed = seal(Some(&Encryption::new(key)), None).seal(PLAIN).unwrap();
        assert!(!String::from_utf8_lossy(&sealed).contains("SEAL-TEST"));
        let same = seal(Some(&Encryption::new(key)), None);
        assert_eq!(same.open(&sealed).unwrap().as_deref(), Some(PLAIN));
        let other = seal(Some(&Encryption::new(Encryption::generate_key())), None);
        assert!(other.open(&sealed).is_err());
    }

    #[test]
    fn a_rotated_out_key_still_reads_what_it_wrote() {
        let (old, new) = (Encryption::generate_key(), Encryption::generate_key());
        let written = seal(
            Some(&Encryption::new(old).key_id("k1")),
            Some(Compression::Gzip),
        )
        .seal(PLAIN)
        .unwrap();
        let reader = Encryption::new(new).key_id("k2").decryption_key("k1", old);
        let opened = seal(Some(&reader), Some(Compression::Gzip))
            .open(&written)
            .unwrap();
        assert_eq!(opened.as_deref(), Some(PLAIN));
    }

    #[test]
    fn a_client_and_a_worker_given_the_same_settings_read_each_other() {
        let key = Encryption::generate_key();
        let client = crate::client::ClientConfig::new("http://localhost:50051")
            .compression(Compression::Gzip)
            .encryption(Encryption::new(key).key_id("k1"));
        let worker = crate::WorkerBuilder::new()
            .encryption(Encryption::new(key).key_id("k1"))
            .compression(Compression::Gzip);
        let written = PayloadSeal::from(client.codec_chain.unwrap())
            .seal(PLAIN)
            .unwrap();
        let reader = PayloadSeal::from(worker.config.codec_chain.clone().unwrap());
        assert_eq!(reader.open(&written).unwrap().as_deref(), Some(PLAIN));
    }

    #[test]
    fn debug_output_shows_no_key() {
        let key = [0x5a; 32];
        let shown = format!(
            "{:?}",
            Encryption::new(key).key_id("k2").decryption_key("k1", key)
        );
        assert!(shown.contains("k1") && shown.contains("k2"), "{shown}");
        assert!(!shown.contains("90") && !shown.contains("5a"), "{shown}");
    }
}
