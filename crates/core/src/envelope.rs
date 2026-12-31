//! The payload envelope.
//!
//! SDKs hand the core devalue text; the core stores it as a `Payload`: the
//! text behind a `devl` prefix, optionally compressed behind `zstd` or
//! `gzip`, and optionally encrypted with the run's key behind `encr` or
//! sealed to its public key behind `encp`. Layers nest in that order only:
//! encryption outside compression outside `devl`, as the Workflow SDK
//! writes them.
//!
//! zstd is libzstd, through the `zstd` crate, in native builds. A
//! WebAssembly build has no zstd of its own: its host installs one with
//! [`set_zstd`], and without one the envelope compresses with gzip, as the
//! Workflow SDK does where its runtime lacks zstd.

use std::fmt;
use std::io::{Read, Write};
use std::sync::OnceLock;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use hkdf::Hkdf;
use rand_chacha::ChaCha20Rng;
use rand_core::{RngCore, SeedableRng};
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};

use crate::error::ErrorRecord;

/// The prefix of devalue text.
pub const PREFIX_DEVALUE: &[u8; 4] = b"devl";
/// The prefix of zstd-compressed bytes.
pub const PREFIX_ZSTD: &[u8; 4] = b"zstd";
/// The prefix of gzip-compressed bytes.
pub const PREFIX_GZIP: &[u8; 4] = b"gzip";
/// The prefix of bytes encrypted with the run's key.
pub const PREFIX_ENCRYPTED: &[u8; 4] = b"encr";
/// The prefix of bytes sealed to the run's public key.
pub const PREFIX_SEALED: &[u8; 4] = b"encp";

/// The zstd level payloads are compressed at, as the Workflow SDK writes
/// them.
pub const ZSTD_LEVEL: i32 = 3;

/// Bytes shorter than this are not compressed.
pub const COMPRESSION_MIN_BYTES: usize = 1024;
/// The most bytes a compressed layer opens to.
pub const DECOMPRESSED_MAX_BYTES: usize = 100_000_000;

const PREFIX_LENGTH: usize = 4;
const NONCE_LENGTH: usize = 12;
const TAG_LENGTH: usize = 16;
const KEY_LENGTH: usize = 32;
const SCALAR_INFO: &[u8] = b"workflow/encp/x25519/v1";
const CONTENT_KEY_INFO: &[u8] = b"workflow/encp/aes256gcm/v1";

/// The codec to compress with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    /// No compression.
    None,
    /// gzip, for runs whose readers lack zstd.
    Gzip,
    /// zstd.
    Zstd,
}

/// A zstd implementation the envelope compresses and decompresses with.
pub trait Zstd: Sync {
    /// Compresses `data` into one zstd frame at [`ZSTD_LEVEL`], with its
    /// content size and no checksum, as the Workflow SDK writes it. Returns
    /// `None` when this implementation cannot compress.
    fn compress(&self, data: &[u8]) -> Option<Vec<u8>>;

    /// Decompresses zstd frames, failing with [`EnvelopeError::TooLarge`]
    /// when they open to more than `max` bytes.
    fn decompress(&self, data: &[u8], max: usize) -> Result<Vec<u8>, EnvelopeError>;
}

/// Installs the zstd the envelope uses in place of the build's own: the
/// host's, in a WebAssembly build. Returns `false`, changing nothing, when
/// one is already installed.
pub fn set_zstd(zstd: &'static dyn Zstd) -> bool {
    INSTALLED_ZSTD.set(zstd).is_ok()
}

static INSTALLED_ZSTD: OnceLock<&'static dyn Zstd> = OnceLock::new();

/// The zstd the envelope uses: the installed one, or the build's own.
fn zstd() -> Option<&'static dyn Zstd> {
    INSTALLED_ZSTD.get().copied().or(BUILD_ZSTD)
}

#[cfg(not(target_arch = "wasm32"))]
const BUILD_ZSTD: Option<&'static dyn Zstd> = Some(&LibZstd);
#[cfg(target_arch = "wasm32")]
const BUILD_ZSTD: Option<&'static dyn Zstd> = None;

/// libzstd, through the `zstd` crate.
#[cfg(not(target_arch = "wasm32"))]
struct LibZstd;

#[cfg(not(target_arch = "wasm32"))]
impl Zstd for LibZstd {
    fn compress(&self, data: &[u8]) -> Option<Vec<u8>> {
        zstd::bulk::compress(data, ZSTD_LEVEL).ok()
    }

    fn decompress(&self, data: &[u8], max: usize) -> Result<Vec<u8>, EnvelopeError> {
        let decoder = zstd::stream::read::Decoder::with_buffer(data)
            .map_err(|_| EnvelopeError::Decompress)?;
        let size = zstd::zstd_safe::get_frame_content_size(data)
            .ok()
            .flatten()
            .map_or(0, |size| size.min(max as u64 + 1) as usize);
        read_bounded(decoder, size, max)
    }
}

/// How to encrypt a payload.
#[derive(Clone, Copy)]
pub enum Encryption<'a> {
    /// Not encrypted.
    None,
    /// Encrypted with a run's key behind `encr`, for the run's own payloads.
    Run(&'a RunKeys),
    /// Sealed to a run's public key behind `encp`, for payloads written into
    /// a run by someone who does not hold its key.
    Sealed(&'a [u8; KEY_LENGTH]),
}

/// The keys of one run, derived from its 32-byte key.
#[derive(Clone)]
pub struct RunKeys {
    aes: [u8; KEY_LENGTH],
    /// The X25519 key pair, derived on first use: only sealed payloads and
    /// the public key need it, and it costs more than AES on a small payload.
    pair: OnceLock<(StaticSecret, PublicKey)>,
}

impl RunKeys {
    /// Returns a run's keys: AES-256-GCM with the key itself, and the X25519
    /// key pair whose scalar is HKDF-SHA256 of the key.
    pub fn new(run_key: &[u8; KEY_LENGTH]) -> Self {
        RunKeys {
            aes: *run_key,
            pair: OnceLock::new(),
        }
    }

    /// Returns the run's public key, the one payloads are sealed to.
    pub fn public_key(&self) -> [u8; KEY_LENGTH] {
        self.pair().1.to_bytes()
    }

    fn pair(&self) -> &(StaticSecret, PublicKey) {
        self.pair.get_or_init(|| {
            let mut scalar = [0u8; KEY_LENGTH];
            hkdf(&self.aes, SCALAR_INFO, &mut scalar);
            let secret = StaticSecret::from(scalar);
            let public = PublicKey::from(&secret);
            (secret, public)
        })
    }
}

/// The randomness the envelope uses for nonces and ephemeral keys: ChaCha20
/// seeded with entropy the host gives each delivery.
pub struct Entropy(ChaCha20Rng);

impl Entropy {
    /// Returns the generator seeded with the host's 32 bytes.
    pub fn new(seed: [u8; 32]) -> Self {
        Entropy(ChaCha20Rng::from_seed(seed))
    }

    pub(crate) fn fill(&mut self, out: &mut [u8]) {
        self.0.fill_bytes(out);
    }

    /// A random version 4 UUID, as `crypto.randomUUID` makes: the ids the
    /// core gives the state versions it writes.
    pub(crate) fn uuid(&mut self) -> String {
        let mut bytes = [0u8; 16];
        self.fill(&mut bytes);
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        )
    }
}

/// Why a payload could not be opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvelopeError {
    /// The payload is shorter than a prefix.
    Short,
    /// A layer's prefix is not one the envelope allows at that place.
    UnexpectedPrefix([u8; 4]),
    /// The payload is encrypted and no run keys were given.
    NoKey,
    /// The payload is sealed and no run keys were given.
    NoSealKey,
    /// An encrypted (`sealed` false) or sealed layer is shorter than its
    /// nonce and tag, and a sealed one's ephemeral key: at least `min`
    /// bytes, and it holds `len`.
    DecryptShort {
        /// Whether the layer is sealed.
        sealed: bool,
        /// The fewest bytes it can hold.
        min: usize,
        /// The bytes it holds.
        len: usize,
    },
    /// The X25519 key agreement of a sealed layer failed.
    KeyAgreement,
    /// Decryption failed: another key, or altered bytes.
    Decrypt,
    /// A compressed layer is not valid.
    Decompress,
    /// A compressed layer opens to more than `DECOMPRESSED_MAX_BYTES`.
    TooLarge,
}

impl fmt::Display for EnvelopeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EnvelopeError::Short => f.write_str("payload is too short to hold a format prefix"),
            EnvelopeError::UnexpectedPrefix(prefix) => {
                write!(
                    f,
                    "unexpected payload prefix {:?}",
                    String::from_utf8_lossy(prefix)
                )
            }
            // The texts of the SDK's `RuntimeDecryptionError`s.
            EnvelopeError::NoKey => f.write_str(
                "Encrypted data encountered but no encryption key is available. Encryption is not configured or no key was provided for this run.",
            ),
            EnvelopeError::NoSealKey => f.write_str(
                "Sealed data encountered but no run keypair is available. Opening a sealed payload requires the run's own encryption key material; a symmetric key or a seal-only target cannot decrypt it.",
            ),
            EnvelopeError::DecryptShort { sealed, min, len } => write!(
                f,
                "{} too short: expected at least {min} bytes, got {len}",
                if *sealed { "Sealed payload" } else { "Encrypted data" }
            ),
            EnvelopeError::KeyAgreement => {
                f.write_str("X25519 key agreement failed while opening a sealed payload")
            }
            // WebCrypto's message for a tag that does not verify.
            EnvelopeError::Decrypt => f.write_str(
                "AES-256-GCM decryption failed: The operation failed for an operation-specific reason",
            ),
            EnvelopeError::Decompress => f.write_str("payload could not be decompressed"),
            EnvelopeError::TooLarge => {
                write!(
                    f,
                    "payload decompresses to more than {DECOMPRESSED_MAX_BYTES} bytes"
                )
            }
        }
    }
}

impl std::error::Error for EnvelopeError {}

impl EnvelopeError {
    /// Whether the SDK throws the failure as a `RuntimeDecryptionError`: a
    /// missing key, or an encrypted or sealed layer that does not open.
    /// Retrying the delivery opens it no better.
    pub fn is_decryption(&self) -> bool {
        matches!(
            self,
            EnvelopeError::NoKey
                | EnvelopeError::NoSealKey
                | EnvelopeError::DecryptShort { .. }
                | EnvelopeError::KeyAgreement
                | EnvelopeError::Decrypt
        )
    }

    /// The SDK's `RuntimeDecryptionError` of a decryption failure.
    pub fn decryption_error(&self) -> ErrorRecord {
        ErrorRecord::decryption(&self.to_string())
    }
}

/// Wraps devalue text in the envelope. Text of at least
/// `COMPRESSION_MIN_BYTES`, prefix included, is compressed with `compression`
/// when that saves at least 5%.
pub fn wrap(
    text: &[u8],
    compression: Compression,
    encryption: Encryption<'_>,
    entropy: &mut Entropy,
) -> Vec<u8> {
    let mut data = prefixed(PREFIX_DEVALUE, text);
    if let Some(compressed) = compress(&data, compression) {
        data = compressed;
    }
    match encryption {
        Encryption::None => data,
        Encryption::Run(keys) => {
            let mut nonce = [0u8; NONCE_LENGTH];
            entropy.fill(&mut nonce);
            prefixed(PREFIX_ENCRYPTED, &aes_encrypt(&keys.aes, &nonce, &data))
        }
        Encryption::Sealed(recipient) => {
            let mut ephemeral = [0u8; KEY_LENGTH];
            let mut nonce = [0u8; NONCE_LENGTH];
            entropy.fill(&mut ephemeral);
            entropy.fill(&mut nonce);
            let ephemeral = StaticSecret::from(ephemeral);
            let ephemeral_public = PublicKey::from(&ephemeral);
            let recipient = PublicKey::from(*recipient);
            let shared = ephemeral.diffie_hellman(&recipient);
            let key = content_key(shared.as_bytes(), &ephemeral_public, &recipient);
            let mut out = Vec::with_capacity(
                PREFIX_LENGTH + KEY_LENGTH + NONCE_LENGTH + data.len() + TAG_LENGTH,
            );
            out.extend_from_slice(PREFIX_SEALED);
            out.extend_from_slice(ephemeral_public.as_bytes());
            out.extend_from_slice(&aes_encrypt(&key, &nonce, &data));
            out
        }
    }
}

/// Opens a payload to its devalue text. Encrypted payloads need the run's
/// keys.
pub fn open(payload: &[u8], keys: Option<&RunKeys>) -> Result<Vec<u8>, EnvelopeError> {
    let mut value = open_value(payload, keys)?;
    value.drain(..PREFIX_LENGTH);
    Ok(value)
}

/// Opens a payload to its value as the SDK reads it: `devl`, then the
/// devalue text. Encrypted payloads need the run's keys.
pub fn open_value(payload: &[u8], keys: Option<&RunKeys>) -> Result<Vec<u8>, EnvelopeError> {
    let (prefix, rest) = split(payload)?;
    let decrypted;
    let mut data = payload;
    match prefix {
        PREFIX_ENCRYPTED => {
            let keys = keys.ok_or(EnvelopeError::NoKey)?;
            decrypted = aes_decrypt(&keys.aes, rest)?;
            data = &decrypted;
        }
        PREFIX_SEALED => {
            let keys = keys.ok_or(EnvelopeError::NoSealKey)?;
            decrypted = unseal(keys, rest)?;
            data = &decrypted;
        }
        _ => {}
    }
    let (prefix, rest) = split(data)?;
    let decompressed;
    match prefix {
        PREFIX_ZSTD => {
            decompressed = zstd()
                .ok_or(EnvelopeError::Decompress)?
                .decompress(rest, DECOMPRESSED_MAX_BYTES)?;
            data = &decompressed;
        }
        PREFIX_GZIP => {
            decompressed = read_bounded(
                flate2::read::GzDecoder::new(rest),
                0,
                DECOMPRESSED_MAX_BYTES,
            )?;
            data = &decompressed;
        }
        _ => {}
    }
    let (prefix, _) = split(data)?;
    if prefix != PREFIX_DEVALUE {
        return Err(EnvelopeError::UnexpectedPrefix(*prefix));
    }
    Ok(data.to_vec())
}

/// Returns the prefix of a payload's outer layer, or `None` when it is
/// shorter than a prefix.
pub fn outer_prefix(payload: &[u8]) -> Option<&[u8; 4]> {
    split(payload).ok().map(|(prefix, _)| prefix)
}

fn split(data: &[u8]) -> Result<(&[u8; 4], &[u8]), EnvelopeError> {
    let (prefix, rest) = data
        .split_first_chunk::<PREFIX_LENGTH>()
        .ok_or(EnvelopeError::Short)?;
    Ok((prefix, rest))
}

fn prefixed(prefix: &[u8; 4], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(PREFIX_LENGTH + data.len());
    out.extend_from_slice(prefix);
    out.extend_from_slice(data);
    out
}

/// Compresses data, returning `None` when it is too short or the
/// compressed layer would not save at least 5%. zstd falls back to gzip
/// when there is no zstd to compress with.
fn compress(data: &[u8], compression: Compression) -> Option<Vec<u8>> {
    compress_with(data, compression, zstd())
}

/// Compresses data as `compress` does, with `zstd` as the zstd.
fn compress_with(
    data: &[u8],
    compression: Compression,
    zstd: Option<&dyn Zstd>,
) -> Option<Vec<u8>> {
    if data.len() < COMPRESSION_MIN_BYTES {
        return None;
    }
    let (prefix, compressed) = match compression {
        Compression::None => return None,
        Compression::Zstd => match zstd.and_then(|zstd| zstd.compress(data)) {
            Some(compressed) => (PREFIX_ZSTD, compressed),
            None => (PREFIX_GZIP, gzip(data)),
        },
        Compression::Gzip => (PREFIX_GZIP, gzip(data)),
    };
    // Kept only when the wrapped layer is under 95% of the input, as the
    // SDK computes it.
    let wrapped = (PREFIX_LENGTH + compressed.len()) as f64;
    if wrapped >= data.len() as f64 * 0.95 {
        return None;
    }
    Some(prefixed(prefix, &compressed))
}

/// gzip at the default level, as the Workflow SDK's `CompressionStream`
/// writes it.
fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(data)
        .expect("writing to a Vec does not fail");
    encoder.finish().expect("writing to a Vec does not fail")
}

/// Reads a decompressing reader to its end, into a buffer of `capacity`
/// bytes to start with, failing with [`EnvelopeError::TooLarge`] past
/// `max` bytes.
pub fn read_bounded(
    reader: impl Read,
    capacity: usize,
    max: usize,
) -> Result<Vec<u8>, EnvelopeError> {
    let mut out = Vec::with_capacity(capacity);
    reader
        .take(max as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|_| EnvelopeError::Decompress)?;
    if out.len() > max {
        return Err(EnvelopeError::TooLarge);
    }
    Ok(out)
}

/// Returns `[nonce][ciphertext and tag]`.
fn aes_encrypt(key: &[u8; KEY_LENGTH], nonce: &[u8; NONCE_LENGTH], data: &[u8]) -> Vec<u8> {
    let cipher = Aes256Gcm::new(key.into());
    let sealed = cipher
        .encrypt(Nonce::from_slice(nonce), data)
        .expect("AES-GCM encrypts any payload under 64 GiB");
    let mut out = Vec::with_capacity(NONCE_LENGTH + sealed.len());
    out.extend_from_slice(nonce);
    out.extend_from_slice(&sealed);
    out
}

fn aes_decrypt(key: &[u8; KEY_LENGTH], data: &[u8]) -> Result<Vec<u8>, EnvelopeError> {
    if data.len() < NONCE_LENGTH + TAG_LENGTH {
        return Err(EnvelopeError::DecryptShort {
            sealed: false,
            min: NONCE_LENGTH + TAG_LENGTH,
            len: data.len(),
        });
    }
    let (nonce, sealed) = data.split_at(NONCE_LENGTH);
    Aes256Gcm::new(key.into())
        .decrypt(Nonce::from_slice(nonce), sealed)
        .map_err(|_| EnvelopeError::Decrypt)
}

/// Opens `[ephemeral public key][nonce][ciphertext and tag]`.
fn unseal(keys: &RunKeys, data: &[u8]) -> Result<Vec<u8>, EnvelopeError> {
    let min = KEY_LENGTH + NONCE_LENGTH + TAG_LENGTH;
    if data.len() < min {
        return Err(EnvelopeError::DecryptShort {
            sealed: true,
            min,
            len: data.len(),
        });
    }
    let (ephemeral, rest) = data
        .split_first_chunk::<KEY_LENGTH>()
        .ok_or(EnvelopeError::Decrypt)?;
    let ephemeral = PublicKey::from(*ephemeral);
    let (secret, public) = keys.pair();
    let shared = secret.diffie_hellman(&ephemeral);
    // WebCrypto refuses a low-order point's all-zero secret, so the core does too.
    if !shared.was_contributory() {
        return Err(EnvelopeError::KeyAgreement);
    }
    let key = content_key(shared.as_bytes(), &ephemeral, public);
    aes_decrypt(&key, rest)
}

/// The AES key of a sealed payload: HKDF-SHA256 of the shared secret, with
/// the ephemeral and recipient public keys in its info.
fn content_key(
    shared: &[u8; KEY_LENGTH],
    ephemeral: &PublicKey,
    recipient: &PublicKey,
) -> [u8; KEY_LENGTH] {
    let mut info = Vec::with_capacity(CONTENT_KEY_INFO.len() + 2 * KEY_LENGTH);
    info.extend_from_slice(CONTENT_KEY_INFO);
    info.extend_from_slice(ephemeral.as_bytes());
    info.extend_from_slice(recipient.as_bytes());
    let mut key = [0u8; KEY_LENGTH];
    hkdf(shared, &info, &mut key);
    key
}

/// HKDF-SHA256 with a salt of 32 zero bytes.
fn hkdf(material: &[u8], info: &[u8], out: &mut [u8; KEY_LENGTH]) {
    Hkdf::<Sha256>::new(Some(&[0u8; 32]), material)
        .expand(info, out)
        .expect("32 bytes is a valid HKDF-SHA256 length");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decompression_is_bounded() {
        let data = vec![b'a'; DECOMPRESSED_MAX_BYTES + 1];
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&data).unwrap();
        let payload = prefixed(PREFIX_GZIP, &encoder.finish().unwrap());
        assert_eq!(open(&payload, None), Err(EnvelopeError::TooLarge));
    }

    #[test]
    fn zstd_is_one_frame_with_its_content_size_and_no_checksum() {
        let text: Vec<u8> = (0..4000u32).flat_map(|i| i.to_le_bytes()).collect();
        let data = prefixed(PREFIX_DEVALUE, &text);
        let compressed = compress(&data, Compression::Zstd).unwrap();
        let (prefix, frame) = split(&compressed).unwrap();
        assert_eq!(prefix, PREFIX_ZSTD);
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(frame).ok(),
            Some(Some(data.len() as u64))
        );
        // The frame header descriptor's checksum flag.
        assert_eq!(frame[4] & 0b100, 0);
        assert_eq!(open(&compressed, None), Ok(text));
    }

    #[test]
    fn without_zstd_payloads_are_compressed_with_gzip() {
        let data = prefixed(PREFIX_DEVALUE, &[b'a'; 4096]);
        let compressed = compress_with(&data, Compression::Zstd, None).unwrap();
        assert_eq!(outer_prefix(&compressed), Some(PREFIX_GZIP));
        assert_eq!(open(&compressed, None), Ok(vec![b'a'; 4096]));
    }

    #[test]
    fn zstd_decompression_is_bounded() {
        let frame = zstd::bulk::compress(&vec![b'a'; 2048], ZSTD_LEVEL).unwrap();
        assert_eq!(
            LibZstd.decompress(&frame, 2047),
            Err(EnvelopeError::TooLarge)
        );
        assert_eq!(LibZstd.decompress(&frame, 2048), Ok(vec![b'a'; 2048]));
    }

    #[test]
    fn sealing_refuses_a_low_order_point() {
        let keys = RunKeys::new(&[7; 32]);
        let mut sealed = vec![0u8; KEY_LENGTH + NONCE_LENGTH + TAG_LENGTH];
        sealed[..KEY_LENGTH].fill(0);
        assert_eq!(unseal(&keys, &sealed), Err(EnvelopeError::KeyAgreement));
    }

    #[test]
    fn the_key_pair_is_derived_on_first_use() {
        let keys = RunKeys::new(&[7; 32]);
        let mut entropy = Entropy::new([9; 32]);
        let encrypted = wrap(
            b"[1]",
            Compression::None,
            Encryption::Run(&keys),
            &mut entropy,
        );
        assert_eq!(open(&encrypted, Some(&keys)), Ok(b"[1]".to_vec()));
        assert!(keys.pair.get().is_none());
        let clone = keys.clone();

        let public = keys.public_key();
        assert!(keys.pair.get().is_some());
        let sealed = wrap(
            b"[2]",
            Compression::None,
            Encryption::Sealed(&public),
            &mut entropy,
        );
        for keys in [&keys, &keys.clone(), &clone] {
            assert_eq!(open(&sealed, Some(keys)), Ok(b"[2]".to_vec()));
            assert_eq!(keys.public_key(), public);
        }
    }

    #[test]
    fn a_lazy_key_pair_is_the_eager_one() {
        for byte in 0..=u8::MAX {
            let mut run_key = [byte; KEY_LENGTH];
            run_key[usize::from(byte) % KEY_LENGTH] ^= 0x5a;
            let mut scalar = [0u8; KEY_LENGTH];
            hkdf(&run_key, SCALAR_INFO, &mut scalar);
            let secret = StaticSecret::from(scalar);

            let keys = RunKeys::new(&run_key);
            assert_eq!(keys.public_key(), PublicKey::from(&secret).to_bytes());
            assert_eq!(keys.pair().0.to_bytes(), secret.to_bytes());
        }
    }

    #[test]
    fn run_keys_are_shared_between_threads() {
        fn shared<T: Send + Sync + Clone + std::panic::UnwindSafe + std::panic::RefUnwindSafe>(
            _: &T,
        ) {
        }
        let keys = RunKeys::new(&[7; 32]);
        shared(&keys);
        let public = RunKeys::new(&[7; 32]).public_key();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| assert_eq!(keys.public_key(), public));
            }
        });
    }
}
