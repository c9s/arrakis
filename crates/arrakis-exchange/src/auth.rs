//! Request signing primitives. Each exchange combines them differently
//! (hex or base64, SHA-256/384/512, what goes into the payload); the
//! adapter decides that, this module only computes.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256, Sha384, Sha512};

fn hmac<M: Mac + KeyInit>(secret: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut mac = <M as KeyInit>::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(payload);
    mac.finalize().into_bytes().to_vec()
}

pub fn hmac_sha256(secret: &[u8], payload: &[u8]) -> Vec<u8> {
    hmac::<Hmac<Sha256>>(secret, payload)
}

pub fn hmac_sha384(secret: &[u8], payload: &[u8]) -> Vec<u8> {
    hmac::<Hmac<Sha384>>(secret, payload)
}

pub fn hmac_sha512(secret: &[u8], payload: &[u8]) -> Vec<u8> {
    hmac::<Hmac<Sha512>>(secret, payload)
}

/// Lowercase hex HMAC-SHA256 (Binance, Bybit, MAX).
pub fn hmac_sha256_hex(secret: &str, payload: &str) -> String {
    hex::encode(hmac_sha256(secret.as_bytes(), payload.as_bytes()))
}

/// Base64 HMAC-SHA256 (OKX, KuCoin, Bitget).
pub fn hmac_sha256_base64(secret: &str, payload: &str) -> String {
    base64_encode(hmac_sha256(secret.as_bytes(), payload.as_bytes()))
}

pub fn sha256_hex(payload: &[u8]) -> String {
    hex::encode(Sha256::digest(payload))
}

pub fn base64_encode(bytes: impl AsRef<[u8]>) -> String {
    STANDARD.encode(bytes)
}

pub fn base64_decode(text: &str) -> Result<Vec<u8>, base64::DecodeError> {
    STANDARD.decode(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    // RFC 4231, test case 2.
    const KEY: &str = "Jefe";
    const DATA: &str = "what do ya want for nothing?";

    #[test]
    fn rfc4231_vectors() {
        assert_eq!(
            hmac_sha256_hex(KEY, DATA),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        assert_eq!(
            hex::encode(hmac_sha384(KEY.as_bytes(), DATA.as_bytes())),
            "af45d2e376484031617f78d2b58a6b1b9c7ef464f5a01b47e42ec3736322445e8e2240ca5e69e2c78b3239ecfab21649"
        );
        assert_eq!(
            hex::encode(hmac_sha512(KEY.as_bytes(), DATA.as_bytes())),
            "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea2505549758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737"
        );
        let b64 = hmac_sha256_base64(KEY, DATA);
        assert_eq!(
            hex::encode(base64_decode(&b64).unwrap()),
            hmac_sha256_hex(KEY, DATA)
        );
    }
}
