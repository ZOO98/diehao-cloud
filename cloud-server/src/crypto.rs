// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Copyright (c) 2026 ZOO98
// Cryptographic primitives for Diehao Cloud Server:
// - AES-256-GCM at-rest encryption for Muse Cookies & proxy secrets
// - PBKDF2-HMAC-SHA256 password hashing (150k rounds)
// - RFC-6238 TOTP 2FA verification
// - Constant-time equality & cryptographically secure random tokens

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine as _;
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rand::RngCore;
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

const PBKDF2_ROUNDS: u32 = 150_000;

pub fn derive_master_key(raw_key: &str) -> [u8; 32] {
  let mut hasher = Sha256::new();
  hasher.update(b"diehao-cloud-master-v1:");
  hasher.update(raw_key.as_bytes());
  hasher.finalize().into()
}

pub fn encrypt_secret(key: &[u8; 32], plaintext: &str) -> Result<String, String> {
  if plaintext.is_empty() {
    return Ok(String::new());
  }
  let cipher = Aes256Gcm::new_from_slice(key).map_err(|e| format!("cipher init: {e}"))?;
  let mut nonce_bytes = [0u8; 12];
  rand::thread_rng().fill_bytes(&mut nonce_bytes);
  let ct = cipher
    .encrypt(Nonce::from_slice(&nonce_bytes), plaintext.as_bytes())
    .map_err(|e| format!("encrypt failed: {e}"))?;
  let mut combined = Vec::with_capacity(12 + ct.len());
  combined.extend_from_slice(&nonce_bytes);
  combined.extend_from_slice(&ct);
  Ok(format!(
    "enc1:{}",
    base64::engine::general_purpose::STANDARD.encode(combined)
  ))
}

pub fn decrypt_secret(key: &[u8; 32], stored: &str) -> Result<String, String> {
  if stored.is_empty() {
    return Ok(String::new());
  }
  let b64 = stored
    .strip_prefix("enc1:")
    .ok_or_else(|| "invalid secret envelope prefix".to_string())?;
  let raw = base64::engine::general_purpose::STANDARD
    .decode(b64)
    .map_err(|e| format!("decode secret failed: {e}"))?;
  if raw.len() < 13 {
    return Err("truncated secret envelope".to_string());
  }
  let cipher = Aes256Gcm::new_from_slice(key).map_err(|e| format!("cipher init: {e}"))?;
  let pt = cipher
    .decrypt(Nonce::from_slice(&raw[..12]), &raw[12..])
    .map_err(|_| "decrypt failed (master key mismatch or corrupted data)".to_string())?;
  String::from_utf8(pt).map_err(|e| format!("secret utf8 error: {e}"))
}

pub fn hash_password(password: &str) -> String {
  let mut salt = [0u8; 16];
  rand::thread_rng().fill_bytes(&mut salt);
  let mut out = [0u8; 32];
  pbkdf2_hmac::<Sha256>(password.as_bytes(), &salt, PBKDF2_ROUNDS, &mut out);
  let s_b64 = base64::engine::general_purpose::STANDARD.encode(salt);
  let h_b64 = base64::engine::general_purpose::STANDARD.encode(out);
  format!("pbkdf2$sha256${PBKDF2_ROUNDS}${s_b64}${h_b64}")
}

pub fn verify_password(password: &str, stored: &str) -> bool {
  let parts: Vec<&str> = stored.split('$').collect();
  if parts.len() != 5 || parts[0] != "pbkdf2" || parts[1] != "sha256" {
    return false;
  }
  let Ok(rounds) = parts[2].parse::<u32>() else {
    return false;
  };
  let Ok(salt) = base64::engine::general_purpose::STANDARD.decode(parts[3]) else {
    return false;
  };
  let Ok(expected) = base64::engine::general_purpose::STANDARD.decode(parts[4]) else {
    return false;
  };
  if expected.len() != 32 {
    return false;
  }
  let mut actual = [0u8; 32];
  pbkdf2_hmac::<Sha256>(password.as_bytes(), &salt, rounds, &mut actual);
  constant_time_eq(&actual, &expected)
}

pub fn sha256_hex(input: &str) -> String {
  let mut h = Sha256::new();
  h.update(input.as_bytes());
  let bytes = h.finalize();
  bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn random_token(bytes_len: usize) -> String {
  let mut buf = vec![0u8; bytes_len];
  rand::thread_rng().fill_bytes(&mut buf);
  base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf)
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
  if a.len() != b.len() {
    return false;
  }
  let mut diff = 0u8;
  for (x, y) in a.iter().zip(b.iter()) {
    diff |= x ^ y;
  }
  diff == 0
}

const BASE32_ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

pub fn generate_totp_secret_base32() -> String {
  let mut raw = [0u8; 20];
  rand::thread_rng().fill_bytes(&mut raw);
  base32_encode(&raw)
}

fn base32_encode(data: &[u8]) -> String {
  let mut out = String::new();
  let mut buffer: u32 = 0;
  let mut bits_left = 0;
  for &b in data {
    buffer = (buffer << 8) | (b as u32);
    bits_left += 8;
    while bits_left >= 5 {
      let idx = ((buffer >> (bits_left - 5)) & 0x1f) as usize;
      out.push(BASE32_ALPHABET[idx] as char);
      bits_left -= 5;
    }
  }
  if bits_left > 0 {
    let idx = ((buffer << (5 - bits_left)) & 0x1f) as usize;
    out.push(BASE32_ALPHABET[idx] as char);
  }
  out
}

fn base32_decode(input: &str) -> Option<Vec<u8>> {
  let mut out = Vec::new();
  let mut buffer: u32 = 0;
  let mut bits_left = 0;
  for ch in input.trim().to_ascii_uppercase().bytes() {
    if ch == b'=' || ch == b' ' || ch == b'-' {
      continue;
    }
    let val = BASE32_ALPHABET.iter().position(|&c| c == ch)? as u32;
    buffer = (buffer << 5) | val;
    bits_left += 5;
    if bits_left >= 8 {
      out.push(((buffer >> (bits_left - 8)) & 0xff) as u8);
      bits_left -= 8;
    }
  }
  Some(out)
}

fn totp_at(secret_bytes: &[u8], counter: u64) -> String {
  let mut mac = <Hmac<Sha1> as hmac::Mac>::new_from_slice(secret_bytes).expect("HMAC key");
  mac.update(&counter.to_be_bytes());
  let hash = mac.finalize().into_bytes();
  let offset = (hash[hash.len() - 1] & 0x0f) as usize;
  let binary = (((hash[offset] & 0x7f) as u32) << 24)
    | ((hash[offset + 1] as u32) << 16)
    | ((hash[offset + 2] as u32) << 8)
    | (hash[offset + 3] as u32);
  format!("{:06}", binary % 1_000_000)
}

pub fn verify_totp_code(secret_base32: &str, code: &str) -> bool {
  let clean = code.trim();
  if clean.len() != 6 || !clean.bytes().all(|b| b.is_ascii_digit()) {
    return false;
  }
  let Some(secret_bytes) = base32_decode(secret_base32) else {
    return false;
  };
  let now_step = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_secs() / 30)
    .unwrap_or(0);
  for delta in [-1i64, 0, 1] {
    let step = (now_step as i64 + delta).max(0) as u64;
    let expected = totp_at(&secret_bytes, step);
    if constant_time_eq(clean.as_bytes(), expected.as_bytes()) {
      return true;
    }
  }
  false
}

pub fn mask_secret(raw: &str) -> String {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return String::new();
  }
  let chars: Vec<char> = trimmed.chars().collect();
  if chars.len() <= 10 {
    return "••••••••".to_string();
  }
  let head: String = chars.iter().take(4).collect();
  let tail: String = chars.iter().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
  format!("{head}••••••{tail}")
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn secret_roundtrip_and_password_verify() {
    let key = derive_master_key("unit-test-key");
    let enc = encrypt_secret(&key, "cookie=abc123; session=xyz").unwrap();
    assert!(enc.starts_with("enc1:"));
    assert_ne!(enc, "cookie=abc123; session=xyz");
    let dec = decrypt_secret(&key, &enc).unwrap();
    assert_eq!(dec, "cookie=abc123; session=xyz");

    let ph = hash_password("MyStr0ngP@ss!");
    assert!(verify_password("MyStr0ngP@ss!", &ph));
    assert!(!verify_password("wrong", &ph));
  }

  #[test]
  fn totp_roundtrip() {
    let sec = generate_totp_secret_base32();
    let bytes = base32_decode(&sec).unwrap();
    let step = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_secs()
      / 30;
    let code = totp_at(&bytes, step);
    assert!(verify_totp_code(&sec, &code));
    assert!(!verify_totp_code(&sec, "000000") || code == "000000");
  }
}
