use crate::config::OssConfig;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::{io, path::Path};

pub type OssError = Box<dyn std::error::Error + Send + Sync>;
type Result<T, E = OssError> = std::result::Result<T, E>;
type HmacSha256 = Hmac<Sha256>;
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

pub(crate) async fn get_file(
  config: &OssConfig,
  key: &str,
  path: &Path,
  maximum_size: u64,
) -> Result<()> {
  let (url, headers) = signed(config, "GET", key, EMPTY_SHA256, Utc::now())?;
  let mut response = client()?
    .get(url)
    .headers(headers)
    .send()
    .await?
    .error_for_status()?;
  if response
    .content_length()
    .is_some_and(|size| size > maximum_size)
  {
    return Err(io::Error::other("OSS object exceeds declared size limit").into());
  }
  let mut output = tokio::fs::File::create(path).await?;
  let mut size = 0u64;
  use tokio::io::AsyncWriteExt;
  while let Some(chunk) = response.chunk().await? {
    size = size
      .checked_add(chunk.len() as u64)
      .ok_or_else(|| io::Error::other("OSS object size overflow"))?;
    if size > maximum_size {
      return Err(io::Error::other("OSS object exceeds declared size limit").into());
    }
    output.write_all(&chunk).await?;
  }
  output.sync_all().await?;
  Ok(())
}

fn client() -> Result<reqwest::Client> {
  Ok(
    reqwest::Client::builder()
      .redirect(reqwest::redirect::Policy::none())
      .timeout(std::time::Duration::from_secs(300))
      .build()?,
  )
}

fn signed(
  config: &OssConfig,
  method: &str,
  key: &str,
  payload_hash: &str,
  now: DateTime<Utc>,
) -> Result<(reqwest::Url, reqwest::header::HeaderMap)> {
  validate_key(key)?;
  validate_sha256(payload_hash)?;
  let object_path = format!("/shtechcraft/{}", encode_key(key));
  let mut url = reqwest::Url::parse(&config.endpoint)?;
  let canonical_uri = if config.force_path_style {
    format!("/{}{}", encode(&config.bucket), object_path)
  } else {
    let endpoint_host = url
      .host_str()
      .ok_or_else(|| io::Error::other("OSS endpoint has no host"))?
      .to_owned();
    url
      .set_host(Some(&format!("{}.{}", config.bucket, endpoint_host)))
      .map_err(|_| io::Error::other("invalid OSS bucket or endpoint host"))?;
    object_path
  };
  url.set_path(&canonical_uri);
  let host = match url.port() {
    Some(port) => format!("{}:{port}", url.host_str().unwrap()),
    None => url.host_str().unwrap().to_string(),
  };
  let timestamp = now.format("%Y%m%dT%H%M%SZ").to_string();
  let date = now.format("%Y%m%d").to_string();
  let canonical_headers =
    format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{timestamp}\n");
  let signed_headers = "host;x-amz-content-sha256;x-amz-date";
  let canonical_request =
    format!("{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
  let scope = format!("{date}/{}/s3/aws4_request", config.region);
  let string_to_sign = format!(
    "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
    hex::encode(Sha256::digest(canonical_request.as_bytes()))
  );
  let date_key = hmac(
    format!("AWS4{}", config.secret_access_key).as_bytes(),
    date.as_bytes(),
  )?;
  let region_key = hmac(&date_key, config.region.as_bytes())?;
  let service_key = hmac(&region_key, b"s3")?;
  let signing_key = hmac(&service_key, b"aws4_request")?;
  let signature = hex::encode(hmac(&signing_key, string_to_sign.as_bytes())?);
  let authorization = format!(
    "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
    config.access_key_id
  );
  let mut headers = reqwest::header::HeaderMap::new();
  headers.insert("x-amz-content-sha256", payload_hash.parse()?);
  headers.insert("x-amz-date", timestamp.parse()?);
  headers.insert(reqwest::header::AUTHORIZATION, authorization.parse()?);
  Ok((url, headers))
}

fn hmac(key: &[u8], value: &[u8]) -> Result<Vec<u8>> {
  let mut mac = HmacSha256::new_from_slice(key)?;
  mac.update(value);
  Ok(mac.finalize().into_bytes().to_vec())
}

fn validate_key(key: &str) -> Result<()> {
  if key.is_empty()
    || key.starts_with('/')
    || key.contains(['\\', '\r', '\n'])
    || key
      .split('/')
      .any(|part| part.is_empty() || part == "." || part == "..")
  {
    return Err(io::Error::other("OSS object key must be a canonical relative path").into());
  }
  Ok(())
}

fn validate_sha256(value: &str) -> Result<()> {
  if value.len() != 64
    || !value
      .bytes()
      .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
  {
    return Err(io::Error::other("SHA-256 must be 64 lowercase hexadecimal characters").into());
  }
  Ok(())
}

fn encode_key(value: &str) -> String {
  value.split('/').map(encode).collect::<Vec<_>>().join("/")
}

fn encode(value: &str) -> String {
  let mut encoded = String::new();
  for byte in value.bytes() {
    if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
      encoded.push(byte as char);
    } else {
      encoded.push_str(&format!("%{byte:02X}"));
    }
  }
  encoded
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn signature_is_deterministic_and_keys_are_canonical() {
    let config = OssConfig {
      endpoint: "https://s3.example.com".into(),
      region: "cn-test-1".into(),
      bucket: "packs".into(),
      access_key_id: "access".into(),
      secret_access_key: "secret".into(),
      force_path_style: true,
      shared_cache_dir: None,
    };
    let now = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
      .unwrap()
      .to_utc();
    let (url, first) = signed(&config, "GET", "cas/sha256/ab/a b.jar", EMPTY_SHA256, now).unwrap();
    let (_, second) = signed(&config, "GET", "cas/sha256/ab/a b.jar", EMPTY_SHA256, now).unwrap();
    assert_eq!(
      url.as_str(),
      "https://s3.example.com/packs/shtechcraft/cas/sha256/ab/a%20b.jar"
    );
    assert_eq!(
      first[reqwest::header::AUTHORIZATION],
      second[reqwest::header::AUTHORIZATION]
    );
    assert!(validate_key("../secret").is_err());
    assert!(
      first[reqwest::header::AUTHORIZATION]
        .to_str()
        .unwrap()
        .ends_with("Signature=a7511dc99404fa01940375c0c2b425f5100f7e318e20335355c074aa78c2dc7a")
    );
    assert!(validate_key("a//b").is_err());
  }
}
