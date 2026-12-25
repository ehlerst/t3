use crate::auth::AwsCredentials;
use chrono::{DateTime, Datelike, Timelike, Utc};
use hmac::{Hmac, KeyInit, Mac};
use http::{HeaderMap, HeaderValue};
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use url::Url;

type HmacSha256 = Hmac<Sha256>;

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";

/// Formats a UTC timestamp into stack-allocated `YYYYMMDDTHHMMSSZ` (16 ASCII bytes).
#[optimize(speed)]
#[inline]
fn format_amz_date(now: DateTime<Utc>) -> [u8; 16] {
    let year = now.year() as u32;
    let month = now.month();
    let day = now.day();
    let hour = now.hour();
    let min = now.minute();
    let sec = now.second();
    [
        b'0' + ((year / 1000) % 10) as u8,
        b'0' + ((year / 100) % 10) as u8,
        b'0' + ((year / 10) % 10) as u8,
        b'0' + (year % 10) as u8,
        b'0' + (month / 10) as u8,
        b'0' + (month % 10) as u8,
        b'0' + (day / 10) as u8,
        b'0' + (day % 10) as u8,
        b'T',
        b'0' + (hour / 10) as u8,
        b'0' + (hour % 10) as u8,
        b'0' + (min / 10) as u8,
        b'0' + (min % 10) as u8,
        b'0' + (sec / 10) as u8,
        b'0' + (sec % 10) as u8,
        b'Z',
    ]
}

#[optimize(speed)]
#[inline]
fn hex_encode_32(bytes: &[u8; 32]) -> [u8; 64] {
    let mut out = [0u8; 64];
    for (i, &b) in bytes.iter().enumerate() {
        out[i * 2] = HEX_LOWER[(b >> 4) as usize];
        out[i * 2 + 1] = HEX_LOWER[(b & 0x0F) as usize];
    }
    out
}

#[derive(Debug, Default)]
pub struct SigV4Signer {
    cached_key: RwLock<Option<(String, String, [u8; 32])>>,
}

impl SigV4Signer {
    pub fn new() -> Self {
        Self {
            cached_key: RwLock::new(None),
        }
    }

    #[optimize(speed)]
    fn derive_signing_key(&self, secret: &str, date_stamp: &str, region: &str) -> [u8; 32] {
        {
            let guard = self.cached_key.read();
            if let Some((ref d, ref r, key)) = *guard
                && d == date_stamp
                && r == region
            {
                return key;
            }
        }

        let mut k_secret = Vec::with_capacity(4 + secret.len());
        k_secret.extend_from_slice(b"AWS4");
        k_secret.extend_from_slice(secret.as_bytes());

        let k_date = hmac_sha256(&k_secret, date_stamp.as_bytes());
        let k_region = hmac_sha256(&k_date, region.as_bytes());
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");

        let mut guard = self.cached_key.write();
        *guard = Some((date_stamp.to_string(), region.to_string(), k_signing));
        k_signing
    }

    #[optimize(speed)]
    #[allow(clippy::too_many_arguments)]
    pub fn sign_request(
        &self,
        method: &str,
        url: &Url,
        headers: &mut HeaderMap,
        payload_hash: &str,
        creds: &AwsCredentials,
        region: &str,
        now: DateTime<Utc>,
    ) {
        let amz_date_bytes = format_amz_date(now);
        // Safety: `format_amz_date` writes strictly ASCII digits, 'T', and 'Z'.
        let amz_date = unsafe { std::str::from_utf8_unchecked(&amz_date_bytes) };
        let date_stamp = &amz_date[..8];

        let host_base = url.host_str().unwrap_or("localhost");
        let host_val = match url.port() {
            Some(port) => {
                let mut h = String::with_capacity(host_base.len() + 6);
                let _ = write!(h, "{host_base}:{port}");
                HeaderValue::from_str(&h).unwrap()
            }
            None => HeaderValue::from_str(host_base).unwrap(),
        };

        headers.insert("host", host_val);
        headers.insert("x-amz-date", HeaderValue::from_str(amz_date).unwrap());
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_str(payload_hash).unwrap(),
        );

        if let Some(ref token) = creds.session_token
            && let Ok(val) = HeaderValue::from_str(token)
        {
            headers.insert("x-amz-security-token", val);
        }

        let canonical_uri = if url.path().is_empty() {
            "/"
        } else {
            url.path()
        };
        let canonical_query = canonicalize_query(url.query());

        // Stream canonical request directly into SHA-256 without allocating a full canonical
        // request string or cloning header value strings. Use a stack buffer for the common
        // case of <= 12 signed headers to avoid a heap Vec allocation per request.
        let mut signed_headers_str = String::with_capacity(64);
        let canonical_hash_hex = {
            let mut stack_headers: [(&str, &str); 12] = [("", ""); 12];
            let mut stack_len = 0usize;
            let mut heap_headers: Vec<(&str, &str)> = Vec::new();
            for (k, v) in headers.iter() {
                let name = k.as_str();
                if (name == "host"
                    || name.starts_with("x-amz-")
                    || name == "content-type"
                    || name == "content-md5"
                    || name == "if-match"
                    || name == "if-none-match")
                    && let Ok(s) = v.to_str()
                {
                    let pair = (name, s.trim());
                    if !heap_headers.is_empty() {
                        heap_headers.push(pair);
                    } else if stack_len < stack_headers.len() {
                        stack_headers[stack_len] = pair;
                        stack_len += 1;
                    } else {
                        heap_headers.reserve(headers.len());
                        heap_headers.extend_from_slice(&stack_headers);
                        heap_headers.push(pair);
                    }
                }
            }
            let signed_slice: &mut [(&str, &str)] = if heap_headers.is_empty() {
                &mut stack_headers[..stack_len]
            } else {
                &mut heap_headers[..]
            };
            signed_slice.sort_unstable_by(|a, b| a.0.cmp(b.0));

            let mut hasher = Sha256::new();
            hasher.update(method.as_bytes());
            hasher.update(b"\n");
            hasher.update(canonical_uri.as_bytes());
            hasher.update(b"\n");
            hasher.update(canonical_query.as_bytes());
            hasher.update(b"\n");

            for (i, (k, v)) in signed_slice.iter().enumerate() {
                hasher.update(k.as_bytes());
                hasher.update(b":");
                hasher.update(v.as_bytes());
                hasher.update(b"\n");
                if i > 0 {
                    signed_headers_str.push(';');
                }
                signed_headers_str.push_str(k);
            }

            hasher.update(b"\n");
            hasher.update(signed_headers_str.as_bytes());
            hasher.update(b"\n");
            hasher.update(payload_hash.as_bytes());

            let digest: [u8; 32] = hasher.finalize().into();
            hex_encode_32(&digest)
        };

        let signing_key = self.derive_signing_key(&creds.secret_access_key, date_stamp, region);
        let mut mac =
            HmacSha256::new_from_slice(&signing_key).expect("HMAC accepts any key length");
        mac.update(b"AWS4-HMAC-SHA256\n");
        mac.update(amz_date.as_bytes());
        mac.update(b"\n");
        mac.update(date_stamp.as_bytes());
        mac.update(b"/");
        mac.update(region.as_bytes());
        mac.update(b"/s3/aws4_request\n");
        mac.update(&canonical_hash_hex);
        let sig_raw: [u8; 32] = mac.finalize().into_bytes().into();
        let sig_hex_bytes = hex_encode_32(&sig_raw);
        let sig_hex = unsafe { std::str::from_utf8_unchecked(&sig_hex_bytes) };

        let mut auth_header = String::with_capacity(
            128 + creds.access_key_id.len() + region.len() + signed_headers_str.len(),
        );
        let _ = write!(
            auth_header,
            "AWS4-HMAC-SHA256 Credential={}/{date_stamp}/{region}/s3/aws4_request, SignedHeaders={signed_headers_str}, Signature={sig_hex}",
            creds.access_key_id
        );
        headers.insert(
            "authorization",
            HeaderValue::from_str(&auth_header).unwrap(),
        );
    }

    #[optimize(speed)]
    pub fn presign_url(
        &self,
        method: &str,
        base_url: &Url,
        creds: &AwsCredentials,
        region: &str,
        expires_secs: u64,
        now: DateTime<Utc>,
    ) -> String {
        let amz_date_bytes = format_amz_date(now);
        let amz_date = unsafe { std::str::from_utf8_unchecked(&amz_date_bytes) };
        let date_stamp = &amz_date[..8];

        let mut credential = String::with_capacity(creds.access_key_id.len() + region.len() + 26);
        let _ = write!(
            credential,
            "{}/{date_stamp}/{region}/s3/aws4_request",
            creds.access_key_id
        );

        let mut expires_buf = String::with_capacity(20);
        let _ = write!(expires_buf, "{expires_secs}");

        let mut url = base_url.clone();
        {
            let mut qp = url.query_pairs_mut();
            qp.append_pair("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
            qp.append_pair("X-Amz-Credential", &credential);
            qp.append_pair("X-Amz-Date", amz_date);
            qp.append_pair("X-Amz-Expires", &expires_buf);
            qp.append_pair("X-Amz-SignedHeaders", "host");
            if let Some(ref token) = creds.session_token {
                qp.append_pair("X-Amz-Security-Token", token);
            }
        }

        let canonical_uri = if url.path().is_empty() {
            "/"
        } else {
            url.path()
        };
        let canonical_query = canonicalize_query(url.query());
        let host_base = base_url.host_str().unwrap_or("localhost");

        let mut hasher = Sha256::new();
        hasher.update(method.as_bytes());
        hasher.update(b"\n");
        hasher.update(canonical_uri.as_bytes());
        hasher.update(b"\n");
        hasher.update(canonical_query.as_bytes());
        hasher.update(b"\nhost:");
        hasher.update(host_base.as_bytes());
        if let Some(port) = base_url.port() {
            let mut pbuf = String::with_capacity(6);
            let _ = write!(pbuf, ":{port}");
            hasher.update(pbuf.as_bytes());
        }
        hasher.update(b"\n\nhost\nUNSIGNED-PAYLOAD");
        let digest: [u8; 32] = hasher.finalize().into();
        let canonical_hash_hex = hex_encode_32(&digest);

        let signing_key = self.derive_signing_key(&creds.secret_access_key, date_stamp, region);
        let mut mac =
            HmacSha256::new_from_slice(&signing_key).expect("HMAC accepts any key length");
        mac.update(b"AWS4-HMAC-SHA256\n");
        mac.update(amz_date.as_bytes());
        mac.update(b"\n");
        mac.update(date_stamp.as_bytes());
        mac.update(b"/");
        mac.update(region.as_bytes());
        mac.update(b"/s3/aws4_request\n");
        mac.update(&canonical_hash_hex);
        let sig_raw: [u8; 32] = mac.finalize().into_bytes().into();
        let sig_hex_bytes = hex_encode_32(&sig_raw);
        let sig_hex = unsafe { std::str::from_utf8_unchecked(&sig_hex_bytes) };

        url.query_pairs_mut()
            .append_pair("X-Amz-Signature", sig_hex);
        url.into()
    }

    #[optimize(size)]
    #[allow(clippy::too_many_arguments)]
    pub fn verify_request_signature(
        &self,
        method: &str,
        uri_path: &str,
        raw_query: Option<&str>,
        headers: &HeaderMap,
        body: &[u8],
        creds: &AwsCredentials,
        region: &str,
    ) -> Result<(), String> {
        let auth_val = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| "Missing Authorization header".to_string())?;
        let rest = auth_val
            .strip_prefix("AWS4-HMAC-SHA256 ")
            .ok_or_else(|| "Unsupported Authorization scheme".to_string())?;

        let mut cred_part = None;
        let mut signed_headers_part = None;
        let mut sig_part = None;
        for part in rest.split(',') {
            let p = part.trim();
            if let Some(v) = p.strip_prefix("Credential=") {
                cred_part = Some(v);
            } else if let Some(v) = p.strip_prefix("SignedHeaders=") {
                signed_headers_part = Some(v);
            } else if let Some(v) = p.strip_prefix("Signature=") {
                sig_part = Some(v);
            }
        }

        let cred_str = cred_part.ok_or_else(|| "Missing Credential".to_string())?;
        let signed_headers_str =
            signed_headers_part.ok_or_else(|| "Missing SignedHeaders".to_string())?;
        let expected_sig = sig_part.ok_or_else(|| "Missing Signature".to_string())?;

        let amz_date = headers
            .get("x-amz-date")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| "Missing x-amz-date header".to_string())?;
        let payload_hash = headers
            .get("x-amz-content-sha256")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| "Missing x-amz-content-sha256 header".to_string())?;

        if payload_hash != "UNSIGNED-PAYLOAD" {
            let actual_hash = sha256_hex(body);
            if payload_hash != actual_hash {
                return Err(format!(
                    "x-amz-content-sha256 mismatch: header={payload_hash}, actual={actual_hash}"
                ));
            }
        }

        let date_stamp = amz_date
            .get(..8)
            .ok_or_else(|| "Invalid x-amz-date".to_string())?;
        let expected_scope = format!("{date_stamp}/{region}/s3/aws4_request");
        let expected_cred = format!("{}/{expected_scope}", creds.access_key_id);
        if cred_str != expected_cred {
            return Err(format!(
                "Credential scope mismatch: got={cred_str}, expected={expected_cred}"
            ));
        }

        let mut canonical_headers = String::new();
        for h_name in signed_headers_str.split(';') {
            let val = headers
                .get(h_name)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| format!("Missing signed header '{h_name}'"))?;
            let _ = writeln!(canonical_headers, "{}:{}", h_name, val.trim());
        }

        let canonical_uri = if uri_path.is_empty() { "/" } else { uri_path };
        let canonical_query = canonicalize_query(raw_query);
        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers_str}\n{payload_hash}"
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{expected_scope}\n{}",
            sha256_hex(canonical_request.as_bytes())
        );
        let signing_key = self.derive_signing_key(&creds.secret_access_key, date_stamp, region);
        let computed_sig = hex::encode(hmac_sha256(&signing_key, string_to_sign.as_bytes()));

        if computed_sig != expected_sig {
            return Err("SignatureDoesNotMatch".to_string());
        }
        Ok(())
    }
}

#[optimize(speed)]
fn canonicalize_query(query: Option<&str>) -> String {
    let Some(q) = query else {
        return String::new();
    };
    if q.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = form_urlencoded::parse(q.as_bytes())
        .map(|(k, v)| (aws_uri_encode(&k), aws_uri_encode(&v)))
        .collect();
    pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut out = String::with_capacity(q.len() + pairs.len() * 4);
    for (i, (k, v)) in pairs.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
}

#[optimize(speed)]
pub fn aws_uri_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 8);
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX_UPPER[(b >> 4) as usize] as char);
            out.push(HEX_UPPER[(b & 0x0F) as usize] as char);
        }
    }
    out
}

#[optimize(speed)]
#[inline]
pub fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let digest: [u8; 32] = hasher.finalize().into();
    let hex_bytes = hex_encode_32(&digest);
    // Safety: `hex_encode_32` produces strictly ASCII hex bytes.
    unsafe { String::from_utf8_unchecked(hex_bytes.to_vec()) }
}

#[optimize(speed)]
#[inline]
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn test_sigv4_signing_and_presign() {
        let signer = SigV4Signer::new();
        let creds = AwsCredentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
        };
        let url = Url::parse("http://localhost:4566/my-bucket/test.txt").unwrap();
        let mut headers = HeaderMap::new();
        let now = Utc.with_ymd_and_hms(2026, 11, 8, 12, 0, 0).unwrap();

        signer.sign_request(
            "GET",
            &url,
            &mut headers,
            "UNSIGNED-PAYLOAD",
            &creds,
            "us-east-1",
            now,
        );

        let auth = headers.get("authorization").unwrap().to_str().unwrap();
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261108/us-east-1/s3/aws4_request"
        ));

        signer
            .verify_request_signature(
                "GET",
                "/my-bucket/test.txt",
                None,
                &headers,
                b"",
                &creds,
                "us-east-1",
            )
            .expect("signature must verify cleanly");

        let presigned = signer.presign_url("GET", &url, &creds, "us-east-1", 3600, now);
        assert!(presigned.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
        assert!(presigned.contains("X-Amz-Expires=3600"));
        assert!(presigned.contains("X-Amz-Signature="));
    }
}
