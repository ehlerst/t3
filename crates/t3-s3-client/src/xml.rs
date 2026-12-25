use crate::types::{
    BucketInfo, CompletedPartInfo, DeleteObjectsOutput, ListObjectsPage, ObjectInfo, S3ClientError,
};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use quick_xml::Reader;
use quick_xml::events::{BytesRef, Event};
use std::fmt::Write as _;

#[optimize(speed)]
#[inline]
fn push_general_ref(out: &mut String, r: &BytesRef<'_>) {
    match r.as_ref() {
        "lt" => out.push('<'),
        "gt" => out.push('>'),
        "amp" => out.push('&'),
        "apos" => out.push('\''),
        "quot" => out.push('"'),
        _ => {
            if let Ok(Some(ch)) = r.resolve_char_ref() {
                out.push(ch);
            }
        }
    }
}

#[optimize(speed)]
pub fn parse_list_buckets(xml: &[u8]) -> Result<Vec<BucketInfo>, S3ClientError> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Field {
        None,
        Name,
        CreationDate,
    }

    let mut reader = Reader::from_reader(xml);
    let mut buf = Vec::with_capacity(256);
    let mut text = String::with_capacity(64);
    let mut buckets = Vec::new();
    let mut in_bucket = false;
    let mut current_tag = Field::None;
    let mut name = String::new();
    let mut creation_date = None;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                text.clear();
                match e.local_name().as_ref() {
                    "Bucket" => {
                        in_bucket = true;
                        current_tag = Field::None;
                        name.clear();
                        creation_date = None;
                    }
                    "Name" if in_bucket => current_tag = Field::Name,
                    "CreationDate" if in_bucket => current_tag = Field::CreationDate,
                    _ => current_tag = Field::None,
                }
            }
            Ok(Event::Text(e)) if current_tag != Field::None => {
                text.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(r)) if current_tag != Field::None => {
                push_general_ref(&mut text, &r);
            }
            Ok(Event::End(e)) => {
                match current_tag {
                    Field::Name => {
                        name.clear();
                        name.push_str(text.trim());
                    }
                    Field::CreationDate => creation_date = parse_s3_timestamp(text.trim()),
                    Field::None => {}
                }
                if e.local_name().as_ref() == "Bucket" {
                    in_bucket = false;
                    if !name.is_empty() {
                        buckets.push(BucketInfo {
                            name: std::mem::take(&mut name),
                            creation_date,
                        });
                    }
                }
                current_tag = Field::None;
                text.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(S3ClientError::Xml(e.to_string())),
            _ => {}
        }
        buf.clear();
    }
    Ok(buckets)
}

#[optimize(speed)]
pub fn parse_list_objects(xml: &[u8]) -> Result<ListObjectsPage, S3ClientError> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Section {
        Root,
        Contents,
        CommonPrefixes,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Field {
        None,
        Key,
        Size,
        LastModified,
        ETag,
        StorageClass,
        Prefix,
        IsTruncated,
        NextToken,
    }

    let mut reader = Reader::from_reader(xml);
    let mut buf = Vec::with_capacity(256);
    let mut text = String::with_capacity(128);
    let mut page = ListObjectsPage {
        objects: Vec::with_capacity(64),
        ..Default::default()
    };

    let mut section = Section::Root;
    let mut current_tag = Field::None;
    let mut key = String::new();
    let mut size = 0u64;
    let mut last_modified = None;
    let mut etag = None;
    let mut storage_class = None;
    let mut prefix_val = String::new();

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                text.clear();
                match e.local_name().as_ref() {
                    "Contents" => {
                        section = Section::Contents;
                        current_tag = Field::None;
                        key.clear();
                        size = 0;
                        last_modified = None;
                        etag = None;
                        storage_class = None;
                    }
                    "CommonPrefixes" => {
                        section = Section::CommonPrefixes;
                        current_tag = Field::None;
                        prefix_val.clear();
                    }
                    "Key" if section == Section::Contents => current_tag = Field::Key,
                    "Size" if section == Section::Contents => current_tag = Field::Size,
                    "LastModified" if section == Section::Contents => {
                        current_tag = Field::LastModified
                    }
                    "ETag" if section == Section::Contents => current_tag = Field::ETag,
                    "StorageClass" if section == Section::Contents => {
                        current_tag = Field::StorageClass
                    }
                    "Prefix" if section == Section::CommonPrefixes => current_tag = Field::Prefix,
                    "IsTruncated" if section == Section::Root => current_tag = Field::IsTruncated,
                    "NextContinuationToken" | "NextMarker" if section == Section::Root => {
                        current_tag = Field::NextToken;
                    }
                    _ => current_tag = Field::None,
                }
            }
            Ok(Event::Text(e)) if current_tag != Field::None => {
                text.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(r)) if current_tag != Field::None => {
                push_general_ref(&mut text, &r);
            }
            Ok(Event::End(e)) => {
                match current_tag {
                    Field::Key => {
                        key.clear();
                        key.push_str(&text);
                    }
                    Field::Size => size = parse_u64_fast(text.trim().as_bytes()),
                    Field::LastModified => last_modified = parse_s3_timestamp(text.trim()),
                    Field::ETag => etag = Some(text.trim().trim_matches('"').to_string()),
                    Field::StorageClass => storage_class = Some(text.trim().to_string()),
                    Field::Prefix => {
                        prefix_val.clear();
                        prefix_val.push_str(&text);
                    }
                    Field::IsTruncated => page.is_truncated = text.trim() == "true",
                    Field::NextToken => {
                        let tok = text.trim();
                        if !tok.is_empty() {
                            page.next_continuation_token = Some(tok.to_string());
                        }
                    }
                    _ => {}
                }
                match e.local_name().as_ref() {
                    "Contents" => {
                        section = Section::Root;
                        page.objects.push(ObjectInfo {
                            key: std::mem::take(&mut key),
                            size,
                            last_modified,
                            etag: etag.take(),
                            storage_class: storage_class.take(),
                            version_id: None,
                            is_latest: None,
                            is_delete_marker: false,
                        });
                    }
                    "CommonPrefixes" => {
                        section = Section::Root;
                        if !prefix_val.is_empty() {
                            page.common_prefixes.push(std::mem::take(&mut prefix_val));
                        }
                    }
                    _ => {}
                }
                current_tag = Field::None;
                text.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(S3ClientError::Xml(e.to_string())),
            _ => {}
        }
        buf.clear();
    }

    if page.is_truncated
        && page.next_continuation_token.is_none()
        && let Some(last) = page.objects.last()
        && !last.key.is_empty()
    {
        page.next_continuation_token = Some(last.key.clone());
    }

    Ok(page)
}

#[optimize(speed)]
pub fn parse_list_object_versions(xml: &[u8]) -> Result<ListObjectsPage, S3ClientError> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Section {
        Root,
        Version,
        DeleteMarker,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Field {
        None,
        Key,
        Size,
        LastModified,
        ETag,
        StorageClass,
        VersionId,
        IsLatest,
        IsTruncated,
        NextKeyMarker,
        NextVersionIdMarker,
    }

    let mut reader = Reader::from_reader(xml);
    let mut buf = Vec::with_capacity(256);
    let mut text = String::with_capacity(128);
    let mut page = ListObjectsPage {
        objects: Vec::with_capacity(64),
        ..Default::default()
    };

    let mut section = Section::Root;
    let mut current_tag = Field::None;
    let mut key = String::new();
    let mut size = 0u64;
    let mut last_modified = None;
    let mut etag = None;
    let mut storage_class = None;
    let mut version_id = None;
    let mut is_latest = None;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                text.clear();
                match e.local_name().as_ref() {
                    "Version" => {
                        section = Section::Version;
                        current_tag = Field::None;
                        key.clear();
                        size = 0;
                        last_modified = None;
                        etag = None;
                        storage_class = None;
                        version_id = None;
                        is_latest = None;
                    }
                    "DeleteMarker" => {
                        section = Section::DeleteMarker;
                        current_tag = Field::None;
                        key.clear();
                        size = 0;
                        last_modified = None;
                        etag = None;
                        storage_class = None;
                        version_id = None;
                        is_latest = None;
                    }
                    "Key" if section != Section::Root => current_tag = Field::Key,
                    "Size" if section == Section::Version => current_tag = Field::Size,
                    "LastModified" if section != Section::Root => current_tag = Field::LastModified,
                    "ETag" if section == Section::Version => current_tag = Field::ETag,
                    "StorageClass" if section == Section::Version => {
                        current_tag = Field::StorageClass
                    }
                    "VersionId" if section != Section::Root => current_tag = Field::VersionId,
                    "IsLatest" if section != Section::Root => current_tag = Field::IsLatest,
                    "IsTruncated" if section == Section::Root => current_tag = Field::IsTruncated,
                    "NextKeyMarker" if section == Section::Root => {
                        current_tag = Field::NextKeyMarker
                    }
                    "NextVersionIdMarker" if section == Section::Root => {
                        current_tag = Field::NextVersionIdMarker;
                    }
                    _ => current_tag = Field::None,
                }
            }
            Ok(Event::Text(e)) if current_tag != Field::None => {
                text.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(r)) if current_tag != Field::None => {
                push_general_ref(&mut text, &r);
            }
            Ok(Event::End(e)) => {
                match current_tag {
                    Field::Key => {
                        key.clear();
                        key.push_str(&text);
                    }
                    Field::Size => size = parse_u64_fast(text.trim().as_bytes()),
                    Field::LastModified => last_modified = parse_s3_timestamp(text.trim()),
                    Field::ETag => etag = Some(text.trim().trim_matches('"').to_string()),
                    Field::StorageClass => storage_class = Some(text.trim().to_string()),
                    Field::VersionId => version_id = Some(text.trim().to_string()),
                    Field::IsLatest => is_latest = Some(text.trim() == "true"),
                    Field::IsTruncated => page.is_truncated = text.trim() == "true",
                    Field::NextKeyMarker => {
                        let tok = text.trim();
                        if !tok.is_empty() {
                            page.next_continuation_token = Some(tok.to_string());
                        }
                    }
                    Field::NextVersionIdMarker => {
                        let tok = text.trim();
                        if !tok.is_empty() {
                            page.next_version_id_marker = Some(tok.to_string());
                        }
                    }
                    _ => {}
                }
                let local = e.local_name();
                if local.as_ref() == "Version" || local.as_ref() == "DeleteMarker" {
                    let is_dm = local.as_ref() == "DeleteMarker";
                    section = Section::Root;
                    page.objects.push(ObjectInfo {
                        key: std::mem::take(&mut key),
                        size,
                        last_modified,
                        etag: etag.take(),
                        storage_class: storage_class.take(),
                        version_id: version_id.take(),
                        is_latest,
                        is_delete_marker: is_dm,
                    });
                }
                current_tag = Field::None;
                text.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(S3ClientError::Xml(e.to_string())),
            _ => {}
        }
        buf.clear();
    }

    Ok(page)
}

pub fn parse_initiate_multipart_upload(xml: &[u8]) -> Result<String, S3ClientError> {
    extract_xml_tag(xml, "UploadId")
        .ok_or_else(|| S3ClientError::Xml("Missing UploadId in response".to_string()))
}

pub fn parse_etag_from_xml(xml: &[u8]) -> Result<String, S3ClientError> {
    extract_xml_tag(xml, "ETag")
        .map(|s| s.trim_matches('"').to_string())
        .ok_or_else(|| S3ClientError::Xml("Missing ETag in response".to_string()))
}

pub fn parse_bucket_versioning(xml: &[u8]) -> Option<String> {
    extract_xml_tag(xml, "Status")
}

#[optimize(speed)]
pub fn serialize_complete_multipart_upload(parts: &[CompletedPartInfo]) -> String {
    let mut xml = String::with_capacity(64 + parts.len() * 80);
    xml.push_str("<CompleteMultipartUpload>");
    for p in parts {
        if p.etag.starts_with('"') {
            let _ = write!(
                xml,
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                p.part_number, p.etag
            );
        } else {
            let _ = write!(
                xml,
                "<Part><PartNumber>{}</PartNumber><ETag>\"{}\"</ETag></Part>",
                p.part_number, p.etag
            );
        }
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml
}

#[optimize(speed)]
pub fn serialize_delete_objects(keys: &[(String, Option<String>)], quiet: bool) -> String {
    let mut xml = String::with_capacity(64 + keys.len() * 64);
    xml.push_str("<Delete>");
    if quiet {
        xml.push_str("<Quiet>true</Quiet>");
    }
    for (k, vid) in keys {
        xml.push_str("<Object><Key>");
        xml.push_str(&quick_xml::escape::escape(k));
        xml.push_str("</Key>");
        if let Some(v) = vid {
            xml.push_str("<VersionId>");
            xml.push_str(&quick_xml::escape::escape(v));
            xml.push_str("</VersionId>");
        }
        xml.push_str("</Object>");
    }
    xml.push_str("</Delete>");
    xml
}

#[optimize(speed)]
pub fn parse_delete_objects_result(xml: &[u8]) -> Result<DeleteObjectsOutput, S3ClientError> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Section {
        Root,
        Deleted,
        Error,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Field {
        None,
        Key,
        MessageOrCode,
    }

    let mut reader = Reader::from_reader(xml);
    let mut buf = Vec::with_capacity(256);
    let mut text = String::with_capacity(128);
    let mut out = DeleteObjectsOutput {
        deleted: Vec::new(),
        errors: Vec::new(),
    };
    let mut section = Section::Root;
    let mut current_tag = Field::None;
    let mut key = String::new();
    let mut msg = String::new();

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                text.clear();
                match e.local_name().as_ref() {
                    "Deleted" => {
                        section = Section::Deleted;
                        current_tag = Field::None;
                        key.clear();
                    }
                    "Error" => {
                        section = Section::Error;
                        current_tag = Field::None;
                        key.clear();
                        msg.clear();
                    }
                    "Key" if section != Section::Root => current_tag = Field::Key,
                    "Message" | "Code" if section == Section::Error => {
                        current_tag = Field::MessageOrCode;
                    }
                    _ => current_tag = Field::None,
                }
            }
            Ok(Event::Text(e)) if current_tag != Field::None => {
                text.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(r)) if current_tag != Field::None => {
                push_general_ref(&mut text, &r);
            }
            Ok(Event::End(e)) => {
                match current_tag {
                    Field::Key => {
                        key.clear();
                        key.push_str(&text);
                    }
                    Field::MessageOrCode => {
                        let part = text.trim();
                        if !part.is_empty() {
                            if !msg.is_empty() {
                                msg.push_str(": ");
                            }
                            msg.push_str(part);
                        }
                    }
                    Field::None => {}
                }
                match e.local_name().as_ref() {
                    "Deleted" => {
                        section = Section::Root;
                        if !key.is_empty() {
                            out.deleted.push(std::mem::take(&mut key));
                        }
                    }
                    "Error" => {
                        section = Section::Root;
                        out.errors
                            .push((std::mem::take(&mut key), std::mem::take(&mut msg)));
                    }
                    _ => {}
                }
                current_tag = Field::None;
                text.clear();
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(S3ClientError::Xml(e.to_string())),
            _ => {}
        }
        buf.clear();
    }
    Ok(out)
}

#[optimize(size)]
pub fn parse_s3_error(status: u16, xml: &[u8]) -> S3ClientError {
    let code = extract_xml_tag(xml, "Code").unwrap_or_else(|| format!("HTTP_{status}"));
    let message = extract_xml_tag(xml, "Message")
        .unwrap_or_else(|| String::from_utf8_lossy(xml).trim().to_string());
    S3ClientError::Service {
        status,
        code,
        message,
    }
}

fn extract_xml_tag(xml: &[u8], target: &str) -> Option<String> {
    let mut reader = Reader::from_reader(xml);
    let mut buf = Vec::with_capacity(128);
    let mut text = String::new();
    let mut in_target = false;
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                if e.local_name().as_ref() == target {
                    in_target = true;
                    text.clear();
                }
            }
            Ok(Event::Text(e)) if in_target => {
                text.push_str(&e.xml10_content());
            }
            Ok(Event::GeneralRef(r)) if in_target => {
                push_general_ref(&mut text, &r);
            }
            Ok(Event::End(e)) => {
                if in_target && e.local_name().as_ref() == target {
                    return Some(text.trim().to_string());
                }
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
        buf.clear();
    }
    None
}

#[optimize(speed)]
#[inline]
fn parse_u64_fast(bytes: &[u8]) -> u64 {
    let mut val = 0u64;
    for &b in bytes {
        let d = b.wrapping_sub(b'0');
        if d > 9 {
            return 0;
        }
        val = val.wrapping_mul(10).wrapping_add(d as u64);
    }
    val
}

#[inline]
fn parse_2_digits(b: &[u8]) -> Option<u32> {
    let d0 = b[0].wrapping_sub(b'0');
    let d1 = b[1].wrapping_sub(b'0');
    if d0 <= 9 && d1 <= 9 {
        Some((d0 as u32) * 10 + (d1 as u32))
    } else {
        None
    }
}

/// Fast-path parser for S3 ISO-8601 UTC timestamps (`YYYY-MM-DDTHH:MM:SS[.frac]Z`),
/// falling back to `chrono`'s RFC 3339 / RFC 2822 parsers for non-UTC or HTTP-date forms.
#[optimize(speed)]
#[inline]
pub fn parse_s3_timestamp(s: &str) -> Option<DateTime<Utc>> {
    let b = s.as_bytes();
    if b.len() >= 20
        && b[4] == b'-'
        && b[7] == b'-'
        && b[10] == b'T'
        && b[13] == b':'
        && b[16] == b':'
        && b[b.len() - 1] == b'Z'
        && let (Some(y0), Some(y1), Some(mo), Some(d), Some(h), Some(mi), Some(se)) = (
            parse_2_digits(&b[0..2]),
            parse_2_digits(&b[2..4]),
            parse_2_digits(&b[5..7]),
            parse_2_digits(&b[8..10]),
            parse_2_digits(&b[11..13]),
            parse_2_digits(&b[14..16]),
            parse_2_digits(&b[17..19]),
        )
    {
        let mut nanos = 0u32;
        let mut valid_frac = true;
        if b.len() > 20 {
            if b[19] == b'.' {
                let mut scale = 100_000_000u32;
                for &ch in &b[20..b.len() - 1] {
                    let digit = ch.wrapping_sub(b'0');
                    if digit > 9 {
                        valid_frac = false;
                        break;
                    }
                    nanos += (digit as u32) * scale;
                    scale /= 10;
                }
            } else {
                valid_frac = false;
            }
        }
        if valid_frac
            && let (Some(date), Some(time)) = (
                NaiveDate::from_ymd_opt((y0 * 100 + y1) as i32, mo, d),
                NaiveTime::from_hms_nano_opt(h, mi, se, nanos),
            )
        {
            return Some(DateTime::<Utc>::from_naive_utc_and_offset(
                NaiveDateTime::new(date, time),
                Utc,
            ));
        }
    }

    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .ok()
        .or_else(|| {
            DateTime::parse_from_rfc2822(s)
                .map(|dt| dt.with_timezone(&Utc))
                .ok()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_list_objects_with_xml_entities() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <Name>my-bucket</Name>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>dir/a&amp;b&apos;s &quot;file&quot;.txt</Key>
    <LastModified>2026-12-24T12:00:00.123Z</LastModified>
    <ETag>&quot;deadbeef1234&quot;</ETag>
    <Size>4096</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>"#;

        let page = parse_list_objects(xml).unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].key, "dir/a&b's \"file\".txt");
        assert_eq!(page.objects[0].etag.as_deref(), Some("deadbeef1234"));
        assert_eq!(page.objects[0].size, 4096);
        assert_eq!(page.objects[0].storage_class.as_deref(), Some("STANDARD"));
    }
}
