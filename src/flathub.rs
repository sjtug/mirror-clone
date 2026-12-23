//! Flathub OSTree popularity-based pre-cacher.
//!
//! Queries Flathub's `/api/v2/collection/popular` API for the top-N popular applications,
//! downloads and parses the OSTree `summary.idx` and per-architecture `summaries/<sha256>.gz`
//! GVariant files to resolve application, runtime, locale, and appstream refs to commit
//! digests, and then resolves each commit's `.commit`, `.commitmeta`, `delta-indexes/*.index`,
//! `deltas/*/superblock`, static delta parts (`deltas/*/<part>`), and fallback objects
//! (`objects/<xx>/<sha256>.{filez,dirtree,dirmeta,commit}`).
//!
//! Because `mirror-intel` caches content-addressed OSTree artifacts under `flathub/` on
//! demand and redirects mutable root metadata (`summary*`, `config`, `refs/*`) to upstream,
//! this source returns a partial snapshot (`is_partial_snapshot() == true`) of immutable
//! content-addressed paths so that `SimpleDiffTransfer` scans only matching target prefixes
//! and never deletes previously cached on-demand objects.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Read;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use flate2::read::GzDecoder;
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use slog::{Logger, info, warn};
use structopt::StructOpt;

use crate::common::{Mission, SnapshotConfig, SnapshotPath, TransferURL};
use crate::error::{Error, Result};
use crate::traits::{SnapshotStorage, SourceStorage};
use crate::utils::bar;

const HTTP_MAX_ATTEMPTS: usize = 3;
const HTTP_RETRY_BASE_MS: u64 = 500;

#[derive(Debug, Clone, StructOpt)]
pub struct Flathub {
    /// Base URL of the Flathub OSTree repository
    #[structopt(
        long,
        default_value = "https://dl.flathub.org/repo",
        help = "Base URL of the Flathub OSTree repository"
    )]
    pub repo_base: String,
    /// Flathub API v2 popular collection endpoint
    #[structopt(
        long,
        default_value = "https://flathub.org/api/v2/collection/popular",
        help = "Flathub API v2 popular collection endpoint"
    )]
    pub popular_api_url: String,
    /// Maximum number of popular Flathub applications to pre-cache
    #[structopt(
        long,
        default_value = "100",
        help = "Maximum number of popular Flathub applications to pre-cache"
    )]
    pub top_packages_limit: usize,
    /// Comma-separated OSTree architectures to pre-cache
    #[structopt(
        long,
        default_value = "x86_64,aarch64",
        help = "Comma-separated OSTree architectures to pre-cache"
    )]
    pub arches: String,
    /// Also pre-cache incremental static deltas (from-to) in addition to from-scratch deltas
    #[structopt(
        long,
        help = "Also pre-cache incremental static deltas (from-to) in addition to from-scratch deltas"
    )]
    pub include_incremental_deltas: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubsummaryRef {
    pub commit_hex: String,
    pub runtime: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuperblockSpec {
    pub num_parts: usize,
    pub fallback_objects: Vec<String>,
}

#[derive(Deserialize)]
struct PopularCollectionResponse {
    hits: Vec<PopularAppHit>,
    #[serde(rename = "totalPages", default)]
    total_pages: Option<usize>,
}

#[derive(Deserialize)]
struct PopularAppHit {
    app_id: String,
}

fn parse_arches(arches: &str) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for part in arches.split(',') {
        let trimmed = part.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            out.push(trimmed.to_string());
        }
    }
    if out.is_empty() {
        return Err(Error::ConfigureError(
            "flathub --arches must specify at least one architecture".to_string(),
        ));
    }
    Ok(out)
}

fn parse_popular_apps_page(body: &str) -> Result<(Vec<String>, Option<usize>)> {
    let parsed: PopularCollectionResponse = serde_json::from_str(body).map_err(|err| {
        Error::PipeError(format!(
            "failed to parse Flathub popular collection JSON: {err}"
        ))
    })?;
    let ids = parsed
        .hits
        .into_iter()
        .map(|h| h.app_id.trim().to_string())
        .filter(|id| !id.is_empty())
        .collect();
    Ok((ids, parsed.total_pages))
}

async fn fetch_bytes_optional(
    logger: &Logger,
    client: &Client,
    url: &str,
) -> Result<Option<Bytes>> {
    for attempt in 1..=HTTP_MAX_ATTEMPTS {
        match client.get(url).send().await {
            Ok(resp) => {
                let status = resp.status();
                if status == StatusCode::NOT_FOUND {
                    return Ok(None);
                }
                if (status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS)
                    && attempt < HTTP_MAX_ATTEMPTS
                {
                    warn!(
                        logger,
                        "transient HTTP {} fetching {} (attempt {}/{}); retrying",
                        status,
                        url,
                        attempt,
                        HTTP_MAX_ATTEMPTS
                    );
                    tokio::time::sleep(Duration::from_millis(
                        HTTP_RETRY_BASE_MS * (1u64 << (attempt - 1)),
                    ))
                    .await;
                    continue;
                }
                let resp = resp.error_for_status()?;
                match resp.bytes().await {
                    Ok(bytes) => return Ok(Some(bytes)),
                    Err(err) if attempt < HTTP_MAX_ATTEMPTS => {
                        warn!(
                            logger,
                            "transient body read error fetching {} (attempt {}/{}): {:?}",
                            url,
                            attempt,
                            HTTP_MAX_ATTEMPTS,
                            err
                        );
                        tokio::time::sleep(Duration::from_millis(
                            HTTP_RETRY_BASE_MS * (1u64 << (attempt - 1)),
                        ))
                        .await;
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            Err(err) if attempt < HTTP_MAX_ATTEMPTS => {
                warn!(
                    logger,
                    "transient request error fetching {} (attempt {}/{}): {:?}",
                    url,
                    attempt,
                    HTTP_MAX_ATTEMPTS,
                    err
                );
                tokio::time::sleep(Duration::from_millis(
                    HTTP_RETRY_BASE_MS * (1u64 << (attempt - 1)),
                ))
                .await;
            }
            Err(err) => return Err(err.into()),
        }
    }
    unreachable!("HTTP retry loop always returns on final attempt")
}

async fn fetch_bytes_required(logger: &Logger, client: &Client, url: &str) -> Result<Bytes> {
    fetch_bytes_optional(logger, client, url)
        .await?
        .ok_or_else(|| {
            Error::PipeError(format!("required Flathub resource not found (404): {url}"))
        })
}

async fn fetch_popular_app_ids(
    logger: &Logger,
    client: &Client,
    popular_api_url: &str,
    limit: usize,
) -> Result<Vec<String>> {
    if limit == 0 {
        return Ok(vec![]);
    }
    let per_page = limit.clamp(1, 100);
    let mut page = 1usize;
    let mut seen = HashSet::new();
    let mut apps = Vec::with_capacity(limit);
    let sep = if popular_api_url.contains('?') {
        '&'
    } else {
        '?'
    };

    while apps.len() < limit {
        let url = format!("{popular_api_url}{sep}page={page}&per_page={per_page}");
        info!(
            logger,
            "fetching Flathub popular apps page";
            "url" => &url,
            "collected" => apps.len(),
            "limit" => limit
        );
        let bytes = fetch_bytes_required(logger, client, &url).await?;
        let body = std::str::from_utf8(&bytes).map_err(|err| {
            Error::PipeError(format!(
                "Flathub popular response is not valid UTF-8: {err}"
            ))
        })?;
        let (page_ids, total_pages) = parse_popular_apps_page(body)?;
        if page_ids.is_empty() {
            break;
        }
        for app_id in page_ids {
            if seen.insert(app_id.clone()) {
                apps.push(app_id);
                if apps.len() >= limit {
                    break;
                }
            }
        }
        if let Some(total) = total_pages
            && page >= total
        {
            break;
        }
        page += 1;
    }

    if apps.is_empty() {
        return Err(Error::PipeError(
            "Flathub popular API returned no application IDs".to_string(),
        ));
    }
    info!(logger, "selected {} popular Flathub apps", apps.len());
    Ok(apps)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode_32(hex_str: &str) -> Result<[u8; 32]> {
    if hex_str.len() != 64 {
        return Err(Error::PipeError(format!(
            "expected 64-char SHA256 hex digest, got len {} ({hex_str:?})",
            hex_str.len()
        )));
    }
    let mut out = [0u8; 32];
    let bytes = hex_str.as_bytes();
    for i in 0..32 {
        let hi = (bytes[2 * i] as char)
            .to_digit(16)
            .ok_or_else(|| Error::PipeError(format!("invalid hex digit in digest {hex_str:?}")))?;
        let lo = (bytes[2 * i + 1] as char)
            .to_digit(16)
            .ok_or_else(|| Error::PipeError(format!("invalid hex digit in digest {hex_str:?}")))?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Ok(out)
}

/// Encode a 32-byte OSTree SHA256 checksum into OSTree's modified base64 delta ID
/// (standard base64 without `=` padding and with `/` replaced by `_`).
pub fn csum_bytes_to_delta_b64(bytes: &[u8; 32]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+_";
    let mut out = String::with_capacity(43);
    let mut i = 0;
    while i + 3 <= 32 {
        let n = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8) | (bytes[i + 2] as u32);
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
        out.push(ALPHABET[(n & 0x3f) as usize] as char);
        i += 3;
    }
    // 32 % 3 == 2 trailing bytes -> 3 base64 chars without '=' padding.
    let n = ((bytes[30] as u32) << 16) | ((bytes[31] as u32) << 8);
    out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
    out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
    out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
    out
}

pub fn csum_hex_to_delta_b64(hex_str: &str) -> Result<String> {
    let raw = hex_decode_32(hex_str)?;
    Ok(csum_bytes_to_delta_b64(&raw))
}

pub fn csum_hex_to_delta_path(hex_str: &str) -> Result<String> {
    let b64 = csum_hex_to_delta_b64(hex_str)?;
    Ok(format!("{}/{}", &b64[..2], &b64[2..]))
}

fn framing_width(len: usize) -> usize {
    if len == 0 {
        0
    } else if len <= 0xff {
        1
    } else if len <= 0xffff {
        2
    } else if len <= 0xffff_ffff {
        4
    } else {
        8
    }
}

fn read_le_uint(buf: &[u8]) -> usize {
    let mut val = 0u64;
    for (i, &b) in buf.iter().take(8).enumerate() {
        val |= (b as u64) << (8 * i);
    }
    val as usize
}

fn align_up(offset: usize, alignment: usize) -> usize {
    if alignment <= 1 {
        offset
    } else {
        (offset + alignment - 1) & !(alignment - 1)
    }
}

fn iter_var_array(buf: &[u8], elem_align: usize) -> Result<Vec<&[u8]>> {
    if buf.is_empty() {
        return Ok(vec![]);
    }
    let w = framing_width(buf.len());
    if buf.len() < w {
        return Err(Error::PipeError(
            "GVariant array buffer shorter than framing offset width".to_string(),
        ));
    }
    let last_end = read_le_uint(&buf[buf.len() - w..]);
    if last_end > buf.len() || !(buf.len() - last_end).is_multiple_of(w) {
        return Err(Error::PipeError(format!(
            "invalid GVariant array framing: len={}, last_end={}, w={}",
            buf.len(),
            last_end,
            w
        )));
    }
    let count = (buf.len() - last_end) / w;
    let mut items = Vec::with_capacity(count);
    let mut start = 0usize;
    for i in 0..count {
        let off_pos = last_end + i * w;
        let end = read_le_uint(&buf[off_pos..off_pos + w]);
        if start > end || end > last_end {
            return Err(Error::PipeError(format!(
                "invalid GVariant array element bounds: start={start}, end={end}, last_end={last_end}"
            )));
        }
        items.push(&buf[start..end]);
        start = align_up(end, elem_align);
    }
    Ok(items)
}

fn parse_cstr(buf: &[u8]) -> Result<&str> {
    let without_nul = buf
        .strip_suffix(&[0])
        .ok_or_else(|| Error::PipeError("GVariant string missing trailing NUL byte".to_string()))?;
    std::str::from_utf8(without_nul)
        .map_err(|err| Error::PipeError(format!("GVariant string is not valid UTF-8: {err}")))
}

fn split_variant(buf: &[u8]) -> Result<(&[u8], &str)> {
    let sep = buf.iter().rposition(|&b| b == 0).ok_or_else(|| {
        Error::PipeError("GVariant variant value missing NUL type separator".to_string())
    })?;
    let body = &buf[..sep];
    let ty = std::str::from_utf8(&buf[sep + 1..]).map_err(|err| {
        Error::PipeError(format!(
            "GVariant variant type string is not valid UTF-8: {err}"
        ))
    })?;
    Ok((body, ty))
}

fn parse_asv(buf: &[u8]) -> Result<HashMap<String, (Vec<u8>, String)>> {
    let mut map = HashMap::new();
    for ent in iter_var_array(buf, 8)? {
        let we = framing_width(ent.len());
        if ent.len() <= we {
            return Err(Error::PipeError(
                "GVariant {sv} entry too short for framing offset".to_string(),
            ));
        }
        let s_end = read_le_uint(&ent[ent.len() - we..]);
        let v_start = align_up(s_end, 8);
        let v_end = ent.len() - we;
        if s_end == 0 || s_end > v_end || v_start > v_end {
            return Err(Error::PipeError(format!(
                "invalid GVariant {{sv}} layout: len={}, s_end={s_end}, v_start={v_start}, v_end={v_end}",
                ent.len()
            )));
        }
        let key = parse_cstr(&ent[..s_end])?.to_string();
        let (v_body, v_ty) = split_variant(&ent[v_start..v_end])?;
        map.insert(key, (v_body.to_vec(), v_ty.to_string()));
    }
    Ok(map)
}

/// Parse OSTree `summary.idx` (`(a{s(aya{sv})}a{sv})`), returning a map from
/// subsummary architecture name (e.g. `"x86_64"`, `"aarch64"`) to its 64-char
/// lowercase SHA256 hex digest (`summaries/<digest>.gz`).
pub fn parse_summary_idx(data: &[u8]) -> Result<HashMap<String, String>> {
    if data.is_empty() {
        return Err(Error::PipeError("summary.idx is empty".to_string()));
    }
    let w = framing_width(data.len());
    if data.len() <= w {
        return Err(Error::PipeError("summary.idx too short".to_string()));
    }
    let sub_end = read_le_uint(&data[data.len() - w..]);
    if sub_end > data.len() - w {
        return Err(Error::PipeError(format!(
            "invalid summary.idx framing offset: sub_end={sub_end}, len={}",
            data.len()
        )));
    }
    let sub_buf = &data[..sub_end];
    let mut out = HashMap::new();
    for ent in iter_var_array(sub_buf, 8)? {
        let we = framing_width(ent.len());
        if ent.len() <= we {
            return Err(Error::PipeError(
                "summary.idx subsummary entry too short".to_string(),
            ));
        }
        let s_end = read_le_uint(&ent[ent.len() - we..]);
        let inner_start = align_up(s_end, 8);
        let inner_end = ent.len() - we;
        if s_end == 0 || s_end > inner_end || inner_start > inner_end {
            return Err(Error::PipeError(
                "invalid summary.idx subsummary entry bounds".to_string(),
            ));
        }
        let arch = parse_cstr(&ent[..s_end])?.to_string();
        let inner = &ent[inner_start..inner_end];
        let wi = framing_width(inner.len());
        if inner.len() <= wi {
            return Err(Error::PipeError(
                "summary.idx inner (aya{sv}) tuple too short".to_string(),
            ));
        }
        let ay_end = read_le_uint(&inner[inner.len() - wi..]);
        if ay_end != 32 || ay_end > inner.len() - wi {
            return Err(Error::PipeError(format!(
                "expected 32-byte subsummary digest in summary.idx for {arch}, got {ay_end}"
            )));
        }
        out.insert(arch, hex_encode(&inner[..ay_end]));
    }
    Ok(out)
}

fn extract_runtime_from_ini(ini: &str) -> Option<String> {
    for line in ini.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("runtime=") {
            let rt = rest.trim();
            if !rt.is_empty() {
                return Some(rt.to_string());
            }
        }
    }
    None
}

/// Parse an uncompressed OSTree architecture subsummary (`(a(s(taya{sv}))a{sv})`),
/// returning a map from ref name (e.g. `"app/org.mozilla.firefox/x86_64/stable"`)
/// to its commit SHA256 hex digest and optional Flatpak runtime reference.
pub fn parse_subsummary(data: &[u8]) -> Result<HashMap<String, SubsummaryRef>> {
    if data.is_empty() {
        return Err(Error::PipeError("subsummary is empty".to_string()));
    }
    let w = framing_width(data.len());
    if data.len() <= w {
        return Err(Error::PipeError("subsummary too short".to_string()));
    }
    let refs_end = read_le_uint(&data[data.len() - w..]);
    if refs_end > data.len() - w {
        return Err(Error::PipeError(format!(
            "invalid subsummary framing offset: refs_end={refs_end}, len={}",
            data.len()
        )));
    }
    let refs_buf = &data[..refs_end];
    let mut out = HashMap::new();

    for ent in iter_var_array(refs_buf, 8)? {
        let we = framing_width(ent.len());
        if ent.len() <= we {
            return Err(Error::PipeError(
                "subsummary ref entry too short".to_string(),
            ));
        }
        let s_end = read_le_uint(&ent[ent.len() - we..]);
        let inner_start = align_up(s_end, 8);
        let inner_end = ent.len() - we;
        if s_end == 0 || s_end > inner_end || inner_start > inner_end {
            return Err(Error::PipeError(
                "invalid subsummary ref entry bounds".to_string(),
            ));
        }
        let ref_name = parse_cstr(&ent[..s_end])?.to_string();
        let inner = &ent[inner_start..inner_end];
        let wi = framing_width(inner.len());
        if inner.len() <= 8 + wi {
            return Err(Error::PipeError(
                "subsummary (taya{sv}) tuple too short".to_string(),
            ));
        }
        let ay_end = read_le_uint(&inner[inner.len() - wi..]);
        if ay_end != 40 || ay_end > inner.len() - wi {
            return Err(Error::PipeError(format!(
                "expected 32-byte commit digest (ay_end=40) for ref {ref_name}, got {ay_end}"
            )));
        }
        let commit_hex = hex_encode(&inner[8..40]);
        let asv_start = align_up(ay_end, 8);
        let asv_end = inner.len() - wi;
        let mut runtime = None;
        if asv_start <= asv_end
            && let Ok(asv) = parse_asv(&inner[asv_start..asv_end])
            && let Some((v_body, v_ty)) = asv.get("xa.data")
            && v_ty == "(tts)"
            && v_body.len() > 16
            && let Ok(ini) = parse_cstr(&v_body[16..])
        {
            runtime = extract_runtime_from_ini(ini);
        }
        out.insert(
            ref_name,
            SubsummaryRef {
                commit_hex,
                runtime,
            },
        );
    }
    Ok(out)
}

/// Convert a static delta key from `ostree.static-deltas` in `delta-indexes/*.index`
/// (`"<to_hex>"` for from-scratch or `"<from_hex>-<to_hex>"` for incremental) into
/// its relative directory path under `deltas/` (`"<b64_to[..2]>/<b64_to[2..]>"` or
/// `"<b64_from[..2]>/<b64_from[2..]>-<b64_to>"`).
pub fn delta_key_to_dir(delta_key: &str) -> Result<String> {
    if let Some((from_hex, to_hex)) = delta_key.split_once('-') {
        let from_b64 = csum_hex_to_delta_b64(from_hex)?;
        let to_b64 = csum_hex_to_delta_b64(to_hex)?;
        Ok(format!("{}/{}-{}", &from_b64[..2], &from_b64[2..], to_b64))
    } else {
        csum_hex_to_delta_path(delta_key)
    }
}

/// Parse an OSTree `delta-indexes/<b64>.index` GVariant (`a{sv}` containing
/// `"ostree.static-deltas"` -> `a{sv}`), returning the relative delta directories
/// under `deltas/` to pre-cache.
pub fn parse_delta_index(data: &[u8], include_incremental: bool) -> Result<Vec<String>> {
    let outer = parse_asv(data)?;
    let Some((inner_body, inner_ty)) = outer.get("ostree.static-deltas") else {
        return Ok(vec![]);
    };
    if inner_ty != "a{sv}" {
        return Err(Error::PipeError(format!(
            "unexpected ostree.static-deltas variant type: {inner_ty}"
        )));
    }
    let deltas = parse_asv(inner_body)?;
    let mut dirs = Vec::new();
    for key in deltas.keys() {
        if !include_incremental && key.contains('-') {
            continue;
        }
        dirs.push(delta_key_to_dir(key)?);
    }
    dirs.sort();
    dirs.dedup();
    Ok(dirs)
}

fn ostree_obj_type_ext(obj_type: u8) -> Result<&'static str> {
    match obj_type {
        1 => Ok("filez"),
        2 => Ok("dirtree"),
        3 => Ok("dirmeta"),
        4 => Ok("commit"),
        other => Err(Error::PipeError(format!(
            "unknown OSTree fallback object type byte {other} in delta superblock"
        ))),
    }
}

/// Parse an OSTree static delta `superblock`
/// (`(a{sv}tayay(a{sv}aya(say)sstayay)aya(uayttay)a(yaytt))`), returning the number
/// of delta payload parts (`0..num_parts`) and the relative object paths (under
/// `objects/`) of any fallback objects.
pub fn parse_superblock(data: &[u8]) -> Result<SuperblockSpec> {
    let w = framing_width(data.len());
    if w == 0 || data.len() <= 6 * w {
        return Err(Error::PipeError(
            "delta superblock too short for 6 framing offsets".to_string(),
        ));
    }
    let mut offs = [0usize; 6];
    for (i, off) in offs.iter_mut().enumerate() {
        let pos = data.len() - (i + 1) * w;
        *off = read_le_uint(&data[pos..pos + w]);
    }
    let body_end = data.len() - 6 * w;
    let entries_start = align_up(offs[4], 8);
    let entries_end = offs[5];
    let fb_start = align_up(offs[5], 8);
    if entries_start > entries_end || entries_end > body_end || fb_start > body_end {
        return Err(Error::PipeError(format!(
            "invalid delta superblock section offsets: offs={offs:?}, body_end={body_end}"
        )));
    }

    let entries_buf = &data[entries_start..entries_end];
    let num_parts = iter_var_array(entries_buf, 8)?.len();

    let fb_buf = &data[fb_start..body_end];
    let mut fallback_objects = Vec::new();
    for ent in iter_var_array(fb_buf, 8)? {
        let we = framing_width(ent.len());
        if ent.len() < 33 + we {
            return Err(Error::PipeError(format!(
                "delta superblock fallback entry too short: len={}",
                ent.len()
            )));
        }
        let ay_end = read_le_uint(&ent[ent.len() - we..]);
        if ay_end != 33 {
            return Err(Error::PipeError(format!(
                "expected fallback entry ay_end=33, got {ay_end}"
            )));
        }
        let ext = ostree_obj_type_ext(ent[0])?;
        let csum = hex_encode(&ent[1..33]);
        fallback_objects.push(format!("{}/{}.{ext}", &csum[..2], &csum[2..]));
    }

    Ok(SuperblockSpec {
        num_parts,
        fallback_objects,
    })
}

fn select_commits_for_arch(
    ref_map: &HashMap<String, SubsummaryRef>,
    arch: &str,
    popular_apps: &[String],
) -> BTreeSet<String> {
    let mut selected_refs = HashSet::new();

    let appstream2_ref = format!("appstream2/{arch}");
    if ref_map.contains_key(&appstream2_ref) {
        selected_refs.insert(appstream2_ref);
    }

    let gl_prefix = format!("runtime/org.freedesktop.Platform.GL.default/{arch}/");
    let h264_prefix = format!("runtime/org.freedesktop.Platform.openh264/{arch}/");
    for ref_name in ref_map.keys() {
        if ref_name.starts_with(&gl_prefix) || ref_name.starts_with(&h264_prefix) {
            selected_refs.insert(ref_name.clone());
        }
    }

    for app_id in popular_apps {
        let app_ref = format!("app/{app_id}/{arch}/stable");
        let Some(entry) = ref_map.get(&app_ref) else {
            continue;
        };
        selected_refs.insert(app_ref);

        for ext_suffix in ["Locale", "Codecs"] {
            let ext_ref = format!("runtime/{app_id}.{ext_suffix}/{arch}/stable");
            if ref_map.contains_key(&ext_ref) {
                selected_refs.insert(ext_ref);
            }
        }

        let mut next_runtime = entry.runtime.clone();
        while let Some(rt) = next_runtime.take() {
            let rt_ref = if rt.starts_with("runtime/") {
                rt
            } else {
                format!("runtime/{rt}")
            };
            if !selected_refs.insert(rt_ref.clone()) {
                break;
            }
            if let Some(rt_entry) = ref_map.get(&rt_ref) {
                if let Some(stripped) = rt_ref.strip_prefix("runtime/") {
                    let parts: Vec<&str> = stripped.splitn(3, '/').collect();
                    if parts.len() == 3 {
                        let locale_ref =
                            format!("runtime/{}.Locale/{}/{}", parts[0], parts[1], parts[2]);
                        if ref_map.contains_key(&locale_ref) {
                            selected_refs.insert(locale_ref);
                        }
                    }
                }
                next_runtime = rt_entry.runtime.clone();
            } else {
                selected_refs.remove(&rt_ref);
            }
        }
    }

    let mut commits = BTreeSet::new();
    for ref_name in selected_refs {
        if let Some(entry) = ref_map.get(&ref_name) {
            commits.insert(entry.commit_hex.clone());
        }
    }
    commits
}

#[async_trait]
impl SnapshotStorage<SnapshotPath> for Flathub {
    async fn snapshot(
        &mut self,
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotPath>> {
        let logger = mission.logger;
        let progress = mission.progress;
        let client = mission.client;

        let arches = parse_arches(&self.arches)?;
        let popular_apps = fetch_popular_app_ids(
            &logger,
            &client,
            &self.popular_api_url,
            self.top_packages_limit,
        )
        .await?;

        let repo_base = self.repo_base.trim_end_matches('/').to_string();
        let summary_idx_url = format!("{repo_base}/summary.idx");
        info!(logger, "downloading Flathub summary.idx"; "url" => &summary_idx_url);
        let summary_idx_bytes = fetch_bytes_required(&logger, &client, &summary_idx_url).await?;

        let idx_sha256 = hex_encode(&Sha256::digest(&summary_idx_bytes));
        let subsummary_digests = parse_summary_idx(&summary_idx_bytes)?;

        let mut snapshot_keys = BTreeSet::new();
        snapshot_keys.insert(format!("summaries/{idx_sha256}.idx.sig"));

        let mut all_commits = BTreeSet::new();
        let mut matched_arches = 0usize;

        for arch in &arches {
            let Some(sub_digest) = subsummary_digests.get(arch) else {
                warn!(
                    logger,
                    "requested architecture not present in Flathub summary.idx";
                    "arch" => arch
                );
                continue;
            };
            matched_arches += 1;
            let sub_rel_path = format!("summaries/{sub_digest}.gz");
            let sub_url = format!("{repo_base}/{sub_rel_path}");
            info!(
                logger,
                "downloading Flathub architecture subsummary";
                "arch" => arch,
                "url" => &sub_url
            );
            let sub_gz = fetch_bytes_required(&logger, &client, &sub_url).await?;
            let mut raw_sub = Vec::new();
            GzDecoder::new(&sub_gz[..])
                .read_to_end(&mut raw_sub)
                .map_err(|err| {
                    Error::PipeError(format!(
                        "failed to gunzip Flathub subsummary {sub_rel_path}: {err}"
                    ))
                })?;
            let ref_map = parse_subsummary(&raw_sub)?;
            let arch_commits = select_commits_for_arch(&ref_map, arch, &popular_apps);
            info!(
                logger,
                "resolved Flathub subsummary commits";
                "arch" => arch,
                "total_refs" => ref_map.len(),
                "selected_commits" => arch_commits.len()
            );
            snapshot_keys.insert(sub_rel_path);
            all_commits.extend(arch_commits);
        }

        if matched_arches == 0 {
            return Err(Error::ConfigureError(format!(
                "none of the configured Flathub architectures ({:?}) were found in summary.idx",
                arches
            )));
        }

        for commit_hex in &all_commits {
            snapshot_keys.insert(format!(
                "objects/{}/{}.commit",
                &commit_hex[..2],
                &commit_hex[2..]
            ));
            snapshot_keys.insert(format!(
                "objects/{}/{}.commitmeta",
                &commit_hex[..2],
                &commit_hex[2..]
            ));
        }

        info!(
            logger,
            "resolving static deltas for {} unique Flathub commits...",
            all_commits.len()
        );
        progress.set_length(all_commits.len() as u64);
        progress.set_style(bar());

        let include_incremental = self.include_incremental_deltas;
        let commit_delta_paths: Vec<Vec<String>> =
            stream::iter(all_commits.into_iter().map(|commit_hex| {
                let client = client.clone();
                let repo_base = repo_base.clone();
                let progress = progress.clone();
                let logger = logger.clone();

                async move {
                    progress.set_message(&commit_hex);
                    let res = async {
                        let delta_id = csum_hex_to_delta_path(&commit_hex)?;
                        let index_rel = format!("delta-indexes/{delta_id}.index");
                        let index_url = format!("{repo_base}/{index_rel}");
                        let Some(index_bytes) =
                            fetch_bytes_optional(&logger, &client, &index_url).await?
                        else {
                            return Ok::<Vec<String>, Error>(vec![]);
                        };
                        let delta_dirs = parse_delta_index(&index_bytes, include_incremental)?;
                        let mut paths = Vec::with_capacity(1 + delta_dirs.len() * 4);
                        paths.push(index_rel);

                        for delta_dir in delta_dirs {
                            let sb_rel = format!("deltas/{delta_dir}/superblock");
                            let sb_url = format!("{repo_base}/{sb_rel}");
                            let Some(sb_bytes) =
                                fetch_bytes_optional(&logger, &client, &sb_url).await?
                            else {
                                warn!(
                                    logger,
                                    "Flathub delta superblock missing (404), skipping delta";
                                    "superblock" => &sb_rel
                                );
                                continue;
                            };
                            let spec = parse_superblock(&sb_bytes)?;
                            paths.push(sb_rel);
                            for part in 0..spec.num_parts {
                                paths.push(format!("deltas/{delta_dir}/{part}"));
                            }
                            for fb_obj in spec.fallback_objects {
                                paths.push(format!("objects/{fb_obj}"));
                            }
                        }
                        Ok(paths)
                    }
                    .await;

                    progress.inc(1);
                    match res {
                        Ok(paths) => Ok::<Vec<String>, Error>(paths),
                        Err(err) => {
                            warn!(
                                logger,
                                "failed to resolve static delta for commit {}: {:?}",
                                commit_hex,
                                err
                            );
                            Ok(vec![])
                        }
                    }
                }
            }))
            .buffer_unordered(config.concurrent_resolve.max(1))
            .try_collect()
            .await?;

        for paths in commit_delta_paths {
            snapshot_keys.extend(paths);
        }

        progress.finish_with_message("done");
        info!(
            logger,
            "Flathub popular snapshot resolved {} unique objects",
            snapshot_keys.len()
        );

        Ok(crate::utils::snapshot_string_to_path(
            snapshot_keys.into_iter().collect(),
        ))
    }

    fn is_partial_snapshot(&self) -> bool {
        true
    }

    fn allow_missing_on_get(&self, key: &str) -> bool {
        key.starts_with("deltas/") || key.starts_with("delta-indexes/")
    }

    fn info(&self) -> String {
        format!("flathub, {:?}", self)
    }
}

#[async_trait]
impl SourceStorage<SnapshotPath, TransferURL> for Flathub {
    async fn get_object(&self, snapshot: &SnapshotPath, _mission: &Mission) -> Result<TransferURL> {
        Ok(TransferURL(format!(
            "{}/{}",
            self.repo_base.trim_end_matches('/'),
            snapshot.0
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn append_aligned(buf: &mut Vec<u8>, align: usize) {
        let aligned = align_up(buf.len(), align);
        buf.resize(aligned, 0);
    }

    fn push_le_offset(buf: &mut Vec<u8>, offset: usize, width: usize) {
        for i in 0..width {
            buf.push(((offset >> (8 * i)) & 0xff) as u8);
        }
    }

    fn encode_var_array(elements: &[Vec<u8>], elem_align: usize) -> Vec<u8> {
        if elements.is_empty() {
            return vec![];
        }
        let mut body = Vec::new();
        let mut ends = Vec::with_capacity(elements.len());
        for (i, el) in elements.iter().enumerate() {
            if i > 0 {
                append_aligned(&mut body, elem_align);
            }
            body.extend_from_slice(el);
            ends.push(body.len());
        }
        // Choose framing width w such that framing_width(body.len() + ends.len() * w) == w.
        let mut w = 1usize;
        loop {
            let total = body.len() + ends.len() * w;
            let needed = framing_width(total);
            if needed == w {
                break;
            }
            w = needed;
        }
        for end in ends {
            push_le_offset(&mut body, end, w);
        }
        body
    }

    fn encode_sv_entry(key: &str, v_body: &[u8], v_type: &str) -> Vec<u8> {
        let mut ent = Vec::new();
        ent.extend_from_slice(key.as_bytes());
        ent.push(0);
        let s_end = ent.len();
        append_aligned(&mut ent, 8);
        ent.extend_from_slice(v_body);
        ent.push(0);
        ent.extend_from_slice(v_type.as_bytes());
        let w = framing_width(ent.len() + 1);
        push_le_offset(&mut ent, s_end, w);
        ent
    }

    #[test]
    fn test_csum_hex_to_delta_b64_and_path() {
        let csum = "438ce341ad87afa48e14df6ef1f77547cce9010ca9d2f68165c9253b2ad575bb";
        let b64 = csum_hex_to_delta_b64(csum).unwrap();
        assert_eq!(b64.len(), 43);
        assert_eq!(b64, "Q4zjQa2Hr6SOFN9u8fd1R8zpAQyp0vaBZcklOyrVdbs");
        let path = csum_hex_to_delta_path(csum).unwrap();
        assert_eq!(path, "Q4/zjQa2Hr6SOFN9u8fd1R8zpAQyp0vaBZcklOyrVdbs");

        let from = "941ab21f703052d844b8d4b4b318c7b4a0e6d9f7ac3ea78fc9b9a6068ddf7db5";
        let inc_dir = delta_key_to_dir(&format!("{from}-{csum}")).unwrap();
        assert_eq!(
            inc_dir,
            "lB/qyH3AwUthEuNS0sxjHtKDm2fesPqePybmmBo3ffbU-Q4zjQa2Hr6SOFN9u8fd1R8zpAQyp0vaBZcklOyrVdbs"
        );
    }

    #[test]
    fn test_parse_popular_apps_page() {
        let json = r#"{
            "hits": [
                {"app_id": "org.vinegarhq.Sober"},
                {"app_id": "com.discordapp.Discord"}
            ],
            "totalPages": 53
        }"#;
        let (ids, total_pages) = parse_popular_apps_page(json).unwrap();
        assert_eq!(ids, vec!["org.vinegarhq.Sober", "com.discordapp.Discord"]);
        assert_eq!(total_pages, Some(53));
    }

    #[test]
    fn test_parse_summary_idx() {
        let digest_x86 = [0xaa_u8; 32];
        let digest_arm = [0xbb_u8; 32];

        let make_arch_entry = |arch: &str, digest: &[u8; 32]| -> Vec<u8> {
            // inner is (aya{sv}): ay (32 bytes) + empty a{sv} + 1-byte framing offset (32)
            let mut inner = Vec::from(&digest[..]);
            inner.push(32);

            let mut ent = Vec::from(arch.as_bytes());
            ent.push(0);
            let s_end = ent.len();
            append_aligned(&mut ent, 8);
            ent.extend_from_slice(&inner);
            ent.push(s_end as u8);
            ent
        };

        let sub_array = encode_var_array(
            &[
                make_arch_entry("x86_64", &digest_x86),
                make_arch_entry("aarch64", &digest_arm),
            ],
            8,
        );
        let mut idx = sub_array.clone();
        // Empty trailing a{sv}, then 1-byte framing offset for sub_array end.
        let sub_end = idx.len();
        idx.push(sub_end as u8);

        let parsed = parse_summary_idx(&idx).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed.get("x86_64").unwrap(), &hex_encode(&digest_x86));
        assert_eq!(parsed.get("aarch64").unwrap(), &hex_encode(&digest_arm));
    }

    #[test]
    fn test_parse_subsummary_and_select_commits() {
        let app_csum = [0x11_u8; 32];
        let rt_csum = [0x22_u8; 32];
        let appstream2_csum = [0x33_u8; 32];
        let legacy_appstream_csum = [0x44_u8; 32];

        let make_ref_entry = |ref_name: &str, csum: &[u8; 32], ini_opt: Option<&str>| -> Vec<u8> {
            let asv = if let Some(ini) = ini_opt {
                let mut tts = vec![0u8; 16];
                tts.extend_from_slice(ini.as_bytes());
                tts.push(0);
                encode_var_array(&[encode_sv_entry("xa.data", &tts, "(tts)")], 8)
            } else {
                vec![]
            };

            let mut inner = vec![0u8; 8]; // u64 commit size
            inner.extend_from_slice(csum); // 32-byte ay (ends at 40)
            append_aligned(&mut inner, 8);
            inner.extend_from_slice(&asv);
            inner.push(40u8); // ay_end = 40

            let mut ent = Vec::from(ref_name.as_bytes());
            ent.push(0);
            let s_end = ent.len();
            append_aligned(&mut ent, 8);
            ent.extend_from_slice(&inner);
            let w = framing_width(ent.len() + 1);
            push_le_offset(&mut ent, s_end, w);
            ent
        };

        let refs_array = encode_var_array(
            &[
                make_ref_entry("appstream/x86_64", &legacy_appstream_csum, None),
                make_ref_entry("appstream2/x86_64", &appstream2_csum, None),
                make_ref_entry(
                    "app/org.example.App/x86_64/stable",
                    &app_csum,
                    Some("[Application]\nruntime=org.gnome.Platform/x86_64/48\n"),
                ),
                make_ref_entry("runtime/org.gnome.Platform/x86_64/48", &rt_csum, None),
            ],
            8,
        );
        let mut sub = refs_array.clone();
        let refs_end = sub.len();
        let w = framing_width(refs_end + 2);
        push_le_offset(&mut sub, refs_end, w);

        let ref_map = parse_subsummary(&sub).unwrap();
        assert_eq!(ref_map.len(), 4);
        assert_eq!(
            ref_map["app/org.example.App/x86_64/stable"]
                .runtime
                .as_deref(),
            Some("org.gnome.Platform/x86_64/48")
        );

        let commits = select_commits_for_arch(&ref_map, "x86_64", &["org.example.App".to_string()]);
        assert!(commits.contains(&hex_encode(&app_csum)));
        assert!(commits.contains(&hex_encode(&rt_csum)));
        assert!(commits.contains(&hex_encode(&appstream2_csum)));
        assert!(!commits.contains(&hex_encode(&legacy_appstream_csum)));
    }

    #[test]
    fn test_allow_missing_on_get_only_for_static_deltas() {
        let flathub = Flathub {
            repo_base: "https://dl.flathub.org/repo".to_string(),
            popular_api_url: "https://flathub.org/api/v2/collection/popular".to_string(),
            top_packages_limit: 100,
            arches: "x86_64".to_string(),
            include_incremental_deltas: false,
        };
        assert!(flathub.allow_missing_on_get("deltas/rR/abc/0"));
        assert!(flathub.allow_missing_on_get("deltas/rR/abc/superblock"));
        assert!(flathub.allow_missing_on_get("delta-indexes/rR/abc.index"));
        assert!(!flathub.allow_missing_on_get("objects/ad/1234.commit"));
        assert!(!flathub.allow_missing_on_get("summaries/abc.gz"));
    }

    #[test]
    fn test_parse_delta_index_filters_incremental_by_default() {
        let to_hex = "438ce341ad87afa48e14df6ef1f77547cce9010ca9d2f68165c9253b2ad575bb";
        let from_hex = "941ab21f703052d844b8d4b4b318c7b4a0e6d9f7ac3ea78fc9b9a6068ddf7db5";
        let inc_key = format!("{from_hex}-{to_hex}");

        let inner_asv = encode_var_array(
            &[
                encode_sv_entry(to_hex, &[0u8; 32], "ay"),
                encode_sv_entry(&inc_key, &[0u8; 32], "ay"),
            ],
            8,
        );
        let outer_asv = encode_var_array(
            &[encode_sv_entry("ostree.static-deltas", &inner_asv, "a{sv}")],
            8,
        );

        let scratch_only = parse_delta_index(&outer_asv, false).unwrap();
        assert_eq!(
            scratch_only,
            vec!["Q4/zjQa2Hr6SOFN9u8fd1R8zpAQyp0vaBZcklOyrVdbs"]
        );

        let with_inc = parse_delta_index(&outer_asv, true).unwrap();
        assert_eq!(with_inc.len(), 2);
    }

    #[test]
    fn test_parse_superblock() {
        // Construct a synthetic superblock with 2 parts and 1 fallback object (type 1 = filez).
        let dummy_part = vec![0u8; 24];
        let entries_buf = encode_var_array(&[dummy_part.clone(), dummy_part], 8);

        let fb_csum = [0x5c_u8; 32];
        let mut fb_ent = vec![1u8]; // type 1 = filez
        fb_ent.extend_from_slice(&fb_csum); // 32-byte ay (ends at 33)
        append_aligned(&mut fb_ent, 8);
        fb_ent.extend_from_slice(&[0u8; 16]); // tt
        fb_ent.push(33u8); // ay_end = 33
        let fb_buf = encode_var_array(&[fb_ent], 8);

        // Superblock layout up to child 5 end (offset 32, purposefully unaligned at 36):
        let mut sb = vec![0u8; 36];
        let off0 = 8usize;
        let off1 = 16usize;
        let off2 = 20usize;
        let off3 = 32usize;
        let off4 = 36usize; // child 5 (ay) ends at 36 -> child 6 starts at align8(36) = 40
        append_aligned(&mut sb, 8);
        assert_eq!(sb.len(), 40);
        sb.extend_from_slice(&entries_buf);
        let off5 = sb.len(); // child 6 ends at off5 -> child 7 starts at align8(off5)
        append_aligned(&mut sb, 8);
        sb.extend_from_slice(&fb_buf);

        // Push 6 framing offsets in reverse order (offs[5]..offs[0]), width 1.
        for &off in &[off5, off4, off3, off2, off1, off0] {
            sb.push(off as u8);
        }

        let spec = parse_superblock(&sb).unwrap();
        assert_eq!(spec.num_parts, 2);
        let expected_hex = hex_encode(&fb_csum);
        assert_eq!(
            spec.fallback_objects,
            vec![format!(
                "{}/{}.filez",
                &expected_hex[..2],
                &expected_hex[2..]
            )]
        );
    }
}
