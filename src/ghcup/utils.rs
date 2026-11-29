use std::fmt;
use std::fmt::{Debug, Display};
use std::str::FromStr;

use itertools::Itertools;
use lazy_static::lazy_static;
use reqwest::Client;
use serde::Deserialize;

use crate::error::Result;

use super::GhcupRepoConfig;

lazy_static! {
    static ref YAML_CONFIG_PATTERN: regex::Regex =
        regex::Regex::new(r"ghcup-(?P<ver>\d+\.\d+\.\d+).yaml(?P<sig>\.sig)?$").unwrap();
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub struct Version {
    pub major: usize,
    pub minor: usize,
    pub patch: usize,
}

impl Version {
    pub const fn new(major: usize, minor: usize, patch: usize) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }
}

impl Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

impl FromStr for Version {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        s.split('.')
            .collect_tuple()
            .and_then(|(major, minor, patch): (&str, &str, &str)| {
                Some(Version::new(
                    major.parse().ok()?,
                    minor.parse().ok()?,
                    patch.parse().ok()?,
                ))
            })
            .ok_or(())
    }
}

#[derive(Debug, Deserialize)]
struct TreeMeta {
    tree: Vec<FileMeta>,
}

#[derive(Debug, Deserialize)]
pub struct FileMeta {
    path: String,
    #[serde(rename = "type")]
    ty: NodeType,
    #[expect(dead_code)]
    url: String,
}

#[derive(Debug, Copy, Clone, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum NodeType {
    Tree,
    Blob,
}

#[derive(Debug, Clone)]
pub struct ObjectInfo {
    pub name: String,
    pub path: String,
    pub is_sig: bool,
    pub version: Version,
}

#[derive(Debug, Clone)]
pub struct ObjectInfoWithUrl {
    pub name: String,
    #[expect(dead_code)]
    pub path: String,
    #[expect(dead_code)]
    pub is_sig: bool,
    #[expect(dead_code)]
    pub version: Version,
    pub url: String,
}

pub async fn list_files(
    client: &Client,
    config: &GhcupRepoConfig,
    commit: &str,
) -> Result<Vec<FileMeta>> {
    let tree_url = format!(
        "https://api.github.com/repos/{}/git/trees/{}",
        config.repo, commit
    );

    let tree_meta: TreeMeta = crate::utils::add_github_auth(client.get(tree_url))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(tree_meta
        .tree
        .into_iter()
        .filter(|item| item.ty == NodeType::Blob)
        .collect())
}

pub fn filter_map_file_objs(
    files: impl IntoIterator<Item = FileMeta>,
) -> impl Iterator<Item = ObjectInfo> {
    files.into_iter().filter_map(|f: FileMeta| {
        YAML_CONFIG_PATTERN.captures(&f.path).and_then(|c| {
            c.name("ver").and_then(|m| {
                let name = f.path.split('/').next_back().unwrap().to_string();
                Some(ObjectInfo {
                    name,
                    is_sig: c.name("sig").is_some(),
                    path: f.path.clone(),
                    version: Version::from_str(m.as_str()).ok()?,
                })
            })
        })
    })
}

/// Build the direct `raw.githubusercontent.com` download URL without issuing a
/// per-file GitHub REST `/contents/{path}` API request.
pub fn raw_blob_url(config: &GhcupRepoConfig, object: ObjectInfo) -> ObjectInfoWithUrl {
    let url = format!(
        "https://raw.githubusercontent.com/{}/{}/{}",
        config.repo.trim_matches('/'),
        config.branch.trim_matches('/'),
        object.path.trim_start_matches('/')
    );
    ObjectInfoWithUrl {
        name: object.name,
        path: object.path,
        version: object.version,
        is_sig: object.is_sig,
        url,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_blob_url_builds_direct_github_raw_link() {
        let cfg = GhcupRepoConfig {
            repo: "haskell/ghcup-metadata".to_string(),
            branch: "master".to_string(),
        };
        let obj = ObjectInfo {
            name: "ghcup-0.0.9.yaml".to_string(),
            path: "ghcup-0.0.9.yaml".to_string(),
            is_sig: false,
            version: Version::new(0, 0, 9),
        };
        let resolved = raw_blob_url(&cfg, obj);
        assert_eq!(
            resolved.url,
            "https://raw.githubusercontent.com/haskell/ghcup-metadata/master/ghcup-0.0.9.yaml"
        );
    }
}
