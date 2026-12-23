use async_trait::async_trait;

use crate::common::{Mission, SnapshotConfig, SnapshotPath};
use crate::error::Result;
use crate::traits::{Diff, Key, Metadata, SnapshotStorage};

#[derive(Clone, Debug, Default)]
pub struct SnapshotMetaFlag {
    pub force: bool,
    pub force_last: bool,
    /// Regenerate even a same-size object if the target cannot supply a comparable ETag.
    pub force_without_md5: bool,
}

#[derive(Clone, Debug, Default)]
pub struct SnapshotMeta {
    pub key: String,
    pub size: Option<u64>,
    pub last_modified: Option<u64>,
    pub checksum_method: Option<String>,
    pub checksum: Option<String>,
    pub md5: Option<String>,
    pub flags: SnapshotMetaFlag,
}

impl SnapshotMeta {
    pub fn new(key: String) -> Self {
        Self {
            key,
            ..Default::default()
        }
    }
    pub fn force(key: String) -> Self {
        Self {
            key,
            flags: SnapshotMetaFlag {
                force: true,
                force_last: true,
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

#[allow(dead_code)]
pub struct MetaAsPath<Source: SnapshotStorage<SnapshotMeta> + std::fmt::Debug + std::marker::Send> {
    source: Source,
}

#[async_trait]
impl<Source: SnapshotStorage<SnapshotMeta> + std::fmt::Debug + std::marker::Send>
    SnapshotStorage<SnapshotPath> for MetaAsPath<Source>
{
    async fn snapshot(
        &mut self,
        mission: Mission,
        config: &SnapshotConfig,
    ) -> Result<Vec<SnapshotPath>> {
        let snapshot = self.source.snapshot(mission, config).await?;
        Ok(snapshot
            .into_iter()
            .map(|item| SnapshotPath::new(item.key))
            .collect())
    }

    fn info(&self) -> String {
        format!("as snapshot path, {:?}", self.source)
    }
}

impl Key for SnapshotMeta {
    fn key(&self) -> &str {
        &self.key
    }

    fn key_mut(&mut self) -> &mut String {
        &mut self.key
    }
}

fn compare_option<T: Eq>(a: &Option<T>, b: &Option<T>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a == b,
        _ => true,
    }
}

impl Diff for SnapshotMeta {
    fn diff(&self, other: &Self) -> bool {
        if !compare_option(&self.size, &other.size) {
            return true;
        }
        if !compare_option(&self.last_modified, &other.last_modified) {
            return true;
        }
        if !compare_option(&self.checksum_method, &other.checksum_method) {
            return true;
        }
        if !compare_option(&self.checksum, &other.checksum) {
            return true;
        }
        if self.flags.force_without_md5 && other.md5.is_none() {
            return true;
        }
        if !compare_option(&self.md5, &other.md5) {
            return true;
        }
        if self.flags.force || other.flags.force {
            return true;
        }
        false
    }
}

impl Metadata for SnapshotMeta {
    fn priority(&self) -> isize {
        if self.flags.force_last { -1 } else { 0 }
    }

    fn last_modified(&self) -> Option<u64> {
        self.last_modified
    }

    fn checksum(&self) -> Option<&str> {
        self.checksum.as_deref()
    }

    fn checksum_method(&self) -> Option<&str> {
        self.checksum_method.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_uses_md5_without_breaking_sha256_sources() {
        let same_a = SnapshotMeta {
            key: "torch/index.v1_html".to_string(),
            size: Some(42),
            md5: Some("0123456789abcdef0123456789abcdef".to_string()),
            ..Default::default()
        };
        let same_b = SnapshotMeta {
            key: "torch/index.v1_html".to_string(),
            size: Some(42),
            md5: Some("0123456789abcdef0123456789abcdef".to_string()),
            ..Default::default()
        };
        assert!(!same_a.diff(&same_b));

        let changed_md5 = SnapshotMeta {
            key: "torch/index.v1_html".to_string(),
            size: Some(42),
            md5: Some("fedcba9876543210fedcba9876543210".to_string()),
            ..Default::default()
        };
        assert!(same_a.diff(&changed_md5));

        let conda_src = SnapshotMeta {
            key: "conda-forge/noarch/pkg.conda".to_string(),
            size: Some(1234),
            checksum_method: Some("sha256".to_string()),
            checksum: Some("deadbeef".to_string()),
            ..Default::default()
        };
        let s3_target = SnapshotMeta {
            key: "conda-forge/noarch/pkg.conda".to_string(),
            size: Some(1234),
            md5: Some("0123456789abcdef0123456789abcdef".to_string()),
            ..Default::default()
        };
        assert!(
            !conda_src.diff(&s3_target),
            "S3 ETag MD5 must not trigger spurious re-uploads for SHA-256 sources"
        );
    }
}
