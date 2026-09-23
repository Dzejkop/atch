use std::path::Path;

use anyhow::{Context, Result, bail};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};

pub const MAX_ATTACHMENT_BYTES: usize = 5 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub name: String,
    pub bytes: String,
}

impl Attachment {
    pub fn from_path(path: &Path) -> Result<(Self, String)> {
        let data = std::fs::read(path)
            .with_context(|| format!("reading attachment {}", path.display()))?;
        if data.len() > MAX_ATTACHMENT_BYTES {
            bail!(
                "attachment is {} bytes; the limit is {} bytes",
                data.len(),
                MAX_ATTACHMENT_BYTES
            );
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .context("the attachment needs a UTF-8 file name")?
            .to_owned();
        let hash = blake3::hash(&data).to_hex().to_string();
        Ok((
            Self {
                name,
                bytes: STANDARD.encode(data),
            },
            hash,
        ))
    }

    pub fn decode(&self) -> Result<Vec<u8>> {
        let data = STANDARD
            .decode(&self.bytes)
            .context("decoding attachment bytes")?;
        if data.len() > MAX_ATTACHMENT_BYTES {
            bail!(
                "attachment is {} bytes; the limit is {} bytes",
                data.len(),
                MAX_ATTACHMENT_BYTES
            );
        }
        Ok(data)
    }

    pub fn validate(body: &str, expected_hash: Option<&str>) -> Result<Self> {
        let attachment: Self =
            serde_json::from_str(body).context("decoding attachment metadata")?;
        if attachment.name.is_empty() || attachment.name.contains(['/', '\\', '\0']) {
            bail!("attachment has an invalid file name");
        }
        let data = attachment.decode()?;
        let expected_hash = expected_hash.context("attachment is missing its content hash")?;
        if blake3::hash(&data).to_hex().as_str() != expected_hash {
            bail!("attachment content does not match its hash");
        }
        Ok(attachment)
    }
}
