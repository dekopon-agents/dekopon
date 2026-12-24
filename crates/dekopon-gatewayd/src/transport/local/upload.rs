use dekopon_core::base64::{DecodeError, Engine as _, STANDARD};
use dekopon_model::asset::{BlobError, DiskBlob, MAX_ATTACHMENT_BYTES};
use tokio::io::AsyncWriteExt as _;

use super::wire::FileHeader;
use crate::{
    asset::{AssetSourceRef, PendingAsset, byte_limit, signature_mime},
    transport::floor_boundary,
};
use dekopon_core::asset::AssetKind;

const MAX_NAME_BYTES: usize = 128;
const HEAD_BYTES: usize = 8 * 1024;

#[derive(Debug, thiserror::Error)]
pub(super) enum UploadError {
    #[error("{name} is {bytes} bytes; a file of this type may be at most {limit}.")]
    TooLarge {
        name: String,
        bytes: u64,
        limit: u64,
    },
    #[error("{name} is not complete: {missing} of its bytes never came.")]
    Unfinished { name: String, missing: u64 },
    #[error(
        "{name} still needs {missing} bytes, and this line is not one of its chunks: {source}."
    )]
    Interrupted {
        name: String,
        missing: u64,
        source: serde_json::Error,
    },
    #[error("A chunk of {name} is not base64: {source}.")]
    Encoding { name: String, source: DecodeError },
    #[error("{name} is longer than the {bytes} bytes its request declared.")]
    Overrun { name: String, bytes: u64 },
    #[error("The gateway could not keep {name}: {source}.")]
    Spool { name: String, source: BlobError },
}

pub(super) struct Upload {
    waiting: std::vec::IntoIter<FileHeader>,
    current: Option<Spool>,
    done: Vec<PendingAsset>,
}

struct Spool {
    name: String,
    bytes: u64,
    written: u64,
    head: Vec<u8>,
    file: tokio::fs::File,
    // The broker refuses a writable descriptor, and a command is handed this one.
    finished: std::fs::File,
}

impl Upload {
    pub(super) fn new(files: Vec<FileHeader>) -> Result<Self, Vec<UploadError>> {
        let files: Vec<_> = files
            .into_iter()
            .map(|file| FileHeader {
                name: shown_name(&file.name),
                bytes: file.bytes,
            })
            .collect();
        let limit = MAX_ATTACHMENT_BYTES as u64;
        let oversized: Vec<_> = files
            .iter()
            .filter(|file| file.bytes > limit)
            .map(|file| UploadError::TooLarge {
                name: file.name.clone(),
                bytes: file.bytes,
                limit,
            })
            .collect();
        if !oversized.is_empty() {
            return Err(oversized);
        }
        Ok(Self {
            done: Vec::with_capacity(files.len()),
            waiting: files.into_iter(),
            current: None,
        })
    }

    pub(super) async fn write(&mut self, encoded: &str) -> Result<(), UploadError> {
        match &mut self.current {
            Some(spool) => spool.write(encoded).await,
            None => Ok(()),
        }
    }

    pub(super) async fn complete(&mut self) -> Result<Option<Vec<PendingAsset>>, UploadError> {
        loop {
            match self.current.take() {
                Some(spool) if spool.written < spool.bytes => {
                    self.current = Some(spool);
                    return Ok(None);
                }
                Some(spool) => self.done.push(spool.finish().await?),
                None => match self.waiting.next() {
                    Some(header) => self.current = Some(Spool::open(header).await?),
                    None => return Ok(Some(std::mem::take(&mut self.done))),
                },
            }
        }
    }

    fn missing(self) -> (String, u64) {
        self.current.map_or_else(Default::default, |spool| {
            (spool.name, spool.bytes.saturating_sub(spool.written))
        })
    }

    pub(super) fn unfinished(self) -> UploadError {
        let (name, missing) = self.missing();
        UploadError::Unfinished { name, missing }
    }

    pub(super) fn interrupted(self, source: serde_json::Error) -> UploadError {
        let (name, missing) = self.missing();
        UploadError::Interrupted {
            name,
            missing,
            source,
        }
    }
}

impl Spool {
    async fn open(FileHeader { name, bytes }: FileHeader) -> Result<Self, UploadError> {
        let opened = dekopon_concurrency::offload(spool)
            .await
            .map_err(|error| std::io::Error::other(dekopon_core::TaskOutcome::from(error)))
            .flatten();
        match opened {
            Ok((file, finished)) => Ok(Self {
                name,
                bytes,
                written: 0,
                head: Vec::new(),
                file: tokio::fs::File::from_std(file),
                finished,
            }),
            Err(error) => Err(UploadError::Spool {
                name,
                source: error.into(),
            }),
        }
    }

    async fn write(&mut self, encoded: &str) -> Result<(), UploadError> {
        let chunk = STANDARD
            .decode(encoded)
            .map_err(|source| UploadError::Encoding {
                name: self.name.clone(),
                source,
            })?;
        self.written += chunk.len() as u64;
        if self.written > self.bytes {
            return Err(UploadError::Overrun {
                name: self.name.clone(),
                bytes: self.bytes,
            });
        }
        let room = HEAD_BYTES.saturating_sub(self.head.len()).min(chunk.len());
        self.head.extend_from_slice(&chunk[..room]);
        self.file
            .write_all(&chunk)
            .await
            .map_err(|error| self.spool_error(error))
    }

    fn spool_error(&self, error: impl Into<BlobError>) -> UploadError {
        UploadError::Spool {
            name: self.name.clone(),
            source: error.into(),
        }
    }

    async fn finish(mut self) -> Result<PendingAsset, UploadError> {
        let mime = media_type(&self.name, &self.head);
        let source = AssetSourceRef::Local { arriving: None };
        let limit = byte_limit(&mime, Some(&source));
        if self.bytes > limit {
            return Err(UploadError::TooLarge {
                name: self.name,
                bytes: self.bytes,
                limit,
            });
        }
        if let Err(error) = self.file.flush().await {
            return Err(self.spool_error(error));
        }
        let blob = DiskBlob::from_descriptor(self.finished.into(), self.written as usize).map_err(
            |source| UploadError::Spool {
                name: self.name.clone(),
                source,
            },
        )?;
        Ok(PendingAsset {
            name: self.name,
            mime,
            size: Some(self.bytes),
            source: Some(AssetSourceRef::Local {
                arriving: Some(blob),
            }),
        })
    }
}

fn spool() -> std::io::Result<(std::fs::File, std::fs::File)> {
    let named = tempfile::NamedTempFile::new()?;
    let finished = std::fs::File::open(named.path())?;
    let (file, path) = named.into_parts();
    path.close()?;
    Ok((file, finished))
}

fn shown_name(name: &str) -> String {
    let base = name.rsplit('/').next().unwrap_or_default();
    let shown: String = base.chars().filter(|c| !c.is_control()).collect();
    if shown.is_empty() {
        return crate::asset::UNNAMED_FILE.to_owned();
    }
    shown[..floor_boundary(&shown, MAX_NAME_BYTES)].to_owned()
}

fn media_type(name: &str, head: &[u8]) -> String {
    if let Some(mime) = signature_mime(head) {
        return mime.to_owned();
    }
    let guess = mime_guess::from_path(name).first_raw();
    let text = !head.contains(&0)
        && match std::str::from_utf8(head) {
            Ok(_) => true,
            Err(error) => error.error_len().is_none(),
        };
    // Extensions lie about text: `.ts` is registered as video, and a source file is readable only
    // as a text type.
    let fits = |mime: &&str| match AssetKind::of(mime) {
        AssetKind::TextDocument => text,
        AssetKind::Other if *mime == "image/svg+xml" => text,
        AssetKind::Image
        | AssetKind::BinaryDocument
        | AssetKind::Audio
        | AssetKind::Video
        | AssetKind::Other => !text,
    };
    let fallback = if text {
        "text/plain"
    } else {
        "application/octet-stream"
    };
    guess.filter(fits).unwrap_or(fallback).to_owned()
}

#[cfg(test)]
mod tests {
    use super::{media_type, shown_name};

    #[test]
    fn a_file_is_typed_by_its_bytes_before_its_name() {
        for (name, head, mime) in [
            ("diff.txt", &b"--- a\n+++ b\n"[..], "text/plain"),
            ("main.ts", b"export {}", "text/plain"),
            ("notes.md", b"# hi", "text/markdown"),
            ("rows.csv", b"a,b", "text/csv"),
            ("logo.svg", b"<svg/>", "image/svg+xml"),
            ("Makefile", b"all:\n", "text/plain"),
            ("lies.txt", b"\x89PNG\r\n\x1a\n", "image/png"),
            ("lies.txt", b"\x00\x01", "application/octet-stream"),
            ("clip.mp3", b"ID3\x04\x00", "audio/mpeg"),
            ("cut.txt", "é".as_bytes().split_at(1).0, "text/plain"),
        ] {
            assert_eq!(media_type(name, head), mime, "{name}");
        }
    }

    #[test]
    fn a_name_reaches_the_prompt_without_its_path_or_control_characters() {
        assert_eq!(shown_name("/home/you/a\nb.txt"), "ab.txt");
        assert_eq!(shown_name("dir/"), "attachment");
        assert_eq!(shown_name(&"é".repeat(100)).len(), 128);
    }
}
