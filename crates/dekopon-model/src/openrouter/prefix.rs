use crate::{
    body::{Chunk, OpaqueSource, SliceBody},
    error::TransportFailure,
    model::OpaqueReasoning,
};
use http_body::Body as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{io, pin::Pin};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReasoningPrefix([u8; 32]);

#[derive(Default)]
pub(super) struct Prefix(Sha256);

impl io::Write for Prefix {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Prefix {
    fn digest(&self) -> ReasoningPrefix {
        ReasoningPrefix(self.0.clone().finalize().into())
    }

    pub(super) fn bind(
        &mut self,
        value: &serde_json::Value,
    ) -> Result<OpaqueReasoning, TransportFailure> {
        let mut block = OpaqueReasoning::from_value(value).map_err(TransportFailure::Encoding)?;
        block.prefix = Some(self.digest());
        self.0.update(b"reasoning");
        self.0.update(block.bytes());
        Ok(block)
    }

    pub(super) async fn admit(
        &mut self,
        prefix: Option<ReasoningPrefix>,
        source: impl FnOnce() -> OpaqueSource,
        sent: &mut Vec<OpaqueSource>,
    ) -> Result<(), TransportFailure> {
        if prefix == Some(self.digest()) {
            self.0.update(b"reasoning");
            let source = source();
            match &source {
                OpaqueSource::Owned(bytes) => self.0.update(bytes),
                OpaqueSource::File { .. } => self.chunks(&[Chunk::Opaque(source.clone())]).await?,
            }
            sent.push(source);
        }
        Ok(())
    }

    pub(super) fn message(&mut self) {
        self.0.update(b"message");
    }

    pub(super) async fn chunks(&mut self, chunks: &[Chunk]) -> Result<(), TransportFailure> {
        let mut body = SliceBody::untracked(chunks).map_err(TransportFailure::Body)?;
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            if let Some(data) = frame.map_err(TransportFailure::Body)?.data_ref() {
                self.0.update(data);
            }
        }
        Ok(())
    }
}
