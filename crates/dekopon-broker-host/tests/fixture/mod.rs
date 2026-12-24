#![allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_types,
    dead_code
)]

use serde_json::Value;

pub struct Stdout(std::thread::JoinHandle<Vec<u8>>);

impl Stdout {
    #[must_use]
    pub fn bytes(self) -> Vec<u8> {
        self.0.join().unwrap()
    }

    #[must_use]
    pub fn json(self) -> Value {
        serde_json::from_slice(&self.bytes()).unwrap()
    }
}

#[must_use]
pub fn piped_stdout() -> (dekopon_broker_host::asset::AssetInputs, Stdout) {
    let (host, mut peer) = std::os::unix::net::UnixStream::pair().unwrap();
    let capture = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut peer, &mut bytes).unwrap();
        bytes
    });
    let assets = dekopon_broker_host::asset::AssetInputs {
        streams: Some(dekopon_broker_host::Streams {
            stdin: None,
            stdout: host.into(),
        }),
        ..Default::default()
    };
    (assets, Stdout(capture))
}
