use crate::pipewire::{Pipewire, SinkProps};
use anyhow::Result;
use pollsendd::Service;
use rustix::event::{PollFd, PollFlags};
use std::{os::fd::AsRawFd, time::Duration};

const RECONNECT_INTERVAL: Duration = Duration::from_secs(1);

pub struct PwMonService {
    pw: Pipewire,
    sent: SinkProps,
}

impl PwMonService {
    pub(crate) fn new() -> Result<Self> {
        let pw = Pipewire::connect()?;
        Ok(Self {
            pw,
            sent: SinkProps::default(),
        })
    }

    fn reconnect(&mut self) {
        self.pw = loop {
            std::thread::sleep(RECONNECT_INTERVAL);
            match Pipewire::connect() {
                Ok(pw) => break pw,
                Err(err) => log::debug!("failed to reconnect to pipewire: {err:?}"),
            }
        };
        log::info!("reconnected to pipewire");
    }
}

impl Service<1> for PwMonService {
    type Error = PwMonServiceError;

    fn pollfds(&mut self) -> Result<impl Iterator<Item = rustix::event::PollFd<'_>>, Self::Error> {
        Ok([PollFd::new(&self.pw, PollFlags::IN)].into_iter())
    }

    fn owns_fd(&self, fd: i32) -> bool {
        self.pw.as_raw_fd() == fd
    }

    fn on_readable(
        &mut self,
        _fd: i32,
        mut broadcast: impl FnMut(&[u8]),
    ) -> Result<(), Self::Error> {
        let props = match self.pw.drain() {
            Ok(props) => props,
            Err(err) => {
                log::error!("{err:?}, reconnecting...");
                self.reconnect();
                return Ok(());
            }
        };
        let changed = props.changed_since(self.sent);
        self.sent.merge(changed);
        for event in changed.events() {
            (broadcast)(&event.serialize());
        }
        Ok(())
    }

    fn on_writable(&mut self, _fd: i32, _broadcast: impl FnMut(&[u8])) -> Result<(), Self::Error> {
        Ok(())
    }

    fn on_poll_error(
        &mut self,
        _fd: i32,
        revents: rustix::event::PollFlags,
    ) -> Result<(), Self::Error> {
        Err(anyhow::anyhow!("Pipewire poll error: got revents {revents:?}").into())
    }

    fn on_client_connected(&mut self, mut write: impl FnMut(Vec<u8>)) -> Result<(), Self::Error> {
        for event in self.sent.events() {
            (write)(event.serialize().to_vec());
        }
        Ok(())
    }

    fn on_client_request(&mut self, _request: [u8; 1]) -> Result<(), Self::Error> {
        Ok(())
    }
}

pub struct PwMonServiceError(anyhow::Error);
impl std::fmt::Display for PwMonServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl std::fmt::Debug for PwMonServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.0)
    }
}
impl core::error::Error for PwMonServiceError {}
impl From<anyhow::Error> for PwMonServiceError {
    fn from(err: anyhow::Error) -> Self {
        Self(err)
    }
}
