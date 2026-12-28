#![forbid(unsafe_code)]

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Volume(u8),
    Mute(bool),
    Output(OutputKind),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OutputKind {
    Speakers = 0,
    Headphones = 1,
    Other = 2,
}

impl From<u8> for OutputKind {
    fn from(value: u8) -> Self {
        match value {
            0 => Self::Speakers,
            1 => Self::Headphones,
            _ => Self::Other,
        }
    }
}

impl Event {
    pub const SERIALIZED_LENGTH: usize = 2;

    pub fn serialize(self) -> [u8; Self::SERIALIZED_LENGTH] {
        match self {
            Self::Volume(volume) => [1, volume],
            Self::Mute(muted) => [2, muted as u8],
            Self::Output(kind) => [3, kind as u8],
        }
    }

    pub fn deserialize(buf: [u8; Self::SERIALIZED_LENGTH]) -> Self {
        match buf[0] {
            1 => {
                let volume = buf[1];
                Self::Volume(volume)
            }
            2 => {
                let muted = bool::try_from(buf[1]).unwrap();
                Self::Mute(muted)
            }
            3 => Self::Output(OutputKind::from(buf[1])),

            _ => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Event, OutputKind};

    #[test]
    fn test_volume() {
        let e = Event::Volume(42);
        assert_eq!(Event::deserialize(e.serialize()), e);
    }

    #[test]
    fn test_muted() {
        let e = Event::Mute(true);
        assert_eq!(Event::deserialize(e.serialize()), e);

        let e = Event::Mute(false);
        assert_eq!(Event::deserialize(e.serialize()), e);
    }

    #[test]
    fn test_output() {
        for kind in [
            OutputKind::Speakers,
            OutputKind::Headphones,
            OutputKind::Other,
        ] {
            let e = Event::Output(kind);
            assert_eq!(Event::deserialize(e.serialize()), e);
        }
    }
}
