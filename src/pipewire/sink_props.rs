use anyhow::{Result, anyhow, bail};
use pipewire::spa::{
    pod::{Pod, Property, Value, ValueArray, deserialize::PodDeserializer},
    sys::{
        SPA_PARAM_ROUTE_device, SPA_PARAM_ROUTE_info, SPA_PARAM_ROUTE_props,
        SPA_PROP_channelVolumes, SPA_PROP_mute,
    },
};
use pipewire_mon::{Event, OutputKind};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SinkProps {
    pub(crate) volume: Option<u8>,
    pub(crate) muted: Option<bool>,
    pub(crate) output: Option<OutputKind>,
}

impl SinkProps {
    pub(crate) fn merge(&mut self, newer: Self) {
        self.volume = newer.volume.or(self.volume);
        self.muted = newer.muted.or(self.muted);
        self.output = newer.output.or(self.output);
    }

    pub(crate) fn changed_since(self, old: Self) -> Self {
        Self {
            volume: self.volume.filter(|_| self.volume != old.volume),
            muted: self.muted.filter(|_| self.muted != old.muted),
            output: self.output.filter(|_| self.output != old.output),
        }
    }

    pub(crate) fn events(self) -> impl Iterator<Item = Event> {
        let volume = self.volume.map(Event::Volume);
        let muted = self.muted.map(Event::Mute);
        let output = self.output.map(Event::Output);
        volume.into_iter().chain(muted).chain(output)
    }

    fn from_properties(properties: Vec<Property>) -> Result<Self> {
        let mut props = Self::default();

        for Property { key, value, .. } in properties {
            if key == SPA_PROP_channelVolumes {
                let Value::ValueArray(ValueArray::Float(floats)) = value else {
                    bail!("channelVolumes is not an array of floats");
                };
                props.volume = volume_percents(&floats).or(props.volume);
            } else if key == SPA_PROP_mute {
                let Value::Bool(muted) = value else {
                    bail!("mute is not a bool");
                };
                props.muted = Some(muted);
            }
        }

        Ok(props)
    }
}

impl TryFrom<&Pod> for SinkProps {
    type Error = anyhow::Error;

    fn try_from(param: &Pod) -> Result<Self> {
        Self::from_properties(parse_object(param)?)
    }
}

pub(crate) struct Route {
    pub(crate) device: i32,
    pub(crate) props: SinkProps,
}

impl TryFrom<&Pod> for Route {
    type Error = anyhow::Error;

    fn try_from(param: &Pod) -> Result<Self> {
        let mut device = None;
        let mut props = SinkProps::default();
        let mut output = OutputKind::Other;

        for Property { key, value, .. } in parse_object(param)? {
            if key == SPA_PARAM_ROUTE_device {
                let Value::Int(value) = value else {
                    bail!("route device is not an int");
                };
                device = Some(value);
            } else if key == SPA_PARAM_ROUTE_info {
                let Value::Struct(info) = value else {
                    bail!("route info is not a struct");
                };
                output = port_type(&info).map_or(OutputKind::Other, output_kind);
            } else if key == SPA_PARAM_ROUTE_props {
                let Value::Object(object) = value else {
                    bail!("route props is not an object");
                };
                props = SinkProps::from_properties(object.properties)?;
            }
        }

        let device = device.ok_or_else(|| anyhow!("route has no device"))?;
        props.output = Some(output);
        Ok(Self { device, props })
    }
}

fn port_type(info: &[Value]) -> Option<&str> {
    info.windows(2).find_map(|pair| match pair {
        [Value::String(key), Value::String(value)] if key == "port.type" => Some(value.as_str()),
        _ => None,
    })
}

pub(crate) fn output_kind(name: &str) -> OutputKind {
    if name.contains("headphone") || name.contains("headset") {
        OutputKind::Headphones
    } else if name.contains("speaker") {
        OutputKind::Speakers
    } else {
        OutputKind::Other
    }
}

fn parse_object(param: &Pod) -> Result<Vec<Property>> {
    let (_, value) = PodDeserializer::deserialize_any_from(param.as_bytes())
        .map_err(|err| anyhow!("Failed to parse param: {err:?}"))?;
    let Value::Object(object) = value else {
        bail!("param is not an object");
    };
    Ok(object.properties)
}

fn volume_percents(floats: &[f32]) -> Option<u8> {
    if floats.is_empty() {
        return None;
    }

    #[expect(clippy::cast_precision_loss)]
    let value = floats.iter().sum::<f32>() / floats.len() as f32;
    // convert to linear
    let value = value.cbrt();
    // convert to percents
    let value = (value * 100.0).round();

    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    (value.is_finite() && (0.0..=100.0).contains(&value)).then_some(value as u8)
}
