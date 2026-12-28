use super::sink_props::SinkProps;
use pipewire::{
    device::Device, metadata::Metadata, node::Node, proxy::Listener, spa::param::ParamType,
};
use std::collections::HashMap;

struct Sink {
    name: String,
    props: SinkProps,
    route: Option<RouteKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RouteKey {
    pub(crate) device_id: u32,
    pub(crate) route_device: i32,
}

#[derive(Default)]
pub(crate) struct Store {
    listeners: HashMap<u32, Vec<Box<dyn Listener>>>,
    metadata: HashMap<u32, Metadata>,
    nodes: HashMap<u32, Node>,
    devices: HashMap<u32, Device>,
    default_sink: Option<String>,
    sinks: HashMap<u32, Sink>,
    routes: HashMap<RouteKey, SinkProps>,
}

impl Store {
    pub(crate) fn add_metadata(&mut self, id: u32, metadata: Metadata) {
        self.metadata.insert(id, metadata);
    }

    pub(crate) fn add_sink(&mut self, id: u32, node: Node, name: impl Into<String>) {
        self.nodes.insert(id, node);
        self.sinks.insert(
            id,
            Sink {
                name: name.into(),
                props: SinkProps::default(),
                route: None,
            },
        );
    }

    pub(crate) fn add_device(&mut self, id: u32, device: Device) {
        self.devices.insert(id, device);
    }

    pub(crate) fn add_listener(&mut self, obj_id: u32, listener: Box<dyn Listener>) {
        self.listeners.entry(obj_id).or_default().push(listener);
    }

    pub(crate) fn update_default_sink(&mut self, name: String) {
        self.default_sink = Some(name);
    }

    pub(crate) fn remove(&mut self, obj_id: u32) {
        self.sinks.remove(&obj_id);
        self.listeners.remove(&obj_id);
        self.nodes.remove(&obj_id);
        self.devices.remove(&obj_id);
        self.routes.retain(|key, _| key.device_id != obj_id);
        self.metadata.remove(&obj_id);
    }

    pub(crate) fn update_sink_props(&mut self, id: u32, props: SinkProps) {
        if let Some(sink) = self.sinks.get_mut(&id) {
            sink.props.merge(props);
        }
    }

    pub(crate) fn update_sink_route(&mut self, id: u32, route: RouteKey) {
        if let Some(sink) = self.sinks.get_mut(&id) {
            sink.route = Some(route);
        }
    }

    pub(crate) fn request_routes(&self, device_id: u32) {
        if let Some(device) = self.devices.get(&device_id) {
            device.enum_params(0, Some(ParamType::Route), 0, u32::MAX);
        }
    }

    pub(crate) fn update_route_props(&mut self, key: RouteKey, props: SinkProps) {
        self.routes.entry(key).or_default().merge(props);
    }

    pub(crate) fn default_sink_props(&self) -> Option<SinkProps> {
        let default_sink_name = self.default_sink.as_deref()?;
        let sink = self
            .sinks
            .values()
            .find(|sink| sink.name == default_sink_name)?;

        let mut props = sink.props;
        if let Some(route_props) = sink.route.and_then(|key| self.routes.get(&key)) {
            props.merge(*route_props);
        }
        Some(props)
    }
}
