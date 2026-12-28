use super::sink_props::SinkProps;
use pipewire::{
    device::Device, metadata::Metadata, node::Node, proxy::Listener, spa::param::ParamType,
};
use std::{cell::RefCell, collections::HashMap, rc::Rc};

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

struct InnerStore {
    metadata: HashMap<u32, Metadata>,
    nodes: HashMap<u32, Node>,
    devices: HashMap<u32, Device>,
    listeners: HashMap<u32, Vec<Box<dyn Listener>>>,
    default_sink: Option<String>,
    sinks: HashMap<u32, Sink>,
    routes: HashMap<RouteKey, SinkProps>,
}

impl InnerStore {
    fn new() -> Self {
        Self {
            metadata: HashMap::new(),
            nodes: HashMap::new(),
            devices: HashMap::new(),
            listeners: HashMap::new(),
            default_sink: None,
            sinks: HashMap::new(),
            routes: HashMap::new(),
        }
    }

    fn add_metadata(&mut self, id: u32, metadata: Metadata) {
        self.metadata.insert(id, metadata);
    }

    fn add_sink(&mut self, id: u32, node: Node, name: impl Into<String>) {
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

    fn add_device(&mut self, id: u32, device: Device) {
        self.devices.insert(id, device);
    }

    fn add_listener(&mut self, obj_id: u32, listener: Box<dyn Listener>) {
        self.listeners.entry(obj_id).or_default().push(listener);
    }

    fn update_default_sink(&mut self, name: String) {
        self.default_sink = Some(name);
    }

    fn remove(&mut self, obj_id: u32) {
        self.sinks.remove(&obj_id);
        self.listeners.remove(&obj_id);
        self.nodes.remove(&obj_id);
        self.devices.remove(&obj_id);
        self.routes.retain(|key, _| key.device_id != obj_id);
        self.metadata.remove(&obj_id);
    }

    fn update_sink_props(&mut self, id: u32, props: SinkProps) {
        if let Some(sink) = self.sinks.get_mut(&id) {
            sink.props.merge(props);
        }
    }

    fn update_sink_route(&mut self, id: u32, route: RouteKey) {
        if let Some(sink) = self.sinks.get_mut(&id) {
            sink.route = Some(route);
        }
    }

    fn request_routes(&self, device_id: u32) {
        if let Some(device) = self.devices.get(&device_id) {
            device.enum_params(0, Some(ParamType::Route), 0, u32::MAX);
        }
    }

    fn update_route_props(&mut self, key: RouteKey, props: SinkProps) {
        self.routes.entry(key).or_default().merge(props);
    }

    fn default_sink_props(&self) -> Option<SinkProps> {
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

#[derive(Clone)]
pub(crate) struct Store(Rc<RefCell<InnerStore>>);

impl Store {
    pub(crate) fn new() -> Self {
        Self(Rc::new(RefCell::new(InnerStore::new())))
    }

    pub(crate) fn clear(&self) {
        let mut inner = self.0.replace(InnerStore::new());
        inner.listeners.clear();
    }

    pub(crate) fn add_metadata(&self, id: u32, metadata: Metadata) {
        self.0.borrow_mut().add_metadata(id, metadata);
    }
    pub(crate) fn add_sink(&self, id: u32, node: Node, name: impl Into<String>) {
        self.0.borrow_mut().add_sink(id, node, name);
    }
    pub(crate) fn add_device(&self, id: u32, device: Device) {
        self.0.borrow_mut().add_device(id, device);
    }
    pub(crate) fn add_listener(&self, obj_id: u32, listener: Box<dyn Listener>) {
        self.0.borrow_mut().add_listener(obj_id, listener);
    }
    pub(crate) fn update_default_sink(&self, name: String) {
        self.0.borrow_mut().update_default_sink(name);
    }
    pub(crate) fn remove(&self, obj_id: u32) {
        self.0.borrow_mut().remove(obj_id);
    }
    pub(crate) fn update_sink_props(&self, id: u32, props: SinkProps) {
        self.0.borrow_mut().update_sink_props(id, props);
    }
    pub(crate) fn update_sink_route(&self, id: u32, route: RouteKey) {
        self.0.borrow_mut().update_sink_route(id, route);
    }
    pub(crate) fn request_routes(&self, device_id: u32) {
        self.0.borrow().request_routes(device_id);
    }
    pub(crate) fn update_route_props(&self, key: RouteKey, props: SinkProps) {
        self.0.borrow_mut().update_route_props(key, props);
    }
    pub(crate) fn default_sink_props(&self) -> Option<SinkProps> {
        self.0.borrow().default_sink_props()
    }
}
