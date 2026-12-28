use anyhow::{Context as _, Result, bail};
use pipewire::{
    context::ContextRc,
    core::{CoreRc, Listener as CoreListener, PW_ID_CORE},
    device::{Device, DeviceChangeMask, DeviceListener},
    loop_::Timeout,
    main_loop::MainLoopRc,
    metadata::{Metadata, MetadataListener},
    node::{Node, NodeInfoRef, NodeListener},
    properties::PropertiesBox,
    registry::{GlobalObject, Listener as RegistryListener, RegistryRc},
    spa::param::ParamType,
};
use pipewire_mon::Event;
use rustix::io::Errno;
use sink_props::{Route, SinkProps};
use std::{
    os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd},
    sync::mpsc::{Receiver, Sender, channel},
};
use store::{RouteKey, Store};

mod sink_props;
mod store;

macro_rules! try_or_log {
    ($e:expr, $msg:expr) => {
        match $e {
            Ok(()) => {}
            Err(err) => {
                log::error!("{}: {err:?}", $msg)
            }
        }
    };
}

enum Message {
    ObjectAdded(GlobalObject<PropertiesBox>),
    ObjectRemoved(u32),
    DefaultSinkChanged(String),
    SinkRouteChanged(u32, RouteKey),
    SinkPropsChanged(u32, Result<SinkProps>),
    DeviceParamsChanged(u32),
    RouteChanged(u32, Result<Route>),
    Disconnected,
}

pub(crate) struct Pipewire {
    fd: BorrowedFd<'static>,
    mainloop: MainLoopRc,
    _context: ContextRc,
    _core_listener: CoreListener,
    _core: CoreRc,
    registry: RegistryRc,
    _global_listener: RegistryListener,
    store: Store,
    tx: Sender<Message>,
    rx: Receiver<Message>,
}

impl Pipewire {
    pub(crate) fn connect() -> Result<Self> {
        let mainloop = MainLoopRc::new(None)?;
        // SAFETY:
        // mainloop is saved on `self` and the API only allows to borrow this `fd`, so it doesn't "leak"
        let fd = unsafe { BorrowedFd::borrow_raw(mainloop.loop_().fd().as_raw_fd()) };

        let context = ContextRc::new(&mainloop, None)?;
        let core = context.connect_rc(None)?;
        let registry = core.get_registry_rc()?;

        let store = Store::new();
        let (tx, rx) = channel();

        Ok(Self {
            fd,
            mainloop,
            _context: context,
            _core_listener: add_core_listener(&core, &tx),
            _core: core,
            _global_listener: add_global_listener(&registry, &tx),
            registry,
            store,
            tx,
            rx,
        })
    }

    pub(crate) fn drain(&self) -> Result<Vec<Event>> {
        while self.mainloop.loop_().iterate(Timeout::None) > 0 {}

        for message in self.rx.try_iter() {
            match message {
                Message::ObjectAdded(object) => try_or_log!(
                    self.on_object_added(&object),
                    "failed to track new global object"
                ),
                Message::ObjectRemoved(id) => self.store.remove(id),
                Message::DefaultSinkChanged(value) => try_or_log!(
                    self.on_default_sink_changed(&value),
                    "failed to process default sink change"
                ),
                Message::SinkRouteChanged(id, route) => self.store.update_sink_route(id, route),
                Message::SinkPropsChanged(id, props) => try_or_log!(
                    props.map(|props| self.store.update_sink_props(id, props)),
                    "failed to track sink property change"
                ),
                Message::DeviceParamsChanged(id) => self.store.request_routes(id),
                Message::RouteChanged(device_id, route) => try_or_log!(
                    route.map(|route| self.on_route_changed(device_id, &route)),
                    "failed to track route change"
                ),
                Message::Disconnected => bail!("lost connection to pipewire"),
            }
        }

        Ok(self.default_sink_events())
    }

    fn on_object_added(&self, object: &GlobalObject<PropertiesBox>) -> Result<()> {
        let Some(props) = &object.props else {
            return Ok(());
        };
        let id = object.id;

        if props.get("metadata.name") == Some("default") {
            let metadata: Metadata = self.registry.bind(object).context("not a Metadata")?;
            let listener = add_metadata_listener(&metadata, &self.tx);
            self.store.add_metadata(id, metadata);
            self.store.add_listener(id, Box::new(listener));
        }

        if props.get("media.class") == Some("Audio/Sink") {
            let node: Node = self.registry.bind(object).context("not a Node")?;
            let name = props.get("node.name").context("no node.name")?;
            log::info!("audio sink added {id} {name}");

            node.subscribe_params(&[ParamType::Props]);
            let listener = add_sink_listener(id, &node, &self.tx);
            self.store.add_sink(id, node, name);
            self.store.add_listener(id, Box::new(listener));
        }

        if props.get("media.class") == Some("Audio/Device") {
            let device: Device = self.registry.bind(object).context("not a Device")?;
            log::info!("audio device added {id}");

            let listener = add_device_listener(id, &device, &self.tx);
            self.store.add_device(id, device);
            self.store.add_listener(id, Box::new(listener));
        }

        Ok(())
    }

    fn on_default_sink_changed(&self, value: &str) -> Result<()> {
        let name = jzon::parse(value)?
            .get("name")
            .context("no name")?
            .as_str()
            .context("name is not a string")?
            .to_string();

        log::info!("default sink changed: {name}");
        self.store.update_default_sink(name);
        Ok(())
    }

    fn on_route_changed(&self, device_id: u32, route: &Route) {
        let key = RouteKey {
            device_id,
            route_device: route.device,
        };
        self.store.update_route_props(key, route.props);
    }

    fn default_sink_events(&self) -> Vec<Event> {
        let props = self.store.default_sink_props().unwrap_or_default();
        let volume = props.volume.map(Event::Volume);
        let muted = props.muted.map(Event::Mute);
        volume.into_iter().chain(muted).collect()
    }
}

impl Drop for Pipewire {
    fn drop(&mut self) {
        self.store.clear();
    }
}

impl AsFd for Pipewire {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd
    }
}

impl AsRawFd for Pipewire {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

fn add_core_listener(core: &CoreRc, tx: &Sender<Message>) -> CoreListener {
    let tx = tx.clone();
    core.add_listener_local()
        .error(move |id, _seq, res, message| {
            log::error!("pipewire error on object {id}: {message} ({res})");
            if id == PW_ID_CORE && res == -Errno::PIPE.raw_os_error() {
                let _ = tx.send(Message::Disconnected);
            }
        })
        .register()
}

fn add_global_listener(registry: &RegistryRc, tx: &Sender<Message>) -> RegistryListener {
    let added_tx = tx.clone();
    let removed_tx = tx.clone();
    registry
        .add_listener_local()
        .global(move |object| {
            let _ = added_tx.send(Message::ObjectAdded(object.to_owned()));
        })
        .global_remove(move |id| {
            let _ = removed_tx.send(Message::ObjectRemoved(id));
        })
        .register()
}

fn add_metadata_listener(metadata: &Metadata, tx: &Sender<Message>) -> MetadataListener {
    let tx = tx.clone();
    metadata
        .add_listener_local()
        .property(move |_subject, key, _type, value| {
            if key == Some("default.audio.sink")
                && let Some(value) = value
            {
                let _ = tx.send(Message::DefaultSinkChanged(value.to_string()));
            }
            0
        })
        .register()
}

fn add_sink_listener(id: u32, node: &Node, tx: &Sender<Message>) -> NodeListener {
    let info_tx = tx.clone();
    let param_tx = tx.clone();
    node.add_listener_local()
        .info(move |info| {
            if let Some(route) = sink_route(info) {
                let _ = info_tx.send(Message::SinkRouteChanged(id, route));
            }
        })
        .param(move |_, _, _, _, param| {
            if let Some(param) = param {
                let _ = param_tx.send(Message::SinkPropsChanged(id, param.try_into()));
            }
        })
        .register()
}

fn sink_route(info: &NodeInfoRef) -> Option<RouteKey> {
    let props = info.props()?;
    Some(RouteKey {
        device_id: props.get("device.id")?.parse().ok()?,
        route_device: props.get("card.profile.device")?.parse().ok()?,
    })
}

fn add_device_listener(id: u32, device: &Device, tx: &Sender<Message>) -> DeviceListener {
    let info_tx = tx.clone();
    let param_tx = tx.clone();
    device
        .add_listener_local()
        .info(move |info| {
            if info.change_mask().contains(DeviceChangeMask::PARAMS) {
                let _ = info_tx.send(Message::DeviceParamsChanged(id));
            }
        })
        .param(move |_, _, _, _, param| {
            if let Some(param) = param {
                let _ = param_tx.send(Message::RouteChanged(id, param.try_into()));
            }
        })
        .register()
}
