use anyhow::{Context as _, Result, bail};
use pending_events::PendingEvents;
use pipewire::{
    context::ContextRc,
    core::{CoreRc, Listener as CoreListener, PW_ID_CORE},
    device::{Device, DeviceChangeMask},
    loop_::Timeout,
    main_loop::MainLoopRc,
    metadata::Metadata,
    node::{Node, NodeInfoRef},
    registry::{GlobalObject, Listener as RegistryListener, RegistryRc},
    spa::{param::ParamType, pod::Pod, utils::dict::DictRef},
};
use pipewire_mon::Event;
use rustix::io::Errno;
use sink_props::{Route, SinkProps};
use std::{
    cell::Cell,
    os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd},
    rc::Rc,
};
use store::{RouteKey, Store};

mod pending_events;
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

pub(crate) struct Pipewire {
    fd: BorrowedFd<'static>,
    mainloop: MainLoopRc,
    _context: ContextRc,
    _core_listener: CoreListener,
    _core: CoreRc,
    _registry: RegistryRc,
    _global_listener: RegistryListener,
    store: Store,
    events: PendingEvents,
    disconnected: Rc<Cell<bool>>,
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
        let events = PendingEvents::new();
        let disconnected = Rc::new(Cell::new(false));

        Ok(Self {
            fd,
            mainloop,
            _context: context,
            _core_listener: add_core_listener(&core, &disconnected),
            _core: core,
            _registry: registry.clone(),
            _global_listener: add_global_listener(&registry, &store, &events),
            store,
            events,
            disconnected,
        })
    }

    pub(crate) fn drain(&self) -> Result<Vec<Event>> {
        while self.mainloop.loop_().iterate(Timeout::None) > 0 {}
        if self.disconnected.get() {
            bail!("lost connection to pipewire");
        }
        Ok(self.events.take())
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

fn add_core_listener(core: &CoreRc, disconnected: &Rc<Cell<bool>>) -> CoreListener {
    core.add_listener_local()
        .error({
            let disconnected = disconnected.clone();
            move |id, _seq, res, message| {
                log::error!("pipewire error on object {id}: {message} ({res})");
                if id == PW_ID_CORE && res == -Errno::PIPE.raw_os_error() {
                    disconnected.set(true);
                }
            }
        })
        .register()
}

fn add_global_listener(
    registry: &RegistryRc,
    store: &Store,
    events: &PendingEvents,
) -> pipewire::registry::Listener {
    registry
        .add_listener_local()
        .global({
            let registry = registry.clone();
            let store = store.clone();
            let events = events.clone();
            move |object| {
                try_or_log!(
                    on_global_object_added(object, &registry, &store, &events),
                    "failed to track new global object"
                );
            }
        })
        .global_remove({
            let store = store.clone();
            move |id| on_global_object_removed(id, &store)
        })
        .register()
}

fn on_global_object_added(
    object: &GlobalObject<&DictRef>,
    registry: &RegistryRc,
    store: &Store,
    events: &PendingEvents,
) -> Result<()> {
    let Some(props) = object.props else {
        return Ok(());
    };

    if props.get("metadata.name") == Some("default") {
        let metadata: Metadata = registry.bind(object).context("not a Metadata")?;
        on_metadata_object_added(object.id, metadata, store, events);
    }

    if props.get("media.class") == Some("Audio/Sink") {
        let node: Node = registry.bind(object).context("not a Node")?;
        let name = props.get("node.name").context("no node.name")?;
        on_audio_sink_added(object.id, node, name, store, events);
    }

    if props.get("media.class") == Some("Audio/Device") {
        let device: Device = registry.bind(object).context("not a Device")?;
        on_audio_device_added(object.id, device, store, events);
    }

    Ok(())
}

fn on_metadata_object_added(id: u32, metadata: Metadata, store: &Store, events: &PendingEvents) {
    let listener = metadata
        .add_listener_local()
        .property({
            let store = store.clone();
            let events = events.clone();
            move |_subject, key, _type, value| {
                if let Some((key, value)) = key.zip(value) {
                    try_or_log!(
                        on_metadata_prop_changed(key, value, &store, &events),
                        "failed to process metadata prop change"
                    );
                }
                0
            }
        })
        .register();

    store.add_metadata(id, metadata);
    store.add_listener(id, Box::new(listener));
}

fn on_metadata_prop_changed(
    key: &str,
    value: &str,
    store: &Store,
    events: &PendingEvents,
) -> Result<()> {
    if key == "default.audio.sink" {
        let name = jzon::parse(value)?
            .get("name")
            .context("no name")?
            .as_str()
            .context("name is not a string")?
            .to_string();

        log::info!("default sink changed: {name}");
        store.update_default_sink(name);

        push_default_sink_props(store, events);
    }

    Ok(())
}

fn on_audio_sink_added(id: u32, node: Node, name: &str, store: &Store, events: &PendingEvents) {
    log::info!("audio sink added {id} {name}");

    node.subscribe_params(&[ParamType::Props]);
    let listener = node
        .add_listener_local()
        .info({
            let store = store.clone();
            let events = events.clone();
            move |info| on_audio_sink_info(id, info, &store, &events)
        })
        .param({
            let store = store.clone();
            let events = events.clone();
            move |_, _, _, _, param| {
                if let Some(param) = param {
                    try_or_log!(
                        on_audio_sink_prop_changed(id, param, &store, &events),
                        "failed to track sink property change"
                    );
                }
            }
        })
        .register();

    store.add_sink(id, node, name);
    store.add_listener(id, Box::new(listener));
}

fn on_audio_sink_info(id: u32, info: &NodeInfoRef, store: &Store, events: &PendingEvents) {
    let Some(props) = info.props() else {
        return;
    };
    let device_id = props.get("device.id").and_then(|id| id.parse().ok());
    let route_device = props
        .get("card.profile.device")
        .and_then(|device| device.parse().ok());

    if let Some((device_id, route_device)) = device_id.zip(route_device) {
        store.update_sink_route(
            id,
            RouteKey {
                device_id,
                route_device,
            },
        );
        push_default_sink_props(store, events);
    }
}

fn on_audio_sink_prop_changed(
    id: u32,
    param: &Pod,
    store: &Store,
    events: &PendingEvents,
) -> Result<()> {
    store.update_sink_props(id, SinkProps::try_from(param)?);
    push_default_sink_props(store, events);
    Ok(())
}

fn on_audio_device_added(id: u32, device: Device, store: &Store, events: &PendingEvents) {
    log::info!("audio device added {id}");

    let listener = device
        .add_listener_local()
        .info({
            let store = store.clone();
            move |info| {
                if info.change_mask().contains(DeviceChangeMask::PARAMS) {
                    store.request_routes(id);
                }
            }
        })
        .param({
            let store = store.clone();
            let events = events.clone();
            move |_, _, _, _, param| {
                if let Some(param) = param {
                    try_or_log!(
                        on_route_changed(id, param, &store, &events),
                        "failed to track route change"
                    );
                }
            }
        })
        .register();

    store.add_device(id, device);
    store.add_listener(id, Box::new(listener));
}

fn on_route_changed(
    device_id: u32,
    param: &Pod,
    store: &Store,
    events: &PendingEvents,
) -> Result<()> {
    let route = Route::try_from(param)?;
    let key = RouteKey {
        device_id,
        route_device: route.device,
    };
    store.update_route_props(key, route.props);
    push_default_sink_props(store, events);
    Ok(())
}

fn push_default_sink_props(store: &Store, events: &PendingEvents) {
    let Some(props) = store.default_sink_props() else {
        return;
    };
    if let Some(volume) = props.volume {
        events.push(Event::Volume(volume));
    }
    if let Some(muted) = props.muted {
        events.push(Event::Mute(muted));
    }
}

fn on_global_object_removed(id: u32, store: &Store) {
    store.remove(id);
}
