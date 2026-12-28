use anyhow::{Context as _, Result, bail};
use pipewire::{
    context::ContextRc,
    core::{CoreRc, Listener as CoreListener, PW_ID_CORE},
    device::{Device, DeviceChangeMask, DeviceListener},
    loop_::Timeout,
    main_loop::MainLoopRc,
    metadata::{Metadata, MetadataListener},
    node::{Node, NodeChangeMask, NodeInfoRef, NodeListener},
    properties::PropertiesBox,
    registry::{GlobalObject, Listener as RegistryListener, RegistryRc},
    spa::{param::ParamType, pod::Pod},
};
use pipewire_mon::OutputKind;
use rustix::io::Errno;
use sink_props::{Route, output_kind};
use std::{
    os::fd::{AsFd, BorrowedFd},
    sync::mpsc::{Receiver, Sender, channel},
};
use store::{RouteKey, Store};

mod sink_props;
pub(crate) use sink_props::SinkProps;
mod store;

enum Message {
    Update(Update),
    Disconnected,
}

enum Update {
    ObjectAdded(GlobalObject<PropertiesBox>),
    ObjectRemoved(u32),
    DefaultSinkChanged(String),
    SinkRouteChanged(u32, RouteKey),
    SinkPropsChanged(u32, SinkProps),
    DeviceParamsChanged(u32),
    RoutePropsChanged(RouteKey, SinkProps),
}

pub(crate) struct Pipewire {
    _global_listener: RegistryListener,
    _core_listener: CoreListener,
    store: Store,
    registry: RegistryRc,
    _core: CoreRc,
    _context: ContextRc,
    mainloop: MainLoopRc,
    tx: Sender<Message>,
    rx: Receiver<Message>,
}

impl Pipewire {
    pub(crate) fn connect() -> Result<Self> {
        let mainloop = MainLoopRc::new(None)?;
        let context = ContextRc::new(&mainloop, None)?;
        let core = context.connect_rc(None)?;
        let registry = core.get_registry_rc()?;

        let (tx, rx) = channel();

        Ok(Self {
            _global_listener: add_global_listener(&registry, &tx),
            _core_listener: add_core_listener(&core, &tx),
            store: Store::default(),
            registry,
            _core: core,
            _context: context,
            mainloop,
            tx,
            rx,
        })
    }

    pub(crate) fn drain(&mut self) -> Result<SinkProps> {
        while self.mainloop.loop_().iterate(Timeout::None) > 0 {}

        while let Ok(message) = self.rx.try_recv() {
            match message {
                Message::Update(update) => {
                    if let Err(err) = self.process(update) {
                        log::error!("failed to process update: {err:?}");
                    }
                }
                Message::Disconnected => bail!("lost connection to pipewire"),
            }
        }

        Ok(self.store.default_sink_props().unwrap_or_default())
    }

    fn process(&mut self, update: Update) -> Result<()> {
        match update {
            Update::ObjectAdded(object) => self.on_object_added(&object)?,
            Update::ObjectRemoved(id) => self.store.remove(id),
            Update::DefaultSinkChanged(name) => {
                log::info!("default sink changed: {name}");
                self.store.update_default_sink(name);
            }
            Update::SinkRouteChanged(id, route) => self.store.update_sink_route(id, route),
            Update::SinkPropsChanged(id, props) => self.store.update_sink_props(id, props),
            Update::DeviceParamsChanged(id) => self.store.request_routes(id),
            Update::RoutePropsChanged(key, props) => self.store.update_route_props(key, props),
        }
        Ok(())
    }

    fn on_object_added(&mut self, object: &GlobalObject<PropertiesBox>) -> Result<()> {
        let Some(props) = &object.props else {
            return Ok(());
        };
        let id = object.id;

        if props.get("metadata.name") == Some("default") {
            let metadata: Metadata = self.registry.bind(object).context("not a Metadata")?;
            let listener = add_metadata_listener(&metadata, &self.tx);
            self.store.add_object(id, listener, metadata);
        }

        if props.get("media.class") == Some("Audio/Sink") {
            let node: Node = self.registry.bind(object).context("not a Node")?;
            let name = props.get("node.name").context("no node.name")?;
            log::info!("audio sink added {id} {name}");

            node.subscribe_params(&[ParamType::Props]);
            let listener = add_sink_listener(id, &node, &self.tx);
            self.store.add_sink(id, name);
            self.store.add_object(id, listener, node);
        }

        if props.get("media.class") == Some("Audio/Device") {
            let device: Device = self.registry.bind(object).context("not a Device")?;
            log::info!("audio device added {id}");

            let listener = add_device_listener(id, &device, &self.tx);
            self.store.add_device(id, listener, device);
        }

        Ok(())
    }
}

impl AsFd for Pipewire {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.mainloop.loop_().fd()
    }
}

fn send(tx: &Sender<Message>, update: Result<Update>) {
    match update {
        Ok(update) => {
            let _ = tx.send(Message::Update(update));
        }
        Err(err) => log::error!("got malformed data from pipewire: {err:?}"),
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
            send(&added_tx, Ok(Update::ObjectAdded(object.to_owned())));
        })
        .global_remove(move |id| {
            send(&removed_tx, Ok(Update::ObjectRemoved(id)));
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
                send(&tx, sink_name(value).map(Update::DefaultSinkChanged));
            }
            0
        })
        .register()
}

fn sink_name(value: &str) -> Result<String> {
    let name = jzon::parse(value)?
        .get("name")
        .context("no name")?
        .as_str()
        .context("name is not a string")?
        .to_string();
    Ok(name)
}

fn add_sink_listener(id: u32, node: &Node, tx: &Sender<Message>) -> NodeListener {
    let info_tx = tx.clone();
    let param_tx = tx.clone();
    node.add_listener_local()
        .info(move |info| {
            if info.change_mask().contains(NodeChangeMask::PROPS) {
                let update = match sink_route(info) {
                    Some(route) => Update::SinkRouteChanged(id, route),
                    None => Update::SinkPropsChanged(id, sink_output(info)),
                };
                send(&info_tx, Ok(update));
            }
        })
        .param(move |_, _, _, _, param| {
            if let Some(param) = param {
                let props = SinkProps::try_from(param);
                let update = props.map(|props| Update::SinkPropsChanged(id, props));
                send(&param_tx, update);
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

fn sink_output(info: &NodeInfoRef) -> SinkProps {
    let output = info
        .props()
        .and_then(|props| props.get("device.icon-name"))
        .map(output_kind)
        .unwrap_or(OutputKind::Other);
    SinkProps {
        output: Some(output),
        ..SinkProps::default()
    }
}

fn add_device_listener(id: u32, device: &Device, tx: &Sender<Message>) -> DeviceListener {
    let info_tx = tx.clone();
    let param_tx = tx.clone();
    device
        .add_listener_local()
        .info(move |info| {
            if info.change_mask().contains(DeviceChangeMask::PARAMS) {
                send(&info_tx, Ok(Update::DeviceParamsChanged(id)));
            }
        })
        .param(move |_, _, _, _, param| {
            if let Some(param) = param {
                send(&param_tx, route_props(id, param));
            }
        })
        .register()
}

fn route_props(device_id: u32, param: &Pod) -> Result<Update> {
    let route = Route::try_from(param)?;
    let key = RouteKey {
        device_id,
        route_device: route.device,
    };
    Ok(Update::RoutePropsChanged(key, route.props))
}
