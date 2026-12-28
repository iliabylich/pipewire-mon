use anyhow::{Context as _, Result};
use pipewire_mon::Event;
use std::{
    io::{ErrorKind, Read as _},
    os::unix::net::UnixStream,
};

const USAGE: &str = "
Usage: cli /path/to/socket
";
fn print_usage_and_exit() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(1);
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().unwrap_or_else(|| {
        eprintln!("no path given");
        print_usage_and_exit()
    });
    if let Some(arg) = args.next() {
        eprintln!("Unknown argument {arg:?}");
        print_usage_and_exit();
    }

    let mut stream = UnixStream::connect(path).context("connect() failed")?;

    loop {
        let mut buf = [0; Event::SERIALIZED_LENGTH];
        match stream.read_exact(&mut buf) {
            Ok(()) => println!("{:?}", Event::deserialize(buf)),
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                eprintln!("server closed the connection");
                return Ok(());
            }
            Err(err) => return Err(err).context("read() failed"),
        }
    }
}
