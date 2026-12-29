//! A TRON network of one's own on one machine: makes it and runs its nodes.
//! It starts and stops no services.
#[cfg(not(feature = "private-network"))]
fn main() {
    eprintln!("build with --features private-network");
    std::process::exit(2);
}
#[cfg(feature = "private-network")]
const USAGE: &str = "usage:
  private-node create DIRECTORY [--ports 19100] [--id NUMBER] [--parameters FILE]
      a new network: its accounts, the settings of three nodes, their block 0
  private-node start SETTINGS
      runs one node of it
  private-node init SETTINGS
      block 0 alone, for settings made by hand
  private-node describe PROFILE
      the id of block 0 of a profile";
#[cfg(feature = "private-network")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let settings = match args[..] {
        ["create", _, ref options @ ..] if options.len() % 2 == 0 => None,
        ["describe", _] => None,
        ["init" | "start", settings] => Some(settings),
        _ => {
            eprintln!("{USAGE}");
            std::process::exit(2);
        }
    };
    // `[limits]` must be applied before any thread exists, so the settings of
    // a node are read here once for that section alone.
    let limits = match settings.map(|path| tron_node::NodeConfig::from_file(std::path::Path::new(path))) {
        None => tron_node::config::LimitsConfig::default(),
        Some(Ok(config)) => config.limits,
        Some(Err(error)) => {
            let error: Box<dyn std::error::Error> = error.into();
            tron_node::critical_notifications::terminal_failure(&error);
            return Err(error);
        }
    };
    tron_node::runtime::apply_process_limits(&limits)?;
    let runtime = tron_node::runtime::build_tokio_runtime(&limits)?;
    let result = tron_node::runtime::run_to_exit(runtime, execute(&args));
    if let Err(error) = &result {
        tron_node::critical_notifications::terminal_failure(error);
    }
    result
}
#[cfg(feature = "private-network")]
async fn execute(args: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    use tron_node::private_network::{initialize, validate_config, Profile};
    let path = std::path::Path::new(args[1]);
    match args[0] {
        "create" => return create(path, &args[2..]),
        "describe" => {
            println!("{}", Profile::load(path)?.identity()?);
            return Ok(());
        }
        _ => {}
    }
    let config = tron_node::NodeConfig::from_file(path)?;
    validate_config(&config)?;
    if args[0] == "init" {
        println!("{}", initialize(&config)?);
        return Ok(());
    }
    use tracing_subscriber::{filter::LevelFilter, EnvFilter};
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::builder().with_default_directive(LevelFilter::INFO.into()).from_env_lossy())
        .init();
    let shutdown = tron_node::ShutdownSignal::new();
    let signal = shutdown.clone();
    tokio::spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM");
        tokio::select! { _=tokio::signal::ctrl_c()=>{}, _=term.recv()=>{} }
        signal.shutdown();
    });
    tron_node::run(config, shutdown).await?;
    Ok(())
}
#[cfg(feature = "private-network")]
fn create(root: &std::path::Path, args: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    use tron_node::private_network::create::{create, Options};
    let mut options = Options { root: root.into(), ports: 19_100, id: None, parameters: None };
    for pair in args.chunks(2) {
        match pair[0] {
            "--ports" => options.ports = pair[1].parse()?,
            "--id" => options.id = Some(pair[1].parse()?),
            "--parameters" => options.parameters = Some(pair[1].into()),
            other => return Err(format!("unknown option {other}").into()),
        }
    }
    let made = create(&options)?;
    println!("Network {} is made. Start its nodes, each on its own; the producer makes the blocks:\n", made.id);
    for node in &made.nodes {
        println!("  private-node start {}", node.settings.display());
        println!("      HTTP 127.0.0.1:{}, JSON-RPC {}, gRPC {}\n", node.http, node.json_rpc(), node.grpc());
    }
    println!("Accounts with TRX and their keys: {}", made.accounts.display());
    Ok(())
}
