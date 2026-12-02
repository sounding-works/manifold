use mfd_plugin_data_source_socket::*;
use mfd_runtime_sdk::append_source_runtime::run_append_data_source_main;
use mfd_runtime_sdk::plugins::cdc;
use mfd_runtime_sdk::plugins::DataSource;

mfd_runtime_sdk::runtime_main!(async {
    if let Err(err) = run().await {
        eprintln!("mfd-plugin-data-source-socket: {}", err);
        std::process::exit(1);
    }
});

async fn run() -> std::io::Result<()> {
    run_append_data_source_main(
        "mfd-plugin-data-source-socket",
        "Socket",
        cdc::source_capabilities::by_name("Socket").map(Into::into),
        |start| {
            Box::pin(async move {
                start
                    .config
                    .0
                    .expect_plugin("Socket")
                    .map_err(std::io::Error::other)?;
                let cfg: DataSourceSocketPluginConfig =
                    start.config.0.decode().map_err(std::io::Error::other)?;
                let plugin = DataSourceSocketPlugin::with_runtime_config(cfg);
                Ok(Box::new(plugin) as Box<dyn DataSource + Send>)
            })
        },
    )
    .await
}
