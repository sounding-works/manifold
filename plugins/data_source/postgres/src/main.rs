use mfd_plugin_data_source_postgres::*;
use mfd_runtime_sdk::append_source_runtime::run_append_data_source_main;
use mfd_runtime_sdk::plugins::cdc;
use mfd_runtime_sdk::plugins::DataSource;

mfd_runtime_sdk::runtime_main!(async {
    if let Err(err) = run().await {
        eprintln!("mfd-plugin-data-source-postgres: {}", err);
        std::process::exit(1);
    }
});

async fn run() -> std::io::Result<()> {
    run_append_data_source_main(
        "mfd-plugin-data-source-postgres",
        "Postgres",
        cdc::source_capabilities::by_name("Postgres").map(Into::into),
        |start| {
            Box::pin(async move {
                start
                    .config
                    .0
                    .expect_plugin("Postgres")
                    .map_err(std::io::Error::other)?;
                let cfg: DataSourcePostgresPluginConfig =
                    start.config.0.decode().map_err(std::io::Error::other)?;
                let plugin = DataSourcePostgresPlugin::with_runtime_config(cfg);
                Ok(Box::new(plugin) as Box<dyn DataSource + Send>)
            })
        },
    )
    .await
}
