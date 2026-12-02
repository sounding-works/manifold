use mfd_plugin_data_source_revolut_business::*;
use mfd_runtime_sdk::append_source_runtime::run_append_data_source_main;
use mfd_runtime_sdk::plugins::DataSource;
use mfd_runtime_sdk::protocol::RuntimeSourceCapabilityDescriptor;

mfd_runtime_sdk::runtime_main!(async {
    if let Err(err) = run().await {
        eprintln!("mfd-plugin-data-source-revolut-business: {}", err);
        std::process::exit(1);
    }
});

async fn run() -> std::io::Result<()> {
    let capability = RuntimeSourceCapabilityDescriptor {
        name: "RevolutBusiness".to_string(),
        guarantee_tier: mfd_runtime_sdk::plugins::cdc::SourceGuaranteeTier::IncrementalOnly,
        checkpoint_style: mfd_runtime_sdk::plugins::cdc::SourceCheckpointStyle::CursorBased,
        bootstrap_style: mfd_runtime_sdk::plugins::cdc::SourceBootstrapStyle::FullScan,
        order_model: mfd_runtime_sdk::plugins::cdc::SourceOrderModel::UnsupportedForFinalState,
        supports_deletes: true,
        event_id_semantics: mfd_runtime_sdk::plugins::cdc::EventIdSemantics::None,
        declares_namespace_contracts: true,
    };
    run_append_data_source_main(
        "mfd-plugin-data-source-revolut-business",
        "RevolutBusiness",
        Some(capability),
        |start| {
            Box::pin(async move {
                start
                    .config
                    .0
                    .expect_plugin("RevolutBusiness")
                    .map_err(std::io::Error::other)?;
                let cfg: DataSourceRevolutBusinessPluginConfig =
                    start.config.0.decode().map_err(std::io::Error::other)?;
                let plugin = DataSourceRevolutBusinessPlugin::new(cfg)?;
                Ok(Box::new(plugin) as Box<dyn DataSource + Send>)
            })
        },
    )
    .await
}
