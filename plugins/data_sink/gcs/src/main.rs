use std::io;

use clap::Parser;
use mfd_plugin_data_sink_gcs::*;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct GcsSinkRuntimePluginCli {}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = GcsSinkRuntimePluginCli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        "Gcs",
        "Gcs",
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name("Gcs").map(Into::into),
        false,
        "mfd-plugin-data-sink-gcs",
        |install| async move {
            let config: DataSinkGcsPluginConfig =
                install.config.0.decode().map_err(io::Error::other)?;
            DataSinkGcsPlugin::new_with_config(
                buffer_name_for_runtime_binding(install.binding),
                config,
                install.context.output_layout,
            )
            .await
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-gcs: {}", err);
        std::process::exit(1);
    }
});
