use std::io;

use clap::Parser;
use mfd_plugin_data_sink_synapse::*;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct Cli {}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = Cli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        "Synapse",
        "Synapse",
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name("Synapse").map(Into::into),
        false,
        "mfd-plugin-data-sink-synapse",
        |install| async move {
            let cfg: DataSinkSynapsePluginConfig =
                install.config.0.decode().map_err(io::Error::other)?;
            Ok(DataSinkSynapsePlugin::new_with_config(
                buffer_name_for_runtime_binding(install.binding),
                cfg,
            )
            .await)
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-synapse: {}", err);
        std::process::exit(1);
    }
});
