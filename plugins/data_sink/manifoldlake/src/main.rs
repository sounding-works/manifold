use std::io;

use clap::Parser;
use mfd_plugin_data_sink_manifoldlake::*;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct ManifoldLakeSinkRuntimePluginCli {}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = ManifoldLakeSinkRuntimePluginCli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        ManifoldLakeConfig::PLUGIN_NAME,
        ManifoldLakeConfig::PLUGIN_NAME,
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name(ManifoldLakeConfig::PLUGIN_NAME)
            .map(Into::into),
        true,
        "mfd-plugin-data-sink-manifoldlake",
        |install| async move {
            let cfg: ManifoldLakeConfig = install.config.0.decode().map_err(io::Error::other)?;
            open_writer(
                &cfg,
                install.context,
                install.binding,
                buffer_name_for_runtime_binding(install.binding),
            )
            .await
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-manifoldlake: {}", err);
        std::process::exit(1);
    }
});
