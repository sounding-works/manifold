use std::io;

use clap::Parser;
use mfd_plugin_data_sink_sftp::*;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct SftpSinkRuntimePluginCli {}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = SftpSinkRuntimePluginCli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        "Sftp",
        "Sftp",
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name("Sftp").map(Into::into),
        false,
        "mfd-plugin-data-sink-sftp",
        |install| async move {
            let config: DataSinkSftpPluginConfig =
                install.config.0.decode().map_err(io::Error::other)?;
            Ok(DataSinkSftpPlugin::new_with_config(
                buffer_name_for_runtime_binding(install.binding),
                config,
                install.context.output_layout,
            )
            .await)
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-sftp: {}", err);
        std::process::exit(1);
    }
});
