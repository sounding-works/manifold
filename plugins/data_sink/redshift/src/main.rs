use std::io;

use clap::Parser;
use mfd_plugin_data_sink_redshift::*;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct Cli {}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = Cli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        "Redshift",
        "Redshift",
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name("Redshift").map(Into::into),
        true,
        "mfd-plugin-data-sink-redshift",
        |install| async move {
            let cfg: DataSinkRedshiftPluginConfig =
                install.config.0.decode().map_err(io::Error::other)?;
            Ok(DataSinkRedshiftPlugin::new_with_config(
                buffer_name_for_runtime_binding(install.binding),
                cfg,
                install.context.output_layout.order_fields,
            )
            .await)
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-redshift: {}", err);
        std::process::exit(1);
    }
});
