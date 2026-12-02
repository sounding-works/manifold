use clap::Parser;
use mfd_plugin_data_sink_stdout::*;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct StdoutSinkRuntimePluginCli {}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = StdoutSinkRuntimePluginCli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        "Stdout",
        "Stdout",
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name("Stdout").map(Into::into),
        false,
        "mfd-plugin-data-sink-stdout",
        |install| async move {
            Ok(DataSinkStdoutPlugin::new(buffer_name_for_runtime_binding(install.binding)).await)
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-stdout: {}", err);
        std::process::exit(1);
    }
});
