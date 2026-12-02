use std::io;

use clap::Parser;
use mfd_plugin_data_sink_kafka::*;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct KafkaSinkRuntimePluginCli {}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = KafkaSinkRuntimePluginCli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        "Kafka",
        "Kafka",
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name("Kafka").map(Into::into),
        false,
        "mfd-plugin-data-sink-kafka",
        |install| async move {
            let config: DataSinkKafkaPluginConfig =
                install.config.0.decode().map_err(io::Error::other)?;
            Ok(DataSinkKafkaPlugin::new_with_config(
                buffer_name_for_runtime_binding(install.binding),
                config,
            )
            .await?)
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-kafka: {}", err);
        std::process::exit(1);
    }
});
