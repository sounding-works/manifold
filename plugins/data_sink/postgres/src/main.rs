use std::io;

use clap::Parser;
use datafusion::execution::SendableRecordBatchStream;
use mfd_plugin_data_sink_postgres::{DataSinkPostgresPlugin, DataSinkPostgresPluginConfig};
use mfd_runtime_sdk::plugins::cdc::SyncContext;
use mfd_runtime_sdk::plugins::DataSink;
use mfd_runtime_sdk::sink_runtime_entry::{
    buffer_name_for_runtime_binding, run_runtime_data_sink_plugin,
};

#[derive(Debug, Parser)]
struct PostgresSinkRuntimePluginCli {}

struct PostgresSinkRuntimePlugin {
    inner: DataSinkPostgresPlugin,
}

mfd_runtime_sdk::declare_sink_spec!(
    PostgresSinkSpec,
    PostgresSinkRuntimePlugin,
    mfd_runtime_sdk::plugins::cdc::sink_capabilities::POSTGRES,
    mfd_runtime_sdk::plugins::FinalStateIdempotentApply,
    mfd_runtime_sdk::plugins::AlterSupport::Warehouse(
        mfd_runtime_sdk::plugins::alter_ddl::WarehouseDialect::Postgres
    )
);

#[async_trait::async_trait]
impl DataSink for PostgresSinkRuntimePlugin {
    async fn sync(
        &self,
        stream: SendableRecordBatchStream,
        filename: String,
        cdc_ctx: Option<&SyncContext>,
    ) -> Result<(), io::Error> {
        self.inner.sync(stream, filename, cdc_ctx).await
    }

    async fn sync_grouped(
        &self,
        mut reader: mfd_runtime_sdk::plugins::GroupedBatchReader,
        ctx: mfd_runtime_sdk::plugins::GroupedSinkWriteContext<'_>,
    ) -> Result<mfd_runtime_sdk::plugins::SinkWriteOutcome, io::Error> {
        let schema = reader.schema();
        while let Some(chunk) = reader.next_chunk().await? {
            let chunk_cdc = ctx.chunk_cdc_context(&chunk)?;
            let chunk_ctx = ctx.chunk_sink_write_context_with_cdc(
                chunk.chunk_index,
                chunk.chunk_index == 0 && chunk.final_chunk,
                chunk_cdc.as_ref(),
            );
            self.sync(
                chunk.into_stream(schema.clone()),
                chunk_ctx.filename,
                chunk_ctx.cdc_ctx,
            )
            .await?;
        }
        Ok(mfd_runtime_sdk::plugins::SinkWriteOutcome::Applied)
    }

    fn capability(&self) -> &'static mfd_runtime_sdk::plugins::cdc::SinkCapability {
        &mfd_runtime_sdk::plugins::cdc::sink_capabilities::POSTGRES
    }

    fn installed_dest_schema(
        &self,
    ) -> Option<&tokio::sync::RwLock<mfd_runtime_sdk::plugins::alter_ddl::InstalledDestSchema>>
    {
        Some(self.inner.installed_dest_schema())
    }

    fn alter_support(&self) -> mfd_runtime_sdk::plugins::AlterSupport {
        mfd_runtime_sdk::plugins::AlterSupport::Warehouse(
            mfd_runtime_sdk::plugins::alter_ddl::WarehouseDialect::Postgres,
        )
    }

    async fn apply_alter(
        &self,
        namespace: &str,
        metadata: &mfd_runtime_sdk::discover::OutputMetadata,
        alter: &mfd_runtime_sdk::discover::schema_alter::CommittedAlter,
    ) -> Result<(), io::Error> {
        self.inner.apply_alter(namespace, metadata, alter).await
    }
}

mfd_runtime_sdk::runtime_main!(async {
    let _cli = PostgresSinkRuntimePluginCli::parse();
    if let Err(err) = run_runtime_data_sink_plugin(
        "Postgres",
        "Postgres",
        mfd_runtime_sdk::plugins::cdc::sink_capabilities::by_name("Postgres").map(Into::into),
        true,
        "mfd-plugin-data-sink-postgres",
        |install| async move {
            let config: DataSinkPostgresPluginConfig =
                install.config.0.decode().map_err(io::Error::other)?;
            Ok(PostgresSinkRuntimePlugin {
                inner: DataSinkPostgresPlugin::new_with_config(
                    buffer_name_for_runtime_binding(install.binding),
                    config,
                )
                .await,
            })
        },
    )
    .await
    {
        eprintln!("mfd-plugin-data-sink-postgres: {}", err);
        std::process::exit(1);
    }
});
