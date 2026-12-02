use async_trait::async_trait;
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use mfd_object_writer::encode_jsonl_batch;

use mfd_runtime_sdk::plugins::DataSink;

pub struct DataSinkStdoutPlugin;

mfd_runtime_sdk::declare_sink_spec!(
    StdoutSinkSpec,
    DataSinkStdoutPlugin,
    mfd_runtime_sdk::plugins::cdc::sink_capabilities::STDOUT,
    mfd_runtime_sdk::plugins::AtLeastOnceMessageDelivery
);

impl DataSinkStdoutPlugin {
    pub async fn new(_buffer_name: String) -> Self {
        Self
    }
}

#[async_trait]
impl DataSink for DataSinkStdoutPlugin {
    async fn sync(
        &self,
        stream: SendableRecordBatchStream,
        _filename: String,
        cdc_ctx: Option<&mfd_runtime_sdk::plugins::cdc::SyncContext>,
    ) -> Result<(), std::io::Error> {
        let mut stream = match cdc_ctx {
            Some(ctx) => super::cdc_encode::augment_cdc_stream(stream, ctx),
            None => stream,
        };
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result.map_err(|e| std::io::Error::other(e.to_string()))?;
            let buf = encode_jsonl_batch(&batch)?;
            let output = String::from_utf8_lossy(&buf);
            print!("{}", output);
        }
        Ok(())
    }

    async fn sync_with_context(
        &self,
        stream: SendableRecordBatchStream,
        ctx: mfd_runtime_sdk::plugins::SinkWriteContext<'_>,
    ) -> Result<(), std::io::Error> {
        use mfd_runtime_sdk::plugins::AtLeastOnceMessageDelivery;
        ctx.validate_grouped::<AtLeastOnceMessageDelivery>()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Unsupported, e))?;
        self.sync(stream, ctx.filename, ctx.cdc_ctx).await
    }

    async fn sync_grouped(
        &self,
        mut reader: mfd_runtime_sdk::plugins::GroupedBatchReader,
        ctx: mfd_runtime_sdk::plugins::GroupedSinkWriteContext<'_>,
    ) -> Result<mfd_runtime_sdk::plugins::SinkWriteOutcome, std::io::Error> {
        let schema = reader.schema();
        while let Some(chunk) = reader.next_chunk().await? {
            let chunk_cdc = ctx.chunk_cdc_context(&chunk)?;
            let chunk_ctx = ctx.chunk_sink_write_context_with_cdc(
                chunk.chunk_index,
                chunk.chunk_index == 0 && chunk.final_chunk,
                chunk_cdc.as_ref(),
            );
            self.sync_with_context(chunk.into_stream(schema.clone()), chunk_ctx)
                .await?;
        }
        Ok(mfd_runtime_sdk::plugins::SinkWriteOutcome::Applied)
    }

    fn capability(&self) -> &'static mfd_runtime_sdk::plugins::cdc::SinkCapability {
        &mfd_runtime_sdk::plugins::cdc::sink_capabilities::STDOUT
    }
}
