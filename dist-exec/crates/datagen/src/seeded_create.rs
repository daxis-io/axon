use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field};
use delta_kernel::{
    actions::deletion_vector::DeletionVectorDescriptor,
    committer::{CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata},
    engine::arrow_data::ArrowEngineData,
    schema::StructType,
    transaction::create_table::create_table,
    Engine, FileMeta, FilteredEngineData, KernelError, KernelResult, KernelResultIterator,
};
use delta_kernel_default_engine::{
    build_add_file_metadata, parquet::DataFileMetadata, DefaultEngineBuilder,
};
use object_store::{memory::InMemory, path::Path, DynObjectStore, ObjectStoreExt, PutMode};
use url::Url;
use uuid::Uuid;

use crate::{DataFile, Result};

pub(crate) fn commit(
    url: &Url,
    store: Arc<DynObjectStore>,
    schema: StructType,
    (table_id, commit_id): (Uuid, Uuid),
    files: &[DataFile],
    descriptors: Vec<Option<DeletionVectorDescriptor>>,
    log_budget: u64,
) -> Result<()> {
    let engine = DefaultEngineBuilder::new(store.clone()).build();
    let mut txn = create_table(
        url.as_str(),
        Arc::new(schema),
        "axon-dist-datagen",
        /* data_change */ true,
    )
    .with_table_properties([("delta.enableDeletionVectors", "true")])
    .with_deterministic_create_metadata(table_id, 0, commit_id, 0)
    .build_with_staged_deletion_vectors(
        &engine,
        Box::new(BudgetedCommitter { store, log_budget }),
    )?;
    let write_context = txn.write_state()?.write_context_builder().build()?;

    // All Parquet and shared DV objects have been finalized and published create-only.
    for (file, descriptor) in files.iter().zip(descriptors) {
        let metadata = FileMeta::new(url.join(&file.path)?, 0, file.parquet_bytes);
        let stats = StructArray::from(vec![
            (
                Arc::new(Field::new("numRecords", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![i64::try_from(file.rows)?])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("tightBounds", DataType::Boolean, true)),
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
            ),
        ]);
        let add = build_add_file_metadata(DataFileMetadata::new(metadata, stats), &write_context)?;
        if let Some(descriptor) = descriptor {
            let batch = RecordBatch::from(*ArrowEngineData::try_from_engine_data(add)?);
            txn.add_file_with_deletion_vector(&engine, batch, descriptor)?;
        } else {
            txn.add_files(add);
        }
    }
    let outcome = txn.commit(&engine)?;
    if !outcome.is_committed() {
        return Err(format!("seeded fact CREATE did not commit: {outcome:?}").into());
    }
    Ok(())
}

struct BudgetedCommitter {
    store: Arc<DynObjectStore>,
    log_budget: u64,
}

impl Committer for BudgetedCommitter {
    fn commit(
        &self,
        _: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        // Stage Kernel's serialized log privately so its exact size counts before publication.
        let version = metadata.version();
        let path = Path::from_url_path(metadata.published_commit_path()?.path())?;
        let staged = Arc::new(InMemory::new());
        let engine = DefaultEngineBuilder::new(staged.clone()).build();
        let outcome = FileSystemCommitter::new().commit(&engine, actions, metadata)?;
        let CommitResponse::Committed { file_meta } = &outcome else {
            return Ok(outcome);
        };
        if file_meta.size > self.log_budget {
            return Err(KernelError::generic(
                "file:// output would exceed the 1 GiB limit",
            ));
        }
        tokio::runtime::Handle::current().block_on(async {
            let bytes = staged.get(&path).await?.bytes().await?;
            match self
                .store
                .put_opts(&path, bytes.into(), PutMode::Create.into())
                .await
            {
                Ok(_) => Ok(outcome),
                Err(object_store::Error::AlreadyExists { .. }) => {
                    Ok(CommitResponse::Conflict { version })
                }
                Err(err) => Err(err.into()),
            }
        })
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, engine: &dyn Engine, metadata: PublishMetadata) -> KernelResult<()> {
        FileSystemCommitter::new().publish(engine, metadata)
    }
}
