// Copyright (c) Solace Corporation
//
// Contributors outside Solace:
//   Enwei Jiao
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashMap,
    env::{var, vars},
    fmt,
    marker::PhantomData,
    sync::{Arc, Mutex},
};

use crate::{
    AsArrow as _, Error, Registry, Result,
    lake::{LakeHouse, LakeHouseType},
};
use arrow::{compute::cast, record_batch::RecordBatch};
use async_trait::async_trait;
use iceberg::arrow::{
    RecordBatchPartitionSplitter, arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema,
};
use iceberg::memory::MemoryCatalogBuilder;
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCommit, TableCreation, TableIdent,
    io::{
        S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
        S3_SESSION_TOKEN,
    },
    spec::{DataFileFormat, Schema, TableMetadataBuilder, Transform, UnboundPartitionSpec},
    table::Table,
    transaction::{ApplyTransactionAction, Transaction},
    writer::{
        IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::DataFileWriterBuilder,
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
        partitioning::{PartitioningWriter as _, fanout_writer::FanoutWriter},
    },
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use nisshi_sans_io::{
    describe_configs_response::DescribeConfigsResult, record::inflated::Batch, topic_config,
};
use parquet::{
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use sha2::{Digest as _, Sha256};
use tracing::{debug, error, warn};
use url::Url;
use uuid::Uuid;

use super::{House, catalog_retry::RetryingCatalog};

fn env_mapping(k: &str) -> Option<&str> {
    match k {
        "AWS_ACCESS_KEY_ID" => Some(S3_ACCESS_KEY_ID),
        "AWS_SECRET_ACCESS_KEY" => Some(S3_SECRET_ACCESS_KEY),
        "AWS_SESSION_TOKEN" => Some(S3_SESSION_TOKEN),
        "AWS_DEFAULT_REGION" => Some(S3_REGION),
        "AWS_ENDPOINT" => Some(S3_ENDPOINT),
        _ => None,
    }
}

/// Parses an env var the same way `object_store`'s own `ConfigValue<bool>`
/// does, so `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` means the same thing here as
/// it does for nisshi's own S3 clients.
fn env_var_is_truthy(name: &str) -> bool {
    vars().find(|(k, _)| k == name).is_some_and(|(_, v)| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes" | "y"
        )
    })
}

pub fn env_s3_props() -> impl Iterator<Item = (String, String)> {
    vars().filter_map(|(k, v)| env_mapping(k.as_str()).map(|k| (k.to_owned(), v)))
}

/// `Environment` reads `ICEBERG_CATALOG_TOKEN` for callers that do not set a token.
/// `Explicit` is the caller-supplied value and takes precedence, including when empty.
#[derive(Clone, Default)]
enum CatalogTokenSource {
    #[default]
    Environment,
    Explicit(Option<String>),
}

impl fmt::Debug for CatalogTokenSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Environment => f.write_str("Environment"),
            Self::Explicit(None) => f.write_str("Explicit(None)"),
            Self::Explicit(Some(_)) => f.write_str("Explicit(Some([redacted]))"),
        }
    }
}

fn resolve_catalog_token(source: &CatalogTokenSource, environment: Option<&str>) -> Option<String> {
    let token = match source {
        CatalogTokenSource::Environment => environment,
        CatalogTokenSource::Explicit(token) => token.as_deref(),
    };
    token.filter(|token| !token.is_empty()).map(str::to_owned)
}

impl CatalogTokenSource {
    fn resolve(&self) -> Option<String> {
        let environment = match self {
            Self::Environment => var("ICEBERG_CATALOG_TOKEN").ok(),
            Self::Explicit(_) => None,
        };
        resolve_catalog_token(self, environment.as_deref())
    }
}

#[derive(Clone, Debug, Default)]
pub struct Builder<C = PhantomData<Url>, L = PhantomData<Url>, R = PhantomData<Registry>> {
    location: L,
    catalog: C,
    schema_registry: R,
    namespace: Option<String>,
    warehouse: Option<String>,
    catalog_token: CatalogTokenSource,
    flat_columns: bool,
    key_batch_identity: bool,
}

impl<C, L, R> Builder<C, L, R> {
    pub fn location(self, location: Url) -> Builder<C, Url, R> {
        Builder {
            location,
            catalog: self.catalog,
            schema_registry: self.schema_registry,
            namespace: self.namespace,
            warehouse: self.warehouse,
            catalog_token: self.catalog_token,
            flat_columns: self.flat_columns,
            key_batch_identity: self.key_batch_identity,
        }
    }

    pub fn catalog(self, catalog: Url) -> Builder<Url, L, R> {
        Builder {
            location: self.location,
            catalog,
            schema_registry: self.schema_registry,
            namespace: self.namespace,
            warehouse: self.warehouse,
            catalog_token: self.catalog_token,
            flat_columns: self.flat_columns,
            key_batch_identity: self.key_batch_identity,
        }
    }

    pub fn schema_registry(self, schema_registry: Registry) -> Builder<C, L, Registry> {
        Builder {
            catalog: self.catalog,
            location: self.location,
            schema_registry,
            namespace: self.namespace,
            warehouse: self.warehouse,
            catalog_token: self.catalog_token,
            flat_columns: self.flat_columns,
            key_batch_identity: self.key_batch_identity,
        }
    }

    pub fn namespace(self, namespace: Option<String>) -> Self {
        Self { namespace, ..self }
    }

    pub fn warehouse(self, warehouse: Option<String>) -> Self {
        Self { warehouse, ..self }
    }

    /// Write the fields of each record's value as top-level columns, instead of
    /// the nested `value` column. Only schemas that are JSON Schemas are supported.
    /// Recognise a batch that is already in the table by its topic, partition, keys and values,
    /// when every record has a key, instead of by the producer that sent it. A producer that
    /// restarts, or that sends a batch again as a new request, sends it with another producer
    /// id and other sequence numbers, timestamps and offsets, but with the same keys and values.
    /// Only for keys that are unique to a send: without them two batches that carry the same
    /// values would be one.
    pub fn key_batch_identity(self, key_batch_identity: bool) -> Self {
        Self {
            key_batch_identity,
            ..self
        }
    }

    pub fn flat_columns(self, flat_columns: bool) -> Self {
        Self {
            flat_columns,
            ..self
        }
    }

    pub fn catalog_token(self, catalog_token: Option<String>) -> Self {
        Self {
            catalog_token: CatalogTokenSource::Explicit(catalog_token),
            ..self
        }
    }

    #[cfg(test)]
    fn resolved_catalog_token_for(&self, environment: Option<&str>) -> Option<String> {
        resolve_catalog_token(&self.catalog_token, environment)
    }
}

impl Builder<Url, Url, Registry> {
    pub async fn build(self) -> Result<House> {
        Iceberg::new(self).await.map(House::Iceberg)
    }
}

#[derive(Clone, Debug)]
pub struct Iceberg {
    catalog: Arc<dyn Catalog>,
    namespace: String,
    tables: Arc<Mutex<HashMap<String, Table>>>,
    schema_registry: Registry,
    flat_columns: bool,
    key_batch_identity: bool,
}

impl Iceberg {
    async fn new(value: Builder<Url, Url, Registry>) -> Result<Self> {
        let catalog = iceberg_catalog(
            &value.catalog,
            value.warehouse.clone(),
            value.catalog_token.resolve(),
        )
        .await?;
        Ok(Self {
            catalog,
            namespace: value.namespace.unwrap_or(String::from("nisshi")),
            tables: Arc::new(Mutex::new(HashMap::new())),
            schema_registry: value.schema_registry,
            flat_columns: value.flat_columns,
            key_batch_identity: value.key_batch_identity,
        })
    }
}

/// Iceberg REST catalog property carrying a bearer token. The `iceberg-catalog-rest`
/// crate reads this property and adds `Authorization: Bearer <token>` to catalog
/// requests. It is separate from the S3 access key pair.
const REST_CATALOG_PROP_TOKEN: &str = "token";

fn rest_catalog_props(
    uri: String,
    warehouse: Option<String>,
    token: Option<String>,
) -> HashMap<String, String> {
    let mut props: HashMap<String, String> = env_s3_props().collect();
    _ = props.insert(REST_CATALOG_PROP_URI.to_string(), uri);
    if let Some(warehouse) = warehouse {
        _ = props.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), warehouse);
    }
    if let Some(token) = token.filter(|token| !token.is_empty()) {
        _ = props.insert(REST_CATALOG_PROP_TOKEN.to_string(), token);
    }
    props
}

/// Builds the [`Catalog`] for `catalog`'s scheme (`http(s)` -> REST,
/// `memory` -> in-process). `pub` so integration tests can build the same
/// catalog nisshi itself uses (storage factory, path-style pin and all)
/// instead of re-deriving their own `RestCatalogBuilder` call and risking
/// drift between the two.
pub async fn iceberg_catalog(
    catalog: &Url,
    warehouse: Option<String>,
    token: Option<String>,
) -> Result<Arc<dyn Catalog>> {
    debug!(catalog = %crate::redact_url(catalog), ?warehouse);

    match (catalog.scheme(), catalog.path()) {
        ("http" | "https", "/") | ("http" | "https", _) => {
            let uri = if catalog.path() == "/" {
                format!(
                    "{}://{}:{}",
                    catalog.scheme(),
                    catalog.host_str().unwrap_or("localhost"),
                    catalog.port().unwrap_or(80)
                )
            } else {
                catalog.to_string()
            };

            let mut props = rest_catalog_props(uri, warehouse, token);
            // iceberg-storage-opendal defaults to virtual-host-style S3
            // addressing. The storage built into iceberg 0.8 used
            // path-style, so keep path-style as the default rather than
            // change addressing as a side effect of this upgrade. This is
            // a client prop, and iceberg-catalog-rest 0.10 applies client
            // props last in both create_table and load_table, so it wins
            // over catalog server and per-table config, not the other way
            // around. An endpoint that only accepts virtual-host addressing
            // (S3 Express directory buckets, access points, some
            // S3-compatible stores) needs a way to opt out, so honour the
            // same env var nisshi's own object_store S3 clients already
            // read via `from_env()`.
            if !env_var_is_truthy("AWS_VIRTUAL_HOSTED_STYLE_REQUEST") {
                _ = props
                    .entry(S3_PATH_STYLE_ACCESS.to_string())
                    .or_insert_with(|| "true".to_string());
            }

            // iceberg 0.10 no longer bundles storage backends into the
            // catalog; it needs an explicit factory. Resolve by URL scheme
            // (s3, file, memory) the way iceberg 0.8's FileIO::from_path
            // did, rather than hardcoding S3 and breaking file:// and
            // other non-S3 warehouse locations.
            let catalog = RestCatalogBuilder::default()
                .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
                .load("rest", props)
                .await
                .map_err(|e| Error::Iceberg(Box::new(e)))?;

            Ok(Arc::new(RetryingCatalog::new(Arc::new(catalog))) as Arc<dyn Catalog>)
        }

        ("memory", _) => {
            let catalog = MemoryCatalogBuilder::default()
                .load("memory", HashMap::new())
                .await
                .map_err(|e| Error::Iceberg(Box::new(e)))?;
            Ok(Arc::new(catalog) as Arc<dyn Catalog>)
        }

        (_otherwise, _) => Err(Error::UnsupportedIcebergCatalogUrl(crate::redact_url(
            catalog,
        ))),
    }
}

impl Iceberg {
    async fn create_namespace(&self) -> Result<NamespaceIdent> {
        let namespace_ident = NamespaceIdent::new(self.namespace.clone());
        debug!(%namespace_ident);

        if !self
            .catalog
            .namespace_exists(&namespace_ident)
            .await
            .inspect(|namespace| debug!(?namespace))
            .inspect_err(|err| debug!(?err))?
        {
            match self
                .catalog
                .create_namespace(&namespace_ident, HashMap::new())
                .await
            {
                Ok(namespace) => debug!(?namespace),

                Err(err) => {
                    // The create error is logged before the check below, because a failed
                    // check returns its own error instead.
                    debug!(?err);

                    // Produces to different partitions store concurrently, so the first
                    // produces each try to create the namespace. A produce that loses that race
                    // uses the namespace that the winner created, instead of failing.
                    if !self.catalog.namespace_exists(&namespace_ident).await? {
                        return Err(err.into());
                    }
                }
            }
        }

        Ok(namespace_ident)
    }

    /// Loads the table `name`, or creates it. A table that is created has the partitioning in
    /// `partition_spec`, the value of the topic's `nisshi.lake.partition`; a table that exists
    /// keeps the partitioning it has, whatever the value.
    async fn load_or_create_table(
        &self,
        name: &str,
        schema: Schema,
        partition_spec: Option<&str>,
    ) -> Result<Table> {
        if let Some(table) = self.tables.lock().map(|guard| guard.get(name).cloned())? {
            return Ok(table);
        }

        let namespace_ident = self.create_namespace().await?;
        let table_ident = TableIdent::new(namespace_ident.clone(), name.into());

        let table = if self.catalog.table_exists(&table_ident).await? {
            let table = self
                .catalog
                .load_table(&table_ident)
                .await
                .inspect_err(|err| debug!(?err))?;

            if table.metadata().current_schema().as_ref() != &schema {
                debug!(current = ?table.metadata(), ?schema);

                _ = TableMetadataBuilder::new_from_metadata(
                    table.metadata().to_owned(),
                    table
                        .metadata_location()
                        .map(|location| location.to_owned()),
                )
                .add_schema(schema.clone())?
                .set_current_schema(-1)?
                .build()
                .inspect(|update| {
                    debug!(?update.metadata);
                    debug!(?update.changes);
                    debug!(?update.expired_metadata_logs);
                })?;
            }

            table
        } else {
            let creation = TableCreation::builder()
                .name(name.into())
                .schema(schema.clone());

            let creation = match partition_spec {
                Some(value) => creation
                    .partition_spec(partition_spec_from(value, &schema)?)
                    .build(),
                None => creation.build(),
            };

            match self.catalog.create_table(&namespace_ident, creation).await {
                Ok(table) => {
                    debug!(?table);
                    table
                }

                Err(err) => {
                    // The create error is logged before the check below, because a failed
                    // check returns its own error instead.
                    debug!(?err);

                    // Produces to different partitions of a topic store concurrently, so the
                    // first produces to a new topic each try to create its table. A produce that
                    // loses that race loads the table that the winner created, instead of
                    // failing.
                    if !self.catalog.table_exists(&table_ident).await? {
                        return Err(err.into());
                    }

                    self.catalog
                        .load_table(&table_ident)
                        .await
                        .inspect_err(|err| debug!(?err))?
                }
            }
        };

        _ = self
            .tables
            .lock()
            .map(|mut guard| guard.insert(name.to_owned(), table.clone()))?;

        Ok(table)
    }
}

/// The partitioning that the value of a topic's `nisshi.lake.partition` asks for: terms
/// `day(<column>)` and `identity(<column>)` separated by commas, over top-level columns of
/// `schema`. A day term partitions by the UTC day of a date or timestamp column.
fn partition_spec_from(value: &str, schema: &Schema) -> Result<UnboundPartitionSpec> {
    let invalid = |detail: String| {
        Error::from(iceberg::Error::new(
            iceberg::ErrorKind::DataInvalid,
            format!("{}: {detail}", topic_config::LAKE_PARTITION),
        ))
    };

    let mut spec = UnboundPartitionSpec::builder();

    for term in value.split(',').map(str::trim) {
        let (transform, column) = term
            .strip_suffix(')')
            .and_then(|term| term.split_once('('))
            .map(|(transform, column)| (transform.trim(), column.trim()))
            .ok_or_else(|| {
                invalid(format!(
                    "`{term}` is not day(<column>) or identity(<column>)"
                ))
            })?;

        let (transform, name) = match transform {
            "day" => (Transform::Day, format!("{column}_day")),
            "identity" => (Transform::Identity, column.to_owned()),
            other => return Err(invalid(format!("unknown transform `{other}` in `{term}`"))),
        };

        let source = schema
            .as_struct()
            .field_by_name(column)
            .ok_or_else(|| invalid(format!("the table has no top-level column `{column}`")))?;

        spec = spec
            .add_partition_field(source.id, name, transform)
            .map_err(|err| invalid(err.to_string()))?;
    }

    let spec = spec.build();

    // Binding checks that each transform applies to the type of its column.
    _ = spec
        .clone()
        .bind(schema.clone())
        .map_err(|err| invalid(err.to_string()))?;

    Ok(spec)
}

/// Numbers the fields of `record_batch` as a catalog numbers the fields of the table it
/// creates from them. The writer finds each column of the table by its field id.
fn with_catalog_field_ids(record_batch: RecordBatch) -> Result<RecordBatch> {
    let schema = Arc::new(
        arrow_schema_to_schema_auto_assign_ids(record_batch.schema().as_ref())
            .and_then(|schema| schema_to_arrow_schema(&schema))?,
    );

    // The data type of a nested column carries the ids of its fields, so the columns are
    // cast to the numbered types. This changes only the ids.
    let columns = record_batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| cast(column, field.data_type()))
        .collect::<Result<Vec<_>, _>>()?;

    RecordBatch::try_new(schema, columns).map_err(Into::into)
}

/// Snapshot summary property that identifies the Kafka batch a snapshot appended. It is how a
/// store that fails after the catalog applied the commit finds that the batch is already in
/// the table.
///
/// A producer that sends a batch again after a failure sends the same batch with the same
/// producer, epoch and first sequence, but a client encodes it again, with new timestamps, and
/// the broker may place it at another offset. So the id of a batch from an idempotent
/// producer is its partition, producer, epoch, first sequence and a digest of its keys and
/// values, and has neither a timestamp nor an offset. A batch without a producer id has no
/// identity that survives a resend, and two such batches can carry the same keys and values,
/// so its id is the offset of its first record and a digest of everything in it.
const BATCH_ID_PROPERTY: &str = "nisshi.batch-id";

fn batch_id(partition: i32, offset: i64, batch: &Batch) -> String {
    fn update_optional(digest: &mut Sha256, bytes: Option<&[u8]>) {
        match bytes {
            Some(bytes) => {
                digest.update([1]);
                digest.update((bytes.len() as u64).to_be_bytes());
                digest.update(bytes);
            }
            None => digest.update([0]),
        }
    }

    let idempotent = batch.producer_id >= 0 && batch.base_sequence >= 0;

    let mut digest = Sha256::new();
    digest.update(batch.producer_id.to_be_bytes());
    digest.update(batch.producer_epoch.to_be_bytes());
    digest.update(batch.base_sequence.to_be_bytes());
    if !idempotent {
        digest.update(batch.base_timestamp.to_be_bytes());
    }
    digest.update((batch.records.len() as u64).to_be_bytes());

    for record in &batch.records {
        if !idempotent {
            digest.update(record.timestamp_delta.to_be_bytes());
            digest.update(record.offset_delta.to_be_bytes());
        }
        update_optional(&mut digest, record.key.as_deref());
        update_optional(&mut digest, record.value.as_deref());
    }

    if idempotent {
        format!(
            "{partition}:i{}.{}.{}:{:x}",
            batch.producer_id,
            batch.producer_epoch,
            batch.base_sequence,
            digest.finalize()
        )
    } else {
        format!("{partition}:{offset}:{:x}", digest.finalize())
    }
}

fn has_batch(table: &Table, batch_id: &str) -> bool {
    table.metadata().snapshots().any(|snapshot| {
        snapshot
            .summary()
            .additional_properties
            .get(BATCH_ID_PROPERTY)
            .is_some_and(|id| id == batch_id)
    })
}

/// A catalog that refuses to load a table that holds a batch already.
///
/// The library retries a commit that the catalog answers with a conflict: it loads the table
/// again, through the catalog it was given, and applies the append again. If the catalog had
/// applied the first attempt, the retry would add the batch a second time. This catalog sees the
/// batch in the table that the retry loads and fails instead, with an error that the library
/// does not retry; [`Iceberg::settle_failed_commit`] then finds the batch in the table and the
/// store succeeds. Every other call goes to the catalog unchanged.
#[derive(Debug)]
struct RefuseStoredBatch {
    catalog: Arc<dyn Catalog>,
    batch_id: String,
}

#[async_trait]
impl Catalog for RefuseStoredBatch {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.catalog.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.catalog.create_namespace(namespace, properties).await
    }

    async fn get_namespace(
        &self,
        namespace: &NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.catalog.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.catalog.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.catalog.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.catalog.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.catalog.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.catalog.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        let loaded = self.catalog.load_table(table).await?;

        if has_batch(&loaded, &self.batch_id) {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::PreconditionFailed,
                "the batch is already in the table",
            ));
        }

        Ok(loaded)
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.catalog.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.catalog.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.catalog.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.catalog.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.catalog.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.catalog.update_table(commit).await
    }
}

impl Iceberg {
    /// Caches `table`, unless the cache already holds a later version of it. Stores to
    /// different partitions of a topic commit to the same table concurrently, and their
    /// results can arrive out of order.
    fn remember_table(&self, table: Table) -> Result<()> {
        let mut tables = self.tables.lock()?;
        let name = table.identifier().name().to_owned();

        if tables.get(&name).is_none_or(|cached| {
            cached.metadata().last_sequence_number() <= table.metadata().last_sequence_number()
        }) {
            _ = tables.insert(name, table);
        }

        Ok(())
    }

    /// Settles a commit that failed with `commit_error`. The catalog may have applied the
    /// commit before the failure was reported, for example when the response was lost, so
    /// the failure is only an error when the table does not hold the batch.
    async fn settle_failed_commit(
        &self,
        table: &Table,
        batch_id: &str,
        commit_error: iceberg::Error,
    ) -> Result<()> {
        // The cached table cannot be trusted after a commit of unknown outcome. The next
        // store loads the table again.
        _ = self.tables.lock()?.remove(table.identifier().name());

        match self.catalog.load_table(table.identifier()).await {
            Ok(current) if has_batch(&current, batch_id) => {
                warn!(%commit_error, batch_id, "the catalog had applied a commit that failed");
                self.remember_table(current)
            }

            Ok(_) => Err(commit_error.into()),

            Err(load_error) => {
                error!(%load_error, "unable to check the table after a failed commit");
                Err(commit_error.into())
            }
        }
    }
}

#[async_trait]
impl LakeHouse for Iceberg {
    async fn store(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        inflated: &Batch,
        config: DescribeConfigsResult,
    ) -> Result<()> {
        let record_batch = if self.flat_columns {
            self.schema_registry
                .as_flat_arrow(topic, partition, inflated, LakeHouseType::Iceberg)
                .await
                .and_then(with_catalog_field_ids)?
        } else {
            self.schema_registry
                .as_arrow(topic, partition, inflated, LakeHouseType::Iceberg)
                .await?
        };

        debug!(num_rows = record_batch.num_rows());

        debug!(schema = ?record_batch.schema());

        let schema = Schema::try_from(record_batch.schema().as_ref())
            .inspect(|schema| {
                for field in schema.as_struct().fields() {
                    debug!(?field);
                }
            })
            .inspect_err(|err| debug!(?err))?;

        let partition_spec = config.configs.as_ref().and_then(|configs| {
            topic_config::lookup(
                configs
                    .iter()
                    .filter_map(|config| Some((config.name.as_str(), config.value.as_deref()?))),
                topic_config::LAKE_PARTITION,
            )
        });

        let table = self
            .load_or_create_table(topic, schema.clone(), partition_spec)
            .await
            .inspect(|table| {
                for field in table.metadata().current_schema().as_struct().fields() {
                    debug!(?field);
                }
            })
            .inspect_err(|err| debug!(?err))?;

        // A produce that is stored again after its broker transaction failed finds its batch
        // in the table: the catalog commit is not undone by that failure.
        let batch_id = self
            .key_batch_identity
            .then(|| inflated.key_identity(topic, partition))
            .flatten()
            .map_or_else(
                || batch_id(partition, offset, inflated),
                |identity| format!("{partition}:k{identity}"),
            );
        if has_batch(&table, &batch_id) {
            debug!(batch_id, "batch already in the table");
            return Ok(());
        }

        // Every attempt writes its own files, so an attempt never reuses or overwrites the
        // file of a commit that the catalog may have applied.
        let commit_uuid = Uuid::now_v7();
        debug!(%commit_uuid);

        // The library's default is no compression, and its writer takes none from the table's
        // `write.parquet.compression-codec`. Level 1 is the cheapest level of zstd; data
        // files are most of the bytes that the broker sends to the object store.
        let parquet_writer_builder = ParquetWriterBuilder::new(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
                .build(),
            table.metadata().current_schema().clone(),
        );

        let rolling_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
            parquet_writer_builder,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())?,
            DefaultFileNameGenerator::new(
                topic.to_owned(),
                Some(format!("{partition:0>10}-{offset:0>20}-{commit_uuid}")),
                DataFileFormat::Parquet,
            ),
        );

        let data_file_writer_builder = DataFileWriterBuilder::new(rolling_writer_builder);

        // The partitioning is the table's, set when it was created: a file is written for each
        // partition that the batch has rows of, and all of them are appended by one commit.
        let partition_spec = table.metadata().default_partition_spec();

        let data_files = if partition_spec.is_unpartitioned() {
            let mut data_file_writer = data_file_writer_builder
                .build(None)
                .await
                .inspect_err(|err| error!(?err))?;

            data_file_writer
                .write(record_batch)
                .await
                .inspect_err(|err| debug!(?err))?;

            data_file_writer
                .close()
                .await
                .inspect_err(|err| debug!(?err))?
        } else {
            let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(
                table.metadata().current_schema().clone(),
                partition_spec.clone(),
            )?;

            let mut fanout = FanoutWriter::new(data_file_writer_builder);

            for (partition_key, record_batch) in splitter.split(&record_batch)? {
                fanout
                    .write(partition_key, record_batch)
                    .await
                    .inspect_err(|err| debug!(?err))?;
            }

            fanout.close().await.inspect_err(|err| debug!(?err))?
        };

        debug!(data_files = data_files.len());

        let tx = Transaction::new(&table);

        // The library's check that no new file is referenced already opens every manifest of the
        // table, so each commit costs a read per earlier commit. A new file name is unique, and
        // `RefuseStoredBatch` stops a repeat of the batch.
        let append = tx
            .fast_append()
            .with_check_duplicate(false)
            .set_commit_uuid(commit_uuid)
            .set_snapshot_properties(HashMap::from([(
                BATCH_ID_PROPERTY.to_owned(),
                batch_id.clone(),
            )]))
            .add_data_files(data_files);

        let tx = append.apply(tx).inspect_err(|err| debug!(?err))?;

        let catalog = RefuseStoredBatch {
            catalog: Arc::clone(&self.catalog),
            batch_id: batch_id.clone(),
        };

        match tx.commit(&catalog).await {
            Ok(committed) => self.remember_table(committed),

            Err(commit_error) => {
                debug!(?commit_error);
                self.settle_failed_commit(&table, &batch_id, commit_error)
                    .await
            }
        }
    }

    async fn maintain(&self) -> Result<()> {
        Ok(())
    }

    async fn lake_type(&self) -> Result<LakeHouseType> {
        Ok(LakeHouseType::Iceberg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::AsArray as _,
        compute::concat_batches,
        datatypes::{Float64Type, Int64Type, TimestampMicrosecondType},
    };
    use bytes::Bytes;
    use dotenv::dotenv;
    use futures::TryStreamExt as _;
    use iceberg::spec::{NestedField, PrimitiveType, Type};
    use iceberg::{
        ErrorKind, Namespace, TableCommit,
        memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog},
    };
    use nisshi_sans_io::{
        describe_configs_response::DescribeConfigsResourceResult, record::Record,
    };
    use object_store::{
        ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path as ObjectPath,
    };
    use rand::{distr::Alphanumeric, prelude::*, rng};
    use serde_json::{Value, json};
    use std::{
        assert_matches,
        env::var,
        fs::File,
        marker::PhantomData,
        str::FromStr as _,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::Duration,
    };
    use tracing::subscriber::DefaultGuard;
    use tracing_subscriber::EnvFilter;

    pub(crate) fn alphanumeric_string(length: usize) -> String {
        rng()
            .sample_iter(&Alphanumeric)
            .take(length)
            .map(char::from)
            .collect()
    }

    fn init_tracing() -> Result<DefaultGuard> {
        Ok(tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_level(true)
                .with_line_number(true)
                .with_thread_names(false)
                .with_env_filter(
                    EnvFilter::from_default_env()
                        .add_directive(format!("{}=debug", env!("CARGO_CRATE_NAME")).parse()?),
                )
                .with_writer(
                    thread::current()
                        .name()
                        .ok_or(Error::Message(String::from("unnamed thread")))
                        .and_then(|name| {
                            File::create(format!("../logs/{}/{name}.log", env!("CARGO_PKG_NAME"),))
                                .map_err(Into::into)
                        })
                        .map(Arc::new)?,
                )
                .finish(),
        ))
    }

    impl Iceberg {
        /// Removes the lake's namespace and purges each of its tables, so that
        /// a test leaves no namespace in the catalog.
        async fn drop_namespace(&self) -> Result<()> {
            let namespace = NamespaceIdent::new(self.namespace.clone());
            for table in self.catalog.list_tables(&namespace).await? {
                self.catalog.purge_table(&table).await?;
            }
            self.catalog
                .drop_namespace(&namespace)
                .await
                .map_err(Into::into)
        }
    }

    #[tokio::test]
    async fn create_namespace() -> Result<()> {
        _ = dotenv().ok();
        let _guard = init_tracing()?;

        let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
        let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
        let warehouse = var("ICEBERG_WAREHOUSE").ok();
        let namespace = alphanumeric_string(5);
        debug!(catalog_uri, location_uri, ?warehouse, namespace);

        let schema_registry = Registry::from_str("memory://")?;

        let lake = Iceberg::new(
            Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                .location(Url::parse(location_uri)?)
                .catalog(Url::parse(catalog_uri)?)
                .warehouse(warehouse.clone())
                .schema_registry(schema_registry)
                .namespace(Some(namespace.clone())),
        )
        .await?;

        let ident = lake.create_namespace().await?;
        lake.drop_namespace().await?;
        assert_eq!(namespace, ident.to_url_string());

        Ok(())
    }

    #[tokio::test]
    async fn create_duplicate_namespace() -> Result<()> {
        _ = dotenv().ok();
        let _guard = init_tracing()?;

        let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
        let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
        let warehouse = var("ICEBERG_WAREHOUSE").ok();
        let namespace = alphanumeric_string(5);
        debug!(catalog_uri, location_uri, ?warehouse, namespace);

        let schema_registry = Registry::from_str("memory://")?;

        {
            let lake = Iceberg::new(
                Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                    .location(Url::parse(location_uri)?)
                    .catalog(Url::parse(catalog_uri)?)
                    .warehouse(warehouse.clone())
                    .schema_registry(schema_registry.clone())
                    .namespace(Some(namespace.clone())),
            )
            .await?;

            let ident = lake.create_namespace().await?;
            assert_eq!(namespace, ident.to_url_string());
        }

        {
            let lake = Iceberg::new(
                Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                    .location(Url::parse(location_uri)?)
                    .catalog(Url::parse(catalog_uri)?)
                    .warehouse(warehouse)
                    .schema_registry(schema_registry)
                    .namespace(Some(namespace.clone())),
            )
            .await?;

            let ident = lake.create_namespace().await?;
            lake.drop_namespace().await?;
            assert_eq!(namespace, ident.to_url_string());
        }

        Ok(())
    }

    #[tokio::test]
    async fn create_table() -> Result<()> {
        _ = dotenv().ok();
        let _guard = init_tracing()?;

        let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
        let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
        let warehouse = var("ICEBERG_WAREHOUSE").ok();
        let namespace = alphanumeric_string(5);

        debug!(catalog_uri, location_uri, ?warehouse, namespace);

        let schema_registry = Registry::from_str("memory://")?;

        let lake_house = Iceberg::new(
            Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                .location(Url::parse(location_uri)?)
                .catalog(Url::parse(catalog_uri)?)
                .namespace(Some(namespace.clone()))
                .schema_registry(schema_registry)
                .warehouse(warehouse.clone()),
        )
        .await?;

        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean)).into(),
            ])
            .with_schema_id(1)
            .with_identifier_field_ids(vec![2])
            .build()?;

        let table_name = alphanumeric_string(5);

        let table = lake_house
            .load_or_create_table(&table_name, schema, None)
            .await?;
        lake_house.drop_namespace().await?;
        assert_eq!(table_name, table.identifier().name());
        assert_eq!(namespace, table.identifier().namespace().to_url_string());

        Ok(())
    }

    #[tokio::test]
    async fn create_duplicate_table() -> Result<()> {
        _ = dotenv().ok();
        let _guard = init_tracing()?;

        let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
        let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
        let warehouse = var("ICEBERG_WAREHOUSE").ok();
        let namespace = alphanumeric_string(5);
        let table_name = alphanumeric_string(5);

        debug!(catalog_uri, location_uri, ?warehouse, namespace, table_name);

        let schema_registry = Registry::from_str("memory://")?;

        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean)).into(),
            ])
            .with_schema_id(1)
            .with_identifier_field_ids(vec![2])
            .build()?;

        {
            let lake_house = Iceberg::new(
                Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                    .location(Url::parse(location_uri)?)
                    .catalog(Url::parse(catalog_uri)?)
                    .warehouse(warehouse.clone())
                    .schema_registry(schema_registry.clone())
                    .namespace(Some(namespace.clone())),
            )
            .await?;

            let table = lake_house
                .load_or_create_table(&table_name, schema.clone(), None)
                .await?;
            assert_eq!(table_name, table.identifier().name());
            assert_eq!(namespace, table.identifier().namespace().to_url_string());
        }

        {
            let lake_house = Iceberg::new(
                Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                    .location(Url::parse(location_uri)?)
                    .catalog(Url::parse(catalog_uri)?)
                    .namespace(Some(namespace.clone()))
                    .schema_registry(schema_registry)
                    .warehouse(warehouse),
            )
            .await?;

            let table = lake_house
                .load_or_create_table(&table_name, schema, None)
                .await?;
            lake_house.drop_namespace().await?;
            assert_eq!(table_name, table.identifier().name());
            assert_eq!(namespace, table.identifier().namespace().to_url_string());
        }

        Ok(())
    }

    #[test]
    fn url_parse() -> Result<()> {
        let uri = Url::parse("http://localhost:8181")?;
        assert_eq!("http://localhost:8181/", uri.as_str());
        assert_eq!("http", uri.scheme());
        assert!(uri.has_host());
        assert_eq!(Some("localhost"), uri.host_str());
        assert_eq!(Some(8181), uri.port());
        assert_eq!("/", uri.path());

        let uri = Url::parse("http://localhost:8181/catalog")?;
        assert_eq!("http://localhost:8181/catalog", uri.as_str());
        assert_eq!("http", uri.scheme());
        assert!(uri.has_host());
        assert_eq!(Some("localhost"), uri.host_str());
        assert_eq!(Some(8181), uri.port());
        assert_eq!("/catalog", uri.path());

        Ok(())
    }

    /// A catalog whose existence checks answer `false` for a set number of calls, and then ask
    /// its memory catalog. A missed check acts as a check that runs just before another produce
    /// creates the namespace or the table, so a test can lose a create race on demand.
    #[derive(Debug)]
    struct CatalogWithMissedChecks {
        memory: MemoryCatalog,
        namespace_checks_to_miss: AtomicUsize,
        table_checks_to_miss: AtomicUsize,
        updates_to_fail_before_commit: AtomicUsize,
        updates_to_fail_after_commit: AtomicUsize,
        failures_are_retryable: bool,
        failure_message: &'static str,
    }

    impl CatalogWithMissedChecks {
        async fn new(namespace_checks_to_miss: usize, table_checks_to_miss: usize) -> Result<Self> {
            let memory = MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        String::from("memory://warehouse"),
                    )]),
                )
                .await?;

            Ok(Self {
                memory,
                namespace_checks_to_miss: AtomicUsize::new(namespace_checks_to_miss),
                table_checks_to_miss: AtomicUsize::new(table_checks_to_miss),
                updates_to_fail_before_commit: AtomicUsize::new(0),
                updates_to_fail_after_commit: AtomicUsize::new(0),
                failures_are_retryable: false,
                failure_message: "connection lost",
            })
        }

        /// Fails the next table updates as a lost connection does: with `after_commit` the
        /// catalog has applied the update when the failure is reported, otherwise it has not.
        /// The failed updates fail as the REST client fails when the connection is lost.
        fn failing_as_the_rest_client_does(mut self) -> Self {
            self.failure_message = "Failed to execute http request";
            self
        }

        fn with_failing_updates(
            mut self,
            count: usize,
            after_commit: bool,
            retryable: bool,
        ) -> Self {
            let counter = if after_commit {
                &self.updates_to_fail_after_commit
            } else {
                &self.updates_to_fail_before_commit
            };
            counter.store(count, Ordering::SeqCst);
            self.failures_are_retryable = retryable;
            self
        }
    }

    /// Returns whether the next check misses, and counts it against `checks_to_miss`.
    fn check_misses(checks_to_miss: &AtomicUsize) -> bool {
        checks_to_miss
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
                count.checked_sub(1)
            })
            .is_ok()
    }

    #[async_trait]
    impl Catalog for CatalogWithMissedChecks {
        async fn list_namespaces(
            &self,
            parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            self.memory.list_namespaces(parent).await
        }

        async fn create_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<Namespace> {
            self.memory.create_namespace(namespace, properties).await
        }

        async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
            self.memory.get_namespace(namespace).await
        }

        async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            if check_misses(&self.namespace_checks_to_miss) {
                Ok(false)
            } else {
                self.memory.namespace_exists(namespace).await
            }
        }

        async fn update_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.memory.update_namespace(namespace, properties).await
        }

        async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
            self.memory.drop_namespace(namespace).await
        }

        async fn list_tables(
            &self,
            namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            self.memory.list_tables(namespace).await
        }

        async fn create_table(
            &self,
            namespace: &NamespaceIdent,
            creation: TableCreation,
        ) -> iceberg::Result<Table> {
            self.memory.create_table(namespace, creation).await
        }

        async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
            self.memory.load_table(table).await
        }

        async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.memory.drop_table(table).await
        }

        async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.memory.purge_table(table).await
        }

        async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
            if check_misses(&self.table_checks_to_miss) {
                Ok(false)
            } else {
                self.memory.table_exists(table).await
            }
        }

        async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
            self.memory.rename_table(src, dest).await
        }

        async fn register_table(
            &self,
            table: &TableIdent,
            metadata_location: String,
        ) -> iceberg::Result<Table> {
            self.memory.register_table(table, metadata_location).await
        }

        async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
            let connection_lost = || {
                iceberg::Error::new(ErrorKind::Unexpected, self.failure_message)
                    .with_retryable(self.failures_are_retryable)
            };

            if check_misses(&self.updates_to_fail_before_commit) {
                return Err(connection_lost());
            }

            let table = self.memory.update_table(commit).await?;

            if check_misses(&self.updates_to_fail_after_commit) {
                return Err(connection_lost());
            }

            Ok(table)
        }
    }

    fn race_lake(catalog: CatalogWithMissedChecks, namespace: &str) -> Result<Iceberg> {
        Ok(Iceberg {
            catalog: Arc::new(catalog),
            namespace: namespace.to_owned(),
            tables: Arc::default(),
            schema_registry: Registry::from_str("memory://")?,
            flat_columns: false,
            key_batch_identity: false,
        })
    }

    fn race_table_creation(name: &str) -> Result<TableCreation> {
        Ok(TableCreation::builder()
            .name(name.to_owned())
            .schema(race_schema()?)
            .build())
    }

    fn race_schema() -> Result<Schema> {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "bar", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .with_schema_id(1)
            .build()
            .map_err(Into::into)
    }

    #[tokio::test]
    async fn create_namespace_uses_the_namespace_that_won_a_create_race() -> Result<()> {
        let namespace = alphanumeric_string(5);
        let namespace_ident = NamespaceIdent::new(namespace.clone());

        let catalog = CatalogWithMissedChecks::new(1, 0).await?;
        _ = catalog
            .memory
            .create_namespace(&namespace_ident, HashMap::new())
            .await?;

        let lake = race_lake(catalog, &namespace)?;

        assert_eq!(namespace_ident, lake.create_namespace().await?);

        Ok(())
    }

    #[tokio::test]
    async fn load_or_create_table_loads_the_table_that_won_a_create_race() -> Result<()> {
        let namespace = alphanumeric_string(5);
        let namespace_ident = NamespaceIdent::new(namespace.clone());
        let table_name = alphanumeric_string(5);

        let catalog = CatalogWithMissedChecks::new(0, 1).await?;
        _ = catalog
            .memory
            .create_namespace(&namespace_ident, HashMap::new())
            .await?;
        let winner = catalog
            .memory
            .create_table(&namespace_ident, race_table_creation(&table_name)?)
            .await?;

        let lake = race_lake(catalog, &namespace)?;

        let table = lake
            .load_or_create_table(&table_name, race_schema()?, None)
            .await?;
        assert_eq!(winner.identifier(), table.identifier());
        assert_eq!(winner.metadata_location(), table.metadata_location());

        Ok(())
    }

    #[tokio::test]
    async fn load_or_create_table_returns_the_create_error_when_the_table_is_missing() -> Result<()>
    {
        let namespace = alphanumeric_string(5);
        let namespace_ident = NamespaceIdent::new(namespace.clone());
        let table_name = alphanumeric_string(5);

        // Both table checks miss, so the table that makes the create fail stays hidden.
        let catalog = CatalogWithMissedChecks::new(0, 2).await?;
        _ = catalog
            .memory
            .create_namespace(&namespace_ident, HashMap::new())
            .await?;
        _ = catalog
            .memory
            .create_table(&namespace_ident, race_table_creation(&table_name)?)
            .await?;

        let lake = race_lake(catalog, &namespace)?;

        assert_matches!(
            lake.load_or_create_table(&table_name, race_schema()?, None).await,
            Err(Error::Iceberg(err)) if err.kind() == ErrorKind::TableAlreadyExists
        );

        Ok(())
    }

    const STORE_TOPIC: &str = "orders";

    async fn store_lake(
        catalog: Arc<dyn Catalog>,
        namespace: &str,
        value_schema: Value,
        flat_columns: bool,
        keyed: bool,
    ) -> Result<Iceberg> {
        let properties = if keyed {
            json!({"key": {"type": "string"}, "value": value_schema})
        } else {
            json!({"value": value_schema})
        };
        let object_store = InMemory::new();
        _ = object_store
            .put(
                &ObjectPath::from(format!("{STORE_TOPIC}.json")),
                serde_json::to_vec(&json!({
                    "type": "object",
                    "properties": properties
                }))
                .map(Bytes::from)
                .map(PutPayload::from)?,
            )
            .await?;

        Ok(Iceberg {
            catalog,
            namespace: namespace.to_owned(),
            tables: Arc::default(),
            schema_registry: Registry::new(object_store),
            flat_columns,
            key_batch_identity: false,
        })
    }

    fn quantity_schema() -> Value {
        json!({"type": "object", "properties": {"quantity": {"type": "integer"}}})
    }

    async fn nested_lake(catalog: CatalogWithMissedChecks) -> Result<Iceberg> {
        store_lake(
            Arc::new(catalog),
            &alphanumeric_string(5),
            quantity_schema(),
            false,
            false,
        )
        .await
    }

    fn kafka_batch(values: &[Value]) -> Result<Batch> {
        let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

        for value in values {
            batch = batch.record(
                Record::builder()
                    .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
            );
        }

        batch.build().map_err(Into::into)
    }

    fn quantities(quantities: &[i64]) -> Result<Batch> {
        kafka_batch(
            &quantities
                .iter()
                .map(|quantity| json!({"quantity": quantity}))
                .collect::<Vec<_>>(),
        )
    }

    /// A batch from an idempotent producer: its producer, epoch and first sequence stay the same
    /// when a client sends it again, and its timestamps do not.
    fn producer_batch(
        producer_id: i64,
        epoch: i16,
        sequence: i32,
        base_timestamp: i64,
        quantities: &[i64],
    ) -> Result<Batch> {
        let mut batch = Batch::builder()
            .producer_id(producer_id)
            .producer_epoch(epoch)
            .base_sequence(sequence)
            .base_timestamp(base_timestamp);

        for quantity in quantities {
            batch = batch.record(
                Record::builder().value(
                    serde_json::to_vec(&json!({"quantity": quantity}))
                        .map(Bytes::from)
                        .map(Into::into)?,
                ),
            );
        }

        batch.build().map_err(Into::into)
    }

    /// A batch whose records are keyed as the collectors key a send: `<send id>:<position>`.
    fn keyed_batch(
        producer_id: i64,
        sequence: i32,
        base_timestamp: i64,
        send_id: &str,
        quantities: &[i64],
    ) -> Result<Batch> {
        let mut batch = Batch::builder()
            .producer_id(producer_id)
            .base_sequence(sequence)
            .base_timestamp(base_timestamp);

        for (position, quantity) in quantities.iter().enumerate() {
            batch = batch.record(
                Record::builder()
                    .key(Some(Bytes::from(format!("\"{send_id}:{position}\""))))
                    .value(
                        serde_json::to_vec(&json!({"quantity": quantity}))
                            .map(Bytes::from)
                            .map(Into::into)?,
                    ),
            );
        }

        batch.build().map_err(Into::into)
    }

    async fn keyed_lake(key_batch_identity: bool) -> Result<Iceberg> {
        Ok(Iceberg {
            key_batch_identity,
            ..store_lake(
                Arc::new(CatalogWithMissedChecks::new(0, 0).await?),
                &alphanumeric_string(5),
                quantity_schema(),
                false,
                true,
            )
            .await?
        })
    }

    async fn store_batch(lake: &Iceberg, offset: i64, batch: &Batch) -> Result<()> {
        lake.store(
            STORE_TOPIC,
            0,
            offset,
            batch,
            DescribeConfigsResult::default(),
        )
        .await
    }

    async fn stored_table(lake: &Iceberg) -> Result<Table> {
        lake.catalog
            .load_table(&TableIdent::new(
                NamespaceIdent::new(lake.namespace.clone()),
                STORE_TOPIC.into(),
            ))
            .await
            .map_err(Into::into)
    }

    async fn stored_rows(lake: &Iceberg) -> Result<Vec<RecordBatch>> {
        stored_table(lake)
            .await?
            .scan()
            .build()?
            .to_arrow()
            .await?
            .try_collect()
            .await
            .map_err(Into::into)
    }

    async fn stored_quantities(lake: &Iceberg) -> Result<Vec<i64>> {
        let mut quantities = stored_rows(lake)
            .await?
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column_by_name("quantity")
                    .cloned()
                    .or_else(|| {
                        batch
                            .column_by_name("value")
                            .and_then(|value| value.as_struct_opt())
                            .and_then(|value| value.column_by_name("quantity").cloned())
                    })
                    .expect("quantity column");
                column.as_primitive::<Int64Type>().values().to_vec()
            })
            .collect::<Vec<_>>();
        quantities.sort_unstable();
        Ok(quantities)
    }

    async fn data_file_paths(lake: &Iceberg) -> Result<Vec<String>> {
        let mut paths = stored_table(lake)
            .await?
            .scan()
            .build()?
            .plan_files()
            .await?
            .map_ok(|task| task.data_file_path)
            .try_collect::<Vec<_>>()
            .await?;
        paths.sort_unstable();
        Ok(paths)
    }

    async fn snapshot_count(lake: &Iceberg) -> Result<usize> {
        Ok(stored_table(lake).await?.metadata().snapshots().len())
    }

    #[tokio::test]
    async fn commit_applied_by_the_catalog_before_a_lost_response_is_stored_once() -> Result<()> {
        let lake = nested_lake(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .with_failing_updates(1, true, false),
        )
        .await?;

        store_batch(&lake, 7, &quantities(&[1, 2])?).await?;

        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    #[tokio::test]
    async fn commit_retried_after_the_catalog_applied_it_is_stored_once() -> Result<()> {
        // The commit is retried after the failure and finds the files it adds in the table.
        let lake = nested_lake(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .with_failing_updates(1, true, true),
        )
        .await?;

        store_batch(&lake, 7, &quantities(&[1, 2])?).await?;

        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    #[tokio::test]
    async fn batch_stored_again_after_the_broker_transaction_failed_is_not_written_twice()
    -> Result<()> {
        let lake = nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?;
        let batch = quantities(&[1, 2])?;

        store_batch(&lake, 7, &batch).await?;
        store_batch(&lake, 7, &batch).await?;

        // A broker that restarted between the attempts has no cached table.
        let restarted = Iceberg {
            tables: Arc::default(),
            ..lake.clone()
        };
        store_batch(&restarted, 7, &batch).await?;

        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    #[tokio::test]
    async fn another_batch_at_a_reused_offset_is_written_to_its_own_file() -> Result<()> {
        let lake = nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?;

        store_batch(&lake, 0, &quantities(&[1, 2])?).await?;
        store_batch(&lake, 0, &quantities(&[3, 4])?).await?;

        assert_eq!(vec![1, 2, 3, 4], stored_quantities(&lake).await?);
        let paths = data_file_paths(&lake).await?;
        assert_eq!(2, paths.len(), "{paths:?}");

        Ok(())
    }

    /// A producer that sends a batch again after its broker restarted sends the same batch,
    /// encoded again with new timestamps, and the broker may place it at another offset. The
    /// first attempt reached the catalog, but its broker transaction did not commit, so the
    /// batch is in the table once already.
    #[tokio::test]
    async fn resend_of_an_idempotent_batch_with_other_timestamps_at_another_offset_is_stored_once()
    -> Result<()> {
        let lake = nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?;

        store_batch(&lake, 808, &producer_batch(7, 0, 809, 1_000, &[1, 2])?).await?;
        store_batch(&lake, 900, &producer_batch(7, 0, 809, 6_000, &[1, 2])?).await?;

        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    /// Batches that carry the same keys and values are not the same batch when the producer,
    /// its epoch or its sequence differ, or when there is no producer: a producer may send a
    /// value twice on purpose.
    #[tokio::test]
    async fn batches_with_the_same_values_are_stored_unless_they_are_one_producer_batch()
    -> Result<()> {
        let lake = nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?;

        store_batch(&lake, 0, &producer_batch(7, 0, 0, 1_000, &[5])?).await?;
        store_batch(&lake, 1, &producer_batch(7, 0, 1, 1_000, &[5])?).await?;
        store_batch(&lake, 2, &producer_batch(7, 1, 1, 1_000, &[5])?).await?;
        store_batch(&lake, 3, &producer_batch(8, 0, 1, 1_000, &[5])?).await?;
        store_batch(&lake, 4, &quantities(&[5])?).await?;
        store_batch(&lake, 5, &quantities(&[5])?).await?;

        assert_eq!(vec![5; 6], stored_quantities(&lake).await?);
        assert_eq!(6, snapshot_count(&lake).await?);

        Ok(())
    }

    /// The collector of a send that the lake holds already (the broker's own transaction was
    /// lost, or the first request had no answer by its deadline) sends it again: as a new
    /// request of the same producer, or as a request of a producer that started after a
    /// restart. The keys and values are those of the send; the producer, sequence, timestamps
    /// and offset are not.
    #[tokio::test]
    async fn resend_of_a_send_by_another_producer_or_as_a_new_request_is_stored_once() -> Result<()>
    {
        let lake = keyed_lake(true).await?;

        store_batch(
            &lake,
            100,
            &keyed_batch(7, 40, 1_000, "send-a", &[1, 2, 3])?,
        )
        .await?;
        // the same producer, a new request: the next sequence, other timestamps and offset
        store_batch(
            &lake,
            104,
            &keyed_batch(7, 43, 5_000, "send-a", &[1, 2, 3])?,
        )
        .await?;
        // a producer that started after a restart
        store_batch(
            &lake,
            100,
            &keyed_batch(21, 0, 9_000, "send-a", &[1, 2, 3])?,
        )
        .await?;

        assert_eq!(vec![1, 2, 3], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    /// Our keys carry the id of a send, so the same values under the keys of another send are
    /// another batch.
    #[tokio::test]
    async fn the_same_values_under_the_keys_of_another_send_are_stored() -> Result<()> {
        let lake = keyed_lake(true).await?;

        store_batch(&lake, 0, &keyed_batch(7, 0, 1_000, "send-a", &[5, 5])?).await?;
        store_batch(&lake, 2, &keyed_batch(7, 2, 1_000, "send-b", &[5, 5])?).await?;
        store_batch(&lake, 4, &keyed_batch(7, 4, 1_000, "send-b", &[5])?).await?;

        assert_eq!(vec![5; 5], stored_quantities(&lake).await?);
        assert_eq!(3, snapshot_count(&lake).await?);

        Ok(())
    }

    /// The identity by keys is opt-in, and a batch without keys never has it: two batches of
    /// the same values and no keys are two batches.
    #[tokio::test]
    async fn batches_are_not_recognised_by_their_keys_unless_asked_and_keyed() -> Result<()> {
        let unasked = keyed_lake(false).await?;
        store_batch(&unasked, 0, &keyed_batch(7, 0, 1_000, "send-a", &[1])?).await?;
        store_batch(&unasked, 1, &keyed_batch(8, 0, 2_000, "send-a", &[1])?).await?;
        assert_eq!(vec![1, 1], stored_quantities(&unasked).await?);

        let keyless = Iceberg {
            key_batch_identity: true,
            ..nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?
        };
        store_batch(&keyless, 0, &quantities(&[1])?).await?;
        store_batch(&keyless, 1, &quantities(&[1])?).await?;
        assert_eq!(vec![1, 1], stored_quantities(&keyless).await?);

        Ok(())
    }

    /// The manifests of earlier commits are not opened by a commit: the new snapshot copies the
    /// manifest list entries and adds one manifest. With the manifests of every earlier commit
    /// gone from storage, the next commit still succeeds. A commit that checks the new file against
    /// every manifest, as the library does by default, fails here: its cost grows with each commit.
    #[tokio::test]
    async fn a_commit_does_not_read_the_manifests_of_earlier_commits() -> Result<()> {
        let lake = nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?;

        for offset in 0..5 {
            store_batch(&lake, offset, &quantities(&[offset])?).await?;
        }

        let table = stored_table(&lake).await?;
        let mut manifests = Vec::new();
        for snapshot in table.metadata().snapshots() {
            manifests.extend(
                table
                    .manifest_list_reader(snapshot)
                    .load()
                    .await?
                    .entries()
                    .iter()
                    .map(|manifest| manifest.manifest_path.clone()),
            );
        }
        manifests.sort_unstable();
        manifests.dedup();
        assert_eq!(5, manifests.len(), "{manifests:?}");
        for manifest in &manifests {
            table.file_io().delete(manifest).await?;
        }

        store_batch(&lake, 5, &quantities(&[5])?).await?;

        assert_eq!(6, snapshot_count(&lake).await?);

        Ok(())
    }

    #[tokio::test]
    async fn retry_of_a_commit_the_catalog_applied_does_not_append_the_batch_again() -> Result<()> {
        // Two lost responses in a row, both after the catalog applied the commit and both
        // retryable: the library loads the table again and applies the append again each time.
        let lake = nested_lake(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .with_failing_updates(2, true, true),
        )
        .await?;

        store_batch(&lake, 7, &quantities(&[1, 2])?).await?;
        store_batch(&lake, 8, &quantities(&[3])?).await?;

        assert_eq!(vec![1, 2, 3], stored_quantities(&lake).await?);
        assert_eq!(2, snapshot_count(&lake).await?);
        assert_eq!(2, data_file_paths(&lake).await?.len());

        Ok(())
    }

    #[tokio::test]
    async fn commit_the_catalog_did_not_apply_is_an_error_and_a_retry_stores_the_batch()
    -> Result<()> {
        let lake = nested_lake(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .with_failing_updates(1, false, false),
        )
        .await?;
        let batch = quantities(&[1, 2])?;

        assert_matches!(store_batch(&lake, 7, &batch).await, Err(Error::Iceberg(_)));
        assert_eq!(
            Vec::<i64>::new(),
            stored_quantities(&lake).await.unwrap_or_default()
        );

        store_batch(&lake, 7, &batch).await?;

        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    const PARTITION_BY_DAY_AND_VENUE: &str = "day(sent),identity(venue)";

    async fn partitioned_lake(
        catalog: CatalogWithMissedChecks,
        key_batch_identity: bool,
    ) -> Result<Iceberg> {
        Ok(Iceberg {
            key_batch_identity,
            ..store_lake(
                Arc::new(catalog),
                &alphanumeric_string(5),
                json!({
                    "type": "object",
                    "properties": {
                        "sent": {"type": "string", "format": "date-time"},
                        "quantity": {"type": "integer"},
                        "venue": {"type": "string"}
                    },
                    "required": ["sent", "venue"]
                }),
                true,
                true,
            )
            .await?
        })
    }

    fn event(sent: &str, quantity: i64, venue: &str) -> Value {
        json!({"sent": sent, "quantity": quantity, "venue": venue})
    }

    /// A batch of events from an idempotent producer, keyed as the collectors key a send.
    fn events_batch(
        producer_id: i64,
        sequence: i32,
        base_timestamp: i64,
        send_id: &str,
        events: &[Value],
    ) -> Result<Batch> {
        let mut batch = Batch::builder()
            .producer_id(producer_id)
            .base_sequence(sequence)
            .base_timestamp(base_timestamp);

        for (position, event) in events.iter().enumerate() {
            batch = batch.record(
                Record::builder()
                    .key(Some(Bytes::from(format!("\"{send_id}:{position}\""))))
                    .value(serde_json::to_vec(event).map(Bytes::from).map(Into::into)?),
            );
        }

        batch.build().map_err(Into::into)
    }

    async fn store_partitioned(
        lake: &Iceberg,
        offset: i64,
        batch: &Batch,
        partition: Option<&str>,
    ) -> Result<()> {
        let config = partition.map_or_else(DescribeConfigsResult::default, |value| {
            DescribeConfigsResult::default().configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name("nisshi.lake.partition".into())
                    .value(Some(value.into())),
            ]))
        });

        lake.store(STORE_TOPIC, 0, offset, batch, config).await
    }

    async fn quantities_of_events(lake: &Iceberg) -> Result<Vec<i64>> {
        let rows = stored_rows(lake).await?;
        let rows = concat_batches(&rows[0].schema(), &rows)?;
        let mut quantities = rows
            .column_by_name("quantity")
            .expect("quantity")
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        quantities.sort_unstable();

        Ok(quantities)
    }

    /// The table is created with the partitioning of the topic's configuration, and a produce whose rows are on two
    /// UTC days writes a file for each day (and venue), which one snapshot appends.
    #[tokio::test]
    async fn a_produce_across_midnight_writes_a_file_per_day_in_one_snapshot() -> Result<()> {
        let lake = partitioned_lake(CatalogWithMissedChecks::new(0, 0).await?, false).await?;

        store_partitioned(
            &lake,
            0,
            &events_batch(
                7,
                0,
                1_000,
                "send-a",
                &[
                    event("2026-10-30T23:59:59Z", 1, "a"),
                    event("2026-10-31T00:00:01Z", 2, "a"),
                    event("2026-10-30T23:59:58Z", 3, "a"),
                    event("2026-10-31T00:00:02Z", 4, "b"),
                ],
            )?,
            Some(PARTITION_BY_DAY_AND_VENUE),
        )
        .await?;

        let spec = stored_table(&lake)
            .await?
            .metadata()
            .default_partition_spec()
            .clone();
        assert_eq!(
            vec![("sent_day", Transform::Day), ("venue", Transform::Identity)],
            spec.fields()
                .iter()
                .map(|field| (field.name.as_str(), field.transform))
                .collect::<Vec<_>>()
        );

        let paths = data_file_paths(&lake).await?;
        assert_eq!(3, paths.len(), "{paths:?}");
        for expected in [
            "sent_day=2026-10-30/venue=a/",
            "sent_day=2026-10-31/venue=a/",
            "sent_day=2026-10-31/venue=b/",
        ] {
            assert_eq!(
                1,
                paths.iter().filter(|path| path.contains(expected)).count(),
                "{expected} in {paths:?}"
            );
        }

        assert_eq!(1, snapshot_count(&lake).await?);
        assert_eq!(vec![1, 2, 3, 4], quantities_of_events(&lake).await?);

        Ok(())
    }

    /// The batch id is a property of the snapshot, so the reconcile of a commit that the catalog applied before its
    /// response was lost, and the identity by keys, work on a partitioned table as on any other.
    #[tokio::test]
    async fn the_batch_id_reconcile_and_the_identity_by_keys_work_on_a_partitioned_table()
    -> Result<()> {
        let lake = partitioned_lake(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .with_failing_updates(1, true, false),
            true,
        )
        .await?;
        let events = [
            event("2026-10-30T23:59:59Z", 1, "a"),
            event("2026-10-31T00:00:01Z", 2, "a"),
        ];

        // the commit is applied and its response lost
        store_partitioned(
            &lake,
            0,
            &events_batch(7, 0, 1_000, "send-a", &events)?,
            Some("day(sent)"),
        )
        .await?;
        // the same send from another producer, as a new request, at another offset
        store_partitioned(
            &lake,
            2,
            &events_batch(21, 0, 9_000, "send-a", &events)?,
            Some("day(sent)"),
        )
        .await?;

        assert_eq!(vec![1, 2], quantities_of_events(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);
        assert_eq!(2, data_file_paths(&lake).await?.len());

        // another send is another batch
        store_partitioned(
            &lake,
            4,
            &events_batch(21, 2, 9_000, "send-b", &events)?,
            Some("day(sent)"),
        )
        .await?;
        assert_eq!(vec![1, 1, 2, 2], quantities_of_events(&lake).await?);
        assert_eq!(2, snapshot_count(&lake).await?);

        Ok(())
    }

    /// A table that exists keeps its partitioning, and one that exists without any keeps none: the
    /// configuration is read only when the table is created.
    #[tokio::test]
    async fn an_existing_unpartitioned_table_ignores_the_partition_configuration() -> Result<()> {
        let lake = partitioned_lake(CatalogWithMissedChecks::new(0, 0).await?, false).await?;

        store_partitioned(
            &lake,
            0,
            &events_batch(
                7,
                0,
                1_000,
                "send-a",
                &[event("2026-10-30T23:59:59Z", 1, "a")],
            )?,
            None,
        )
        .await?;

        // the same process, and a process that restarted and has no cached table
        for lake in [
            lake.clone(),
            Iceberg {
                tables: Arc::default(),
                ..lake.clone()
            },
        ] {
            store_partitioned(
                &lake,
                1,
                &events_batch(
                    7,
                    1,
                    2_000,
                    "send-b",
                    &[
                        event("2026-10-30T23:59:59Z", 2, "a"),
                        event("2026-10-31T00:00:01Z", 3, "b"),
                    ],
                )?,
                Some(PARTITION_BY_DAY_AND_VENUE),
            )
            .await?;
        }

        assert!(
            stored_table(&lake)
                .await?
                .metadata()
                .default_partition_spec()
                .is_unpartitioned()
        );
        let paths = data_file_paths(&lake).await?;
        assert!(
            paths.iter().all(|path| !path.contains("sent_day=")),
            "{paths:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn a_partition_configuration_that_does_not_fit_the_table_creates_nothing() -> Result<()> {
        let batch = events_batch(
            7,
            0,
            1_000,
            "send-a",
            &[event("2026-10-30T23:59:59Z", 1, "a")],
        )?;

        for value in [
            "venue",
            "month(sent)",
            "day(nowhere)",
            "day(venue)",
            "day(sent),day(sent)",
            "identity(sent",
            "",
        ] {
            let lake = partitioned_lake(CatalogWithMissedChecks::new(0, 0).await?, false).await?;

            let stored = store_partitioned(&lake, 0, &batch, Some(value)).await;

            assert!(stored.is_err(), "{value:?} was accepted");
            assert!(
                stored_table(&lake).await.is_err(),
                "{value:?} created the table"
            );
        }

        Ok(())
    }

    /// A record that has no value for a partition column is in the partition `null`, with the records
    /// of the produce that have one in theirs.
    #[tokio::test]
    async fn a_record_without_a_value_for_a_partition_column_goes_to_the_null_partition()
    -> Result<()> {
        let lake = partitioned_lake(CatalogWithMissedChecks::new(0, 0).await?, false).await?;

        store_partitioned(
            &lake,
            0,
            &events_batch(
                7,
                0,
                1_000,
                "send-a",
                &[
                    json!({"sent": "2026-10-30T10:00:00Z", "quantity": 1, "venue": null}),
                    event("2026-10-30T10:00:00Z", 2, "a"),
                ],
            )?,
            Some(PARTITION_BY_DAY_AND_VENUE),
        )
        .await?;

        let paths = data_file_paths(&lake).await?;
        assert_eq!(2, paths.len(), "{paths:?}");
        assert!(
            paths
                .iter()
                .any(|path| path.contains("sent_day=2026-10-30/venue=null/"))
        );
        assert!(
            paths
                .iter()
                .any(|path| path.contains("sent_day=2026-10-30/venue=a/"))
        );
        assert_eq!(vec![1, 2], quantities_of_events(&lake).await?);

        Ok(())
    }

    fn retrying(catalog: CatalogWithMissedChecks) -> Arc<dyn Catalog> {
        Arc::new(RetryingCatalog::with_backoff(
            Arc::new(catalog),
            4,
            Duration::from_millis(5),
            Duration::from_millis(20),
        ))
    }

    async fn lake_over(catalog: Arc<dyn Catalog>) -> Result<Iceberg> {
        Ok(Iceberg {
            catalog,
            ..nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?
        })
    }

    /// The connection to the catalog is lost during a commit, before the catalog applied it: the commit is made again,
    /// from a fresh load of the table, and the batch is stored once.
    #[tokio::test]
    async fn a_commit_lost_before_it_was_applied_is_made_again_and_stored_once() -> Result<()> {
        let lake = lake_over(retrying(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .failing_as_the_rest_client_does()
                .with_failing_updates(2, false, false),
        ))
        .await?;

        store_batch(&lake, 7, &quantities(&[1, 2])?).await?;

        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    /// The catalog applied the commit and the response was lost: the load before the next commit finds the batch,
    /// which is not committed again.
    #[tokio::test]
    async fn a_commit_lost_after_it_was_applied_is_not_made_again() -> Result<()> {
        let lake = lake_over(retrying(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .failing_as_the_rest_client_does()
                .with_failing_updates(1, true, false),
        ))
        .await?;

        store_batch(&lake, 7, &quantities(&[1, 2])?).await?;

        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);
        assert_eq!(1, snapshot_count(&lake).await?);

        Ok(())
    }

    /// A commit that fails for a reason that is not the connection or the server is not made again, and the error
    /// is not one that a client sends the batch again after.
    #[tokio::test]
    async fn a_commit_that_fails_for_another_reason_is_not_made_again() -> Result<()> {
        let lake = lake_over(retrying(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .with_failing_updates(1, false, false),
        ))
        .await?;

        let error = store_batch(&lake, 7, &quantities(&[1, 2])?)
            .await
            .expect_err("the commit fails");

        assert!(!error.is_transient(), "{error}");

        // the failure was the only one: nothing was stored, and a second store does
        store_batch(&lake, 7, &quantities(&[1, 2])?).await?;
        assert_eq!(vec![1, 2], stored_quantities(&lake).await?);

        Ok(())
    }

    /// Whatever stays wrong after the attempts reaches the client as an error that it sends the batch again after.
    #[tokio::test]
    async fn a_commit_that_keeps_failing_is_a_transient_error_and_stores_nothing() -> Result<()> {
        let lake = lake_over(retrying(
            CatalogWithMissedChecks::new(0, 0)
                .await?
                .failing_as_the_rest_client_does()
                .with_failing_updates(100, false, false),
        ))
        .await?;

        let error = store_batch(&lake, 7, &quantities(&[1, 2])?)
            .await
            .expect_err("the commit fails");

        assert!(error.is_transient(), "{error}");
        assert_eq!(0, snapshot_count(&lake).await?);

        Ok(())
    }

    /// The compression of every column chunk of every data file of the table, from the footers of the files.
    async fn data_file_codecs(lake: &Iceberg) -> Result<Vec<Compression>> {
        let table = stored_table(lake).await?;
        let mut codecs = Vec::new();

        for path in data_file_paths(lake).await? {
            let bytes = table.file_io().new_input(&path)?.read().await?;
            let builder =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)?;

            for row_group in builder.metadata().row_groups() {
                codecs.extend(
                    row_group
                        .columns()
                        .iter()
                        .map(|column| column.compression()),
                );
            }
        }

        Ok(codecs)
    }

    /// The data files are written with zstd, whether the table is partitioned or not, and they read back as written.
    #[tokio::test]
    async fn data_files_are_zstd_compressed_in_a_partitioned_and_an_unpartitioned_table()
    -> Result<()> {
        let zstd = Compression::ZSTD(ZstdLevel::try_new(1)?);

        let unpartitioned = nested_lake(CatalogWithMissedChecks::new(0, 0).await?).await?;
        store_batch(&unpartitioned, 0, &quantities(&[1, 2, 3])?).await?;
        let codecs = data_file_codecs(&unpartitioned).await?;
        assert!(!codecs.is_empty());
        assert!(codecs.iter().all(|codec| *codec == zstd), "{codecs:?}");
        assert_eq!(vec![1, 2, 3], stored_quantities(&unpartitioned).await?);

        let partitioned =
            partitioned_lake(CatalogWithMissedChecks::new(0, 0).await?, false).await?;
        store_partitioned(
            &partitioned,
            0,
            &events_batch(
                7,
                0,
                1_000,
                "send-a",
                &[
                    event("2026-10-30T23:59:59Z", 1, "a"),
                    event("2026-10-31T00:00:01Z", 2, "b"),
                ],
            )?,
            Some(PARTITION_BY_DAY_AND_VENUE),
        )
        .await?;
        assert_eq!(2, data_file_paths(&partitioned).await?.len());
        let codecs = data_file_codecs(&partitioned).await?;
        assert!(codecs.iter().all(|codec| *codec == zstd), "{codecs:?}");
        assert_eq!(vec![1, 2], quantities_of_events(&partitioned).await?);

        Ok(())
    }

    #[tokio::test]
    async fn flat_columns_are_typed_as_declared() -> Result<()> {
        let lake = store_lake(
            Arc::new(CatalogWithMissedChecks::new(0, 0).await?),
            &alphanumeric_string(5),
            json!({
                "type": "object",
                "properties": {
                    "sent": {"type": "string", "format": "date-time"},
                    "quantity": {"type": "integer"},
                    "price": {"type": "number"},
                    "live": {"type": "boolean"},
                    "venue": {"type": "string"}
                }
            }),
            true,
            false,
        )
        .await?;

        store_batch(
            &lake,
            0,
            &kafka_batch(&[
                json!({"sent": "2026-10-30T10:00:00.123456Z", "quantity": 100, "price": 100.5, "live": true, "venue": "a"}),
                json!({"sent": "2026-10-30T10:00:01Z", "quantity": 7, "price": 100}),
            ])?,
        )
        .await?;

        let table = stored_table(&lake).await?;
        let types = table
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|field| (field.name.clone(), field.field_type.to_string()))
            .collect::<HashMap<_, _>>();
        assert_eq!(
            HashMap::from([
                ("meta".to_owned(), types["meta"].clone()),
                ("sent".to_owned(), "timestamptz".to_owned()),
                ("quantity".to_owned(), "long".to_owned()),
                ("price".to_owned(), "double".to_owned()),
                ("live".to_owned(), "boolean".to_owned()),
                ("venue".to_owned(), "string".to_owned()),
            ]),
            types
        );

        let rows = stored_rows(&lake).await?;
        let rows = concat_batches(&rows[0].schema(), &rows)?;
        assert_eq!(2, rows.num_rows());
        assert_eq!(
            vec![100, 7],
            rows.column_by_name("quantity")
                .expect("quantity")
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        );
        assert_eq!(
            vec![100.5, 100.0],
            rows.column_by_name("price")
                .expect("price")
                .as_primitive::<Float64Type>()
                .values()
                .to_vec()
        );
        assert_eq!(
            vec![Some(true), None],
            rows.column_by_name("live")
                .expect("live")
                .as_boolean()
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            vec![Some("a"), None],
            rows.column_by_name("venue")
                .expect("venue")
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            vec![1793354400123456, 1793354401000000],
            rows.column_by_name("sent")
                .expect("sent")
                .as_primitive::<TimestampMicrosecondType>()
                .values()
                .to_vec()
        );

        Ok(())
    }
}

#[cfg(test)]
mod catalog_token_tests {
    use super::*;
    use iceberg_catalog_rest::RestCatalogBuilder;
    use std::{
        io::{Read as _, Write as _},
        net::TcpListener,
        sync::mpsc::{Receiver, channel},
        thread,
        time::Duration,
    };

    fn bare_builder() -> Builder {
        Builder::default()
    }

    #[test]
    fn explicit_catalog_token_overrides_environment() {
        let builder = bare_builder().catalog_token(Some(String::from("cli-token")));
        assert_eq!(
            builder
                .resolved_catalog_token_for(Some("env-token"))
                .as_deref(),
            Some("cli-token")
        );
    }

    #[test]
    fn explicit_empty_catalog_token_suppresses_environment() {
        let builder = bare_builder().catalog_token(Some(String::new()));
        assert_eq!(builder.resolved_catalog_token_for(Some("env-token")), None);

        let absent = bare_builder().catalog_token(None);
        assert_eq!(absent.resolved_catalog_token_for(Some("env-token")), None);
    }

    #[test]
    fn environment_catalog_token_is_used_when_the_caller_does_not_set_one() {
        let builder = bare_builder();
        assert_eq!(
            builder
                .resolved_catalog_token_for(Some("env-token"))
                .as_deref(),
            Some("env-token")
        );
        assert_eq!(builder.resolved_catalog_token_for(Some("")), None);
        assert_eq!(builder.resolved_catalog_token_for(None), None);
    }

    #[test]
    fn builder_debug_redacts_catalog_token() {
        let secret = "token-under-test";
        let builder = bare_builder().catalog_token(Some(String::from(secret)));
        let rendered = format!("{builder:?}");
        assert!(
            !rendered.contains(secret),
            "catalog token leaked into builder debug output"
        );
        assert!(rendered.contains("[redacted]"));
    }

    #[test]
    fn rest_catalog_props_include_token_only_when_configured() {
        let configured = rest_catalog_props(
            String::from("https://catalog.example"),
            Some(String::from("warehouse")),
            Some(String::from("token-under-test")),
        );
        assert_eq!(
            configured.get(REST_CATALOG_PROP_TOKEN).map(String::as_str),
            Some("token-under-test")
        );
        assert_eq!(
            configured
                .get(REST_CATALOG_PROP_WAREHOUSE)
                .map(String::as_str),
            Some("warehouse")
        );

        for token in [None, Some(String::new())] {
            let unconfigured =
                rest_catalog_props(String::from("https://catalog.example"), None, token);
            assert!(!unconfigured.contains_key(REST_CATALOG_PROP_TOKEN));
        }
    }

    /// Records the first HTTP request a catalog client sends to a loopback listener,
    /// then answers `401` so the request fails after the headers are observable.
    fn capture_first_request() -> (Url, Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let address = listener.local_addr().expect("listener address");
        let (sender, receiver) = channel();

        _ = thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buffer = [0_u8; 8192];
                let read = stream.read(&mut buffer).unwrap_or_default();
                _ = sender.send(String::from_utf8_lossy(&buffer[..read]).into_owned());
                _ = stream.write_all(
                    b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                );
            }
        });

        (
            Url::parse(&format!("http://{address}")).expect("listener url"),
            receiver,
        )
    }

    async fn captured_request(token: Option<&str>) -> String {
        let (uri, captured) = capture_first_request();
        let mut props: HashMap<String, String> = HashMap::new();
        _ = props.insert(REST_CATALOG_PROP_URI.to_string(), uri.to_string());
        if let Some(token) = token {
            _ = props.insert(REST_CATALOG_PROP_TOKEN.to_string(), token.to_string());
        }

        let catalog = RestCatalogBuilder::default()
            .load("rest", props)
            .await
            .expect("load rest catalog");

        // The request is expected to fail against the stub; the captured request is
        // the artifact under test.
        _ = catalog
            .namespace_exists(&NamespaceIdent::new(String::from("qualification")))
            .await;

        captured
            .recv_timeout(Duration::from_secs(30))
            .expect("captured request")
    }

    #[tokio::test]
    async fn rest_catalog_request_carries_bearer_token_when_configured() {
        let request = captured_request(Some("token-under-test")).await;
        assert!(
            request
                .to_lowercase()
                .contains("authorization: bearer token-under-test"),
            "expected bearer authorization header, captured: {request}"
        );
    }

    #[tokio::test]
    async fn rest_catalog_request_omits_authorization_when_token_absent() {
        let request = captured_request(None).await;
        assert!(
            !request.to_lowercase().contains("authorization:"),
            "expected no authorization header, captured: {request}"
        );
    }
}
