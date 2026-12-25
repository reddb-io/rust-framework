//! The contract between a search and the engine that answers it, and the application's engine.
//!
//! An engine stores documents and answers searches with keys. It never sees a model or a model
//! query: the framework turns a search into a [`Search`], and turns the engine's [`Hits`] into
//! models. The `database` engine is the exception. It has no index of its own, so a search on it
//! is a model query, and there's nothing to sync.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde_json::{Map, Value as Json};

use super::config::Search as Settings;
use super::config::{CustomEngine, EngineConfig};
use super::filter::{Filter, Sort};
use super::index::{Document, Index};
use super::semantic::Embedder;
use crate::Result;
use crate::config::DriverSettings;
use crate::container::Container;
use crate::context::{Context, Internals as _};
use crate::db::Vector;

/// A search engine, which stores each index's documents and answers searches with their keys.
///
/// Implement it to add an engine, and register it by name with `app.search().extend(..)`. Every
/// method receives the [`Index`], which names the index and lists its fields with their roles, so
/// an engine builds its settings and its requests from the marks.
///
/// The framework checks each search's filters and orders before the engine sees them, so a
/// [`Filter`] names only the key and fields marked `#[search(filterable)]`, and a [`Sort`] only
/// fields marked `#[search(sortable)]`. An engine that can't run one fails with an error that says
/// why.
pub trait Engine: Send + Sync + 'static {
    /// Add `documents` to the index, replacing the documents with the same keys. An engine that
    /// creates its indexes on demand creates the index first.
    fn upsert(&self, index: &Index, documents: &[Document]) -> impl Future<Output = Result<()>> + Send;

    /// Remove the documents with `keys` from the index. Keys that the index doesn't hold, and an
    /// index that doesn't exist, aren't errors.
    fn delete(&self, index: &Index, keys: &[Json]) -> impl Future<Output = Result<()>> + Send;

    /// Return the keys of the documents that match `search`, in the engine's order.
    fn search(&self, index: &Index, search: &Search) -> impl Future<Output = Result<Hits>> + Send;

    /// Remove every document from the index. A missing index isn't an error.
    fn flush(&self, index: &Index) -> impl Future<Output = Result<()>> + Send;

    /// Create the index when it's missing, and send the settings its fields derive, as
    /// `search:index` does for each searchable model. Running it again leaves the index as it
    /// is, so a deploy may run it every time.
    fn sync_index(&self, index: &Index) -> impl Future<Output = Result<()>> + Send;

    /// Delete the index named `name` with its documents and settings, returning whether it
    /// existed. A missing index isn't an error.
    fn delete_index(&self, name: &str) -> impl Future<Output = Result<bool>> + Send;
}

/// What a search asks an engine: the terms, how to rank the matches, the filters, the orders, a
/// window of results, and the engine's own options.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Search {
    /// The terms to match. Blank terms, which only a text search has, match every document.
    pub terms: String,
    /// Whether the search matches the terms as text, by meaning, or both.
    pub ranking: Ranking,
    /// The filters, each of which a document must pass.
    pub filters: Vec<Filter>,
    /// The orders, first to last. Without them, the engine ranks by relevance. A semantic or
    /// hybrid search has none, because similarity is its order.
    pub sort: Vec<Sort>,
    /// How many results to skip.
    pub offset: u64,
    /// How many results to return, or `None` for the first 1,000.
    pub limit: Option<u64>,
    /// Whether the caller reads [`Hits::total`], as `paginate` does. An engine that counts with a
    /// second request, such as Turbopuffer, skips it otherwise and reports how many keys it found.
    pub count: bool,
    /// The options that `options(..)` gave, which an engine merges into its request.
    pub options: Map<String, Json>,
}

/// How a search ranks its matches.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Ranking {
    /// The documents whose text fields match the terms, most relevant first.
    Text,
    /// The documents closest to `vector`, the terms' embedding, most similar first.
    Semantic {
        /// The embedding of the terms, or `None` when the model declares no embeddings and the
        /// engine embeds the documents and the terms itself.
        vector: Option<Vector>,
        /// The least cosine similarity of a match, from 0 to 1, or `None` for the engine's own
        /// cutoff, if any.
        min_similarity: Option<f64>,
    },
    /// The text matches and the semantic matches, merged by the engine with each ranking's
    /// weight.
    Hybrid {
        /// The embedding of the terms, or `None` when the engine embeds them itself.
        vector: Option<Vector>,
        /// The least cosine similarity of a semantic match, from 0 to 1, or `None` for the
        /// engine's own cutoff, if any.
        min_similarity: Option<f64>,
        /// How much the text ranking counts.
        text_weight: f64,
        /// How much the semantic ranking counts.
        semantic_weight: f64,
    },
}

impl Search {
    /// The same search for `limit` results after `offset`, as a page asks for, counting every
    /// match when `count`.
    pub(crate) fn window(self, offset: u64, limit: u64, count: bool) -> Self {
        Self {
            offset,
            limit: Some(limit),
            count,
            ..self
        }
    }
}

/// What an engine found: the keys in its order, how many documents match in all, and its whole
/// response.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Hits {
    /// The keys of the documents found, in the engine's order. A key may be the text of an
    /// integer key, such as `"5"`, as some engines store keys.
    pub keys: Vec<Json>,
    /// How many documents match in all, of which `keys` is one window.
    pub total: u64,
    /// The engine's response, which `raw()` returns.
    pub raw: Json,
}

impl Hits {
    /// Hits with `keys` and the `total` that match, and no response.
    #[must_use]
    pub const fn new(keys: Vec<Json>, total: u64) -> Self {
        Self {
            keys,
            total,
            raw: Json::Null,
        }
    }

    /// The same hits with the engine's response, which `raw()` returns.
    #[must_use]
    pub fn raw(mut self, raw: Json) -> Self {
        self.raw = raw;
        self
    }
}

/// [`Engine`] with boxed futures, so the application holds any engine behind one type.
pub(crate) trait ErasedEngine: Send + Sync {
    fn upsert<'a>(&'a self, index: &'a Index, documents: &'a [Document]) -> BoxFuture<'a, Result<()>>;
    fn delete<'a>(&'a self, index: &'a Index, keys: &'a [Json]) -> BoxFuture<'a, Result<()>>;
    fn search<'a>(&'a self, index: &'a Index, search: &'a Search) -> BoxFuture<'a, Result<Hits>>;
    fn flush<'a>(&'a self, index: &'a Index) -> BoxFuture<'a, Result<()>>;
    fn sync_index<'a>(&'a self, index: &'a Index) -> BoxFuture<'a, Result<()>>;
    fn delete_index<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool>>;
}

impl<E: Engine> ErasedEngine for E {
    fn upsert<'a>(&'a self, index: &'a Index, documents: &'a [Document]) -> BoxFuture<'a, Result<()>> {
        Box::pin(Engine::upsert(self, index, documents))
    }

    fn delete<'a>(&'a self, index: &'a Index, keys: &'a [Json]) -> BoxFuture<'a, Result<()>> {
        Box::pin(Engine::delete(self, index, keys))
    }

    fn search<'a>(&'a self, index: &'a Index, search: &'a Search) -> BoxFuture<'a, Result<Hits>> {
        Box::pin(Engine::search(self, index, search))
    }

    fn flush<'a>(&'a self, index: &'a Index) -> BoxFuture<'a, Result<()>> {
        Box::pin(Engine::flush(self, index))
    }

    fn sync_index<'a>(&'a self, index: &'a Index) -> BoxFuture<'a, Result<()>> {
        Box::pin(Engine::sync_index(self, index))
    }

    fn delete_index<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(Engine::delete_index(self, name))
    }
}

/// The engine that holds the current application's indexes. `None` means the `database` engine,
/// which has no index.
pub(crate) async fn current() -> Result<Option<Arc<dyn ErasedEngine>>> {
    let Some(context) = Context::current() else {
        return Ok(None);
    };

    context.part::<Engines>().get(&context).await
}

/// Whether searches and syncs go to the `discard` engine, which keeps nothing, so nothing embeds.
pub(crate) fn discards() -> bool {
    matches!(Settings::current().engine, EngineConfig::Discard)
}

type Factory =
    Arc<dyn Fn(Container, EngineDefinition) -> BoxFuture<'static, Result<Arc<dyn ErasedEngine>>> + Send + Sync>;

/// Search engine drivers, which `app.search()` returns while the application registers its
/// services.
///
/// `SEARCH_ENGINE` set to another name than a built-in engine's, or
/// [`EngineConfig::custom`](crate::config::search::EngineConfig::custom), chooses the driver of
/// that name, and its factory creates the engine on the first search or sync:
///
/// ```
/// use laravel::Application;
/// use laravel::search::{Document, Engine, Hits, Index, Search};
///
/// #[derive(Debug)]
/// struct AlgoliaSettings {
///     app_id: String,
/// }
///
/// struct Algolia {
///     app_id: String,
/// }
///
/// impl Engine for Algolia {
///     async fn upsert(&self, index: &Index, documents: &[Document]) -> laravel::Result<()> {
///         // Send the documents to Algolia...
/// #       Ok(())
///     }
/// #   async fn delete(&self, _: &Index, _: &[serde_json::Value]) -> laravel::Result<()> { Ok(()) }
/// #   async fn search(&self, _: &Index, _: &Search) -> laravel::Result<Hits> { Ok(Hits::new(Vec::new(), 0)) }
/// #   async fn flush(&self, _: &Index) -> laravel::Result<()> { Ok(()) }
/// #   async fn sync_index(&self, _: &Index) -> laravel::Result<()> { Ok(()) }
/// #   async fn delete_index(&self, _: &str) -> laravel::Result<bool> { Ok(false) }
///     // The other methods...
/// }
///
/// Application::configure().with_services(|app| {
///     app.search().extend("algolia", |_app, definition| async move {
///         let settings = definition.settings::<AlgoliaSettings>()?;
///         Ok(Algolia { app_id: settings.app_id.clone() })
///     });
/// });
/// ```
#[derive(Default)]
pub struct Drivers {
    factories: HashMap<String, Factory>,
    embedder: Option<Embedder>,
}

impl fmt::Debug for Drivers {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<_> = self.factories.keys().collect();
        names.sort();
        formatter
            .debug_struct("Drivers")
            .field("drivers", &names)
            .field("embedder", &self.embedder.is_some())
            .finish()
    }
}

impl Drivers {
    /// Register an engine factory under a case-insensitive driver name. A later registration of
    /// the same name replaces the earlier one.
    ///
    /// The factory receives the container, which has the final configuration, and the
    /// [`EngineDefinition`] with the engine's settings. It runs once, on the application's first
    /// search or sync. If it fails, that search or sync fails, and the next one calls it again.
    pub fn extend<E, F, Fut>(&mut self, name: &str, factory: F) -> &mut Self
    where
        E: Engine,
        F: Fn(Container, EngineDefinition) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<E>> + Send + 'static,
    {
        self.factories.insert(
            name.to_ascii_lowercase(),
            Arc::new(move |app, definition| {
                let engine = factory(app, definition);
                Box::pin(async move { Ok(Arc::new(engine.await?) as Arc<dyn ErasedEngine>) })
            }),
        );
        self
    }

    /// Register the embedder, which turns text into embeddings for semantic and hybrid searches.
    /// A later registration replaces the earlier one.
    ///
    /// Laravel calls it with at most 100 texts at a time, in the application's context, when it
    /// syncs a model that declares embeddings and when a semantic or hybrid search runs, except
    /// on the `discard` engine, which embeds nothing. It returns one embedding for each text, in
    /// order, each with the dimensions of the model's
    /// `#[model(searchable(embedding(dimensions = N)))]`:
    ///
    /// ```
    /// use laravel::Application;
    /// use laravel::db::Vector;
    ///
    /// Application::configure().with_services(|app| {
    ///     app.search().embed_with(|texts: Vec<String>| async move {
    ///         // Ask your embedding provider for one embedding of each text...
    ///         Ok(texts.iter().map(|_| Vector::from(vec![0.0; 1536])).collect())
    ///     });
    /// });
    /// ```
    pub fn embed_with<F, Fut>(&mut self, embedder: F) -> &mut Self
    where
        F: Fn(Vec<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<Vector>>> + Send + 'static,
    {
        self.embedder = Some(Embedder::new(embedder));
        self
    }
}

/// Check that a custom engine's driver is registered, and hold the drivers until the first search
/// or sync creates the engine.
///
/// # Errors
///
/// Fails when the configured engine names a driver that isn't registered.
pub fn engines(drivers: Drivers, settings: &Settings) -> Result<Engines> {
    if let EngineConfig::Custom(engine) = &settings.engine
        && !drivers.factories.contains_key(&engine.driver.to_ascii_lowercase())
    {
        return Err(crate::error::fail(format!(
            "`SEARCH_ENGINE` is set to `{driver}`, which isn't a search engine: use `database`, `discard`, \
             `meilisearch`, `turbopuffer`, `typesense`, or an engine registered with \
             `app.search().extend(\"{driver}\", ..)`",
            driver = engine.driver
        )));
    }

    Ok(Engines {
        factories: drivers.factories,
        embedder: drivers.embedder,
        engine: tokio::sync::OnceCell::new(),
    })
}

/// The application's engine, created on first use, and its embedder.
pub struct Engines {
    factories: HashMap<String, Factory>,
    embedder: Option<Embedder>,
    engine: tokio::sync::OnceCell<Option<Arc<dyn ErasedEngine>>>,
}

impl fmt::Debug for Engines {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Engines").finish_non_exhaustive()
    }
}

impl Engines {
    pub(crate) fn embedder(&self) -> Option<Embedder> {
        self.embedder.clone()
    }

    async fn get(&self, context: &Context) -> Result<Option<Arc<dyn ErasedEngine>>> {
        let engine = self.engine.get_or_try_init(|| self.create(context)).await?;

        Ok(engine.clone())
    }

    /// The configured engine, or `None` for the `database` engine.
    async fn create(&self, context: &Context) -> Result<Option<Arc<dyn ErasedEngine>>> {
        let config = context.config().get::<Settings>().cloned().unwrap_or_default().engine;
        let engine: Arc<dyn ErasedEngine> = match &config {
            EngineConfig::Database => return Ok(None),
            EngineConfig::Meilisearch(settings) => Arc::new(super::engines::Meilisearch::new(settings.clone())),
            EngineConfig::Typesense(settings) => Arc::new(super::engines::Typesense::new(settings.clone())?),
            EngineConfig::Turbopuffer(settings) => Arc::new(super::engines::Turbopuffer::new(settings.clone())?),
            EngineConfig::Discard => Arc::new(super::engines::Discard),
            EngineConfig::Custom(CustomEngine { driver, .. }) => {
                let factory = self
                    .factories
                    .get(&driver.to_ascii_lowercase())
                    .ok_or_else(|| crate::error::fail(format!("search engine `{driver}` isn't registered")))?;
                let definition = EngineDefinition { config: config.clone() };
                factory(context.services().container(), definition).await?
            }
        };

        Ok(Some(engine))
    }
}

/// The configuration of the engine that a driver's factory creates.
#[derive(Debug, Clone)]
pub struct EngineDefinition {
    config: EngineConfig,
}

impl EngineDefinition {
    /// The engine's configuration, such as a built-in engine's settings.
    #[must_use]
    pub const fn config(&self) -> &EngineConfig {
        &self.config
    }

    /// The engine's own settings, given with
    /// [`CustomEngine::settings`](crate::config::search::CustomEngine::settings), as the driver's
    /// own type.
    ///
    /// # Errors
    ///
    /// Fails when the engine wasn't given settings, or when they have another type.
    pub fn settings<T: 'static>(&self) -> Result<&T> {
        let settings = match &self.config {
            EngineConfig::Custom(CustomEngine { settings, .. }) => settings.as_ref(),
            _ => None,
        };

        DriverSettings::downcast(settings, format_args!("search engine `{}`", self.config.driver()))
    }
}

/// The `database` engine, which runs a search as a query of the model's table.
pub(crate) mod database {
    use crate::Result;
    use crate::db::{self, Builder, BuilderInternals as _, Condition, Driver, ExprInternals as _, Order, col};

    use super::super::Searchable;
    use super::super::index::{EMBEDDING_COLUMN, Index, Text};
    use super::Search;

    /// The query that answers `search`: `base` with the text conditions, the filters, and the
    /// orders, which the database runs as they are. Without an order, the rows whose full-text
    /// fields match best come first on PostgreSQL, MySQL, and MariaDB, then the newest keys.
    ///
    /// A document struct's fields that aren't model columns aren't matched as text, and a filter
    /// or an order on one fails.
    pub(crate) fn query<M: Searchable>(
        base: Builder<M>,
        index: &Index,
        filters: &[Condition],
        orders: &[Order],
        search: &Search,
    ) -> Result<Builder<M>> {
        let is_column = |name: &str| name == index.key || M::META.columns.iter().any(|column| column.name == name);
        let mut referenced = search
            .filters
            .iter()
            .map(|filter| filter.field.as_str())
            .chain(search.sort.iter().map(|sort| sort.field.as_str()));
        if let Some(field) = referenced.find(|field| !is_column(field)) {
            return Err(crate::error::fail(format!(
                "the `database` engine can't filter or order a search of `{}` by `{field}`, because `{field}` is a \
                 field of the search document and not a column of `{}`; set `SEARCH_ENGINE` to an engine with an \
                 index, or use a column",
                M::META.name,
                M::META.table
            )));
        }

        let fields: Vec<_> = index
            .fields
            .iter()
            .filter(|field| field.text.is_some() && is_column(field.name))
            .collect();
        if fields.is_empty() {
            return Err(crate::error::fail(format!(
                "`{}` has no column that a search matches as text; mark one with `#[search]`, \
                 `#[search(prefix)]`, or `#[search(full_text)]`",
                M::META.name
            )));
        }
        // SQLite has no full-text index, so it matches a full-text field as it matches `#[search]`...
        let driver = base.driver()?;
        let indexes_full_text = driver != Driver::Sqlite;
        let column = |name: &str| col(format!("{}.{name}", M::META.table));
        let terms = search.terms.trim();
        // A row matches when one of its text fields holds the whole terms, and blank...
        // terms match every row...
        let mut query = base;
        let mut relevance = None;
        let mut filtered_in_branches = false;
        if !terms.is_empty() {
            let mut matches: Vec<Condition> = Vec::new();
            let mut full_text = Vec::new();
            for field in fields {
                match field.text {
                    Some(Text::FullText) if indexes_full_text => full_text.push(column(field.name)),
                    Some(Text::Prefix) => matches.push(column(field.name).like_text("", terms, "%")),
                    _ => matches.push(column(field.name).like_text("%", terms, "%")),
                }
            }
            if !full_text.is_empty() {
                relevance = Some(db::search(full_text.clone(), terms));
            }
            if driver == Driver::Postgres && !full_text.is_empty() && !matches.is_empty() {
                // On PostgreSQL, ORing a full-text predicate with an unindexed `ILIKE` keeps the...
                // full-text GIN index unused and parses every row with `to_tsvector`. Unioning the...
                // filtered keys lets each branch use its own indexes, pushes filters into both...
                // scans, and spills cleanly on common terms...
                let filtered = with_filters(query.clone().unordered(), filters);
                let key = M::META.key.expr();
                let like_keys = filtered
                    .clone()
                    .filter(db::any(matches))
                    .untyped()
                    .select([key.clone()]);
                let full_text_keys = filtered
                    .filter(db::search(full_text, terms))
                    .untyped()
                    .select([key.clone()]);
                query = query.filter(key.is_in(db::union([like_keys, full_text_keys])));
                filtered_in_branches = true;
            } else {
                if !full_text.is_empty() {
                    matches.push(db::search(full_text, terms).into());
                }
                query = query.filter(db::any(matches));
            }
        }

        if !filtered_in_branches {
            query = with_filters(query, filters);
        }
        for order in orders {
            query = query.order_by(order.clone());
        }
        if orders.is_empty()
            && let Some(relevance) = relevance
        {
            query = query.order_by(relevance);
        }
        query = query.order_by(M::META.key.expr().desc());
        if let Some(limit) = search.limit {
            query = query.offset(search.offset).limit(limit);
        }

        Ok(query)
    }

    /// The query of a semantic search on the database: `base` with the filters, keeping the rows
    /// whose embedding is at least `min_similarity` to `vector`, most similar first and then the
    /// newest keys, in `search`'s window.
    pub(crate) fn semantic<M: Searchable>(
        base: Builder<M>,
        filters: &[Condition],
        vector: &[f32],
        min_similarity: f64,
        search: &Search,
    ) -> Builder<M> {
        let mut query = with_filters(base, filters)
            .similar_to(
                col(format!("{}.{EMBEDDING_COLUMN}", M::META.table)),
                vector,
                min_similarity,
            )
            .order_by(M::META.key.expr().desc());
        if let Some(limit) = search.limit {
            query = query.offset(search.offset).limit(limit);
        }

        query
    }

    fn with_filters<M>(query: Builder<M>, filters: &[Condition]) -> Builder<M> {
        filters.iter().fold(query, |query, filter| query.filter(filter.clone()))
    }

    /// Fail unless the database of `base` compares vectors, for a search of `M` as `what`
    /// describes.
    pub(crate) fn compares_vectors<M: Searchable>(base: &Builder<M>, what: &str) -> Result<()> {
        let database = match base.driver()? {
            Driver::RedDb | Driver::Postgres | Driver::MariaDb => return Ok(()),
            Driver::MySql => "MySQL",
            Driver::Sqlite => "SQLite",
        };

        Err(crate::error::fail(format!(
            "the `database` engine runs a {what} of `{}` on PostgreSQL with pgvector and on MariaDB 11.7 or later, \
             but the database is {database}; use one of them, or set `SEARCH_ENGINE` to an engine that keeps an \
             index",
            M::META.name
        )))
    }
}
