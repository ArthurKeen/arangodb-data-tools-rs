//! The [`ArangoClient`] and its builder.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use arangodb_tools_core::config::{AuthConfig, ConnectionConfig, TlsConfig};
use arangodb_tools_core::{retry, Error, ErrorContext, Result, RetryPolicy, Secret};
use bytes::Bytes;
use reqwest::{Method, RequestBuilder};

use crate::auth;
use crate::collection::{CollectionCount, CollectionInfo, CollectionKind};
use crate::cursor::{CursorBatch, CursorRequest};
use crate::import::{ImportOptions, ImportResult};
use crate::replication::{DumpChunk, Inventory};
use crate::topology::{RoleResponse, ServerRole};
use crate::version::VersionInfo;

/// An HTTP client for a single ArangoDB endpoint and database.
///
/// All requests are routed through a shared [`RetryPolicy`]. Construct one via
/// [`ArangoClient::builder`].
#[derive(Debug, Clone)]
pub struct ArangoClient {
    http: reqwest::Client,
    config: ConnectionConfig,
    retry: RetryPolicy,
    base: reqwest::Url,
    /// Cached bearer token for the JWT auth modes, shared across clones so a
    /// `with_database` sibling reuses the same login rather than re-minting.
    token: Arc<RwLock<Option<CachedToken>>>,
}

/// A bearer token together with the expiry this client believes it has.
#[derive(Debug, Clone)]
struct CachedToken {
    value: String,
    /// `None` means the token carried no readable `exp`.
    expires_at: Option<u64>,
}

impl ArangoClient {
    /// Starts building a client.
    #[must_use]
    pub fn builder() -> ArangoClientBuilder {
        ArangoClientBuilder::new()
    }

    /// The target database name.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.config.database
    }

    /// Returns a new `ArangoClient` scoped to `database` but reusing the same
    /// transport, auth, and retry policy. This is a cheap clone-like helper
    /// used by multi-database operations.
    #[must_use]
    pub fn with_database(&self, database: impl Into<String>) -> ArangoClient {
        let mut cfg = self.config.clone();
        cfg.database = database.into();
        ArangoClient {
            http: self.http.clone(),
            config: cfg,
            retry: self.retry.clone(),
            base: self.base.clone(),
            token: Arc::clone(&self.token),
        }
    }

    /// Returns the list of databases accessible to the current credentials.
    /// This calls the server `/_api/database` endpoint on the `_system` DB
    /// (the endpoint used for listing/creating databases).
    pub async fn list_databases(&self) -> Result<Vec<String>> {
        let url = self
            .base
            .join("/_db/_system/_api/database")
            .map_err(|err| Error::config(format!("invalid database list URL: {err}")))?;

        let payload = retry(&self.retry, || {
            let url = url.clone();
            async move {
                let request = self.apply_auth(self.http.request(Method::GET, url)).await?;
                let response = request.send().await.map_err(map_reqwest_error)?;
                let status = response.status();
                let body = response.bytes().await.map_err(map_reqwest_error)?;
                if status.is_success() {
                    Ok(body.to_vec())
                } else {
                    Err(http_error(status, body.as_ref()))
                }
            }
        })
        .await?;

        let v: serde_json::Value = serde_json::from_slice(&payload)?;
        if let Some(arr) = v.get("result").and_then(|r| r.as_array()) {
            let names = arr
                .iter()
                .filter_map(|x| x.as_str().map(|s| s.to_string()))
                .collect();
            return Ok(names);
        }
        if let Some(arr) = v.as_array() {
            let names = arr
                .iter()
                .filter_map(|x| x.as_str().map(|s| s.to_string()))
                .collect();
            return Ok(names);
        }
        Err(Error::config("unexpected response from /_api/database"))
    }

    /// Fetches server version information via `/_api/version`.
    ///
    /// # Errors
    /// Returns an error if the request fails after retries or the response
    /// cannot be parsed.
    pub async fn version(&self) -> Result<VersionInfo> {
        let body = self.execute(Method::GET, "/_api/version", None).await?;
        Ok(serde_json::from_slice::<VersionInfo>(&body)?)
    }

    /// Reports the deployment role of the server behind this endpoint, via
    /// `/_admin/server/role`.
    ///
    /// Used to detect a cluster deployment before starting work whose MVP code
    /// path is single-server only (PRD §8.4). The request is **not**
    /// database-scoped, so it works before the target database exists.
    ///
    /// # Errors
    /// Returns an error if the request fails after retries or the response
    /// cannot be parsed. Callers should treat a failed probe as inconclusive
    /// rather than as proof of a single server.
    pub async fn server_role(&self) -> Result<ServerRole> {
        let url = self
            .base
            .join("/_admin/server/role")
            .map_err(|err| Error::config(format!("invalid server role URL: {err}")))?;

        let payload = retry(&self.retry, || {
            let url = url.clone();
            async move {
                let request = self.apply_auth(self.http.request(Method::GET, url)).await?;
                let response = request.send().await.map_err(map_reqwest_error)?;
                let status = response.status();
                let body = response.bytes().await.map_err(map_reqwest_error)?;
                if status.is_success() {
                    Ok(body.to_vec())
                } else {
                    Err(http_error(status, body.as_ref()))
                }
            }
        })
        .await?;

        let parsed: RoleResponse = serde_json::from_slice(&payload)?;
        Ok(ServerRole::parse(&parsed.role))
    }

    /// Imports a newline-delimited JSON (JSONL) batch via `POST /_api/import`.
    ///
    /// `body` must contain one JSON document per line (`type=documents`). The
    /// request goes through the client retry policy; a retried send may
    /// re-import documents from a partially applied attempt, so delivery is
    /// at-least-once (PRD §8.2).
    ///
    /// # Errors
    /// Returns [`Error::Config`] if `options.collection` is empty, or an error
    /// if the request fails after retries or the response cannot be parsed.
    pub async fn import_documents(
        &self,
        options: &ImportOptions,
        body: Bytes,
    ) -> Result<ImportResult> {
        if options.collection.is_empty() {
            return Err(Error::config("import requires a collection name"));
        }

        let mut url = self.url_for("/_api/import")?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("collection", &options.collection);
            query.append_pair("type", "documents");
            query.append_pair("onDuplicate", options.on_duplicate.as_query_value());
            if options.wait_for_sync {
                query.append_pair("waitForSync", "true");
            }
            if options.complete {
                query.append_pair("complete", "true");
            }
            if options.details {
                query.append_pair("details", "true");
            }
            if options.overwrite {
                query.append_pair("overwrite", "true");
            }
            if let Some(prefix) = &options.from_prefix {
                query.append_pair("fromPrefix", prefix);
            }
            if let Some(prefix) = &options.to_prefix {
                query.append_pair("toPrefix", prefix);
            }
        }

        let payload = retry(&self.retry, || {
            self.send_body(
                Method::POST,
                url.clone(),
                "application/x-ndjson",
                body.clone(),
            )
        })
        .await?;
        Ok(serde_json::from_slice::<ImportResult>(&payload)?)
    }

    /// Fetches collection metadata, or `None` if the collection does not exist.
    ///
    /// # Errors
    /// Returns an error for failures other than a 404 (which maps to `None`).
    pub async fn collection_info(&self, name: &str) -> Result<Option<CollectionInfo>> {
        let path = format!("/_api/collection/{name}");
        match self.execute(Method::GET, &path, None).await {
            Ok(body) => Ok(Some(serde_json::from_slice::<CollectionInfo>(&body)?)),
            Err(Error::Http { status: 404, .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Opens an AQL cursor, returning the first batch.
    ///
    /// # Errors
    /// Returns an error if the query is rejected or the request fails.
    pub async fn cursor_open(&self, request: &CursorRequest) -> Result<CursorBatch> {
        let payload = serde_json::to_vec(request)?;
        let body = self
            .execute(Method::POST, "/_api/cursor", Some(&payload))
            .await?;
        Ok(serde_json::from_slice::<CursorBatch>(&body)?)
    }

    /// Fetches the next batch from an open cursor.
    ///
    /// # Errors
    /// Returns an error if the cursor is gone or the request fails.
    pub async fn cursor_next(&self, id: &str) -> Result<CursorBatch> {
        let path = format!("/_api/cursor/{id}");
        let body = self.execute(Method::PUT, &path, None).await?;
        Ok(serde_json::from_slice::<CursorBatch>(&body)?)
    }

    /// Disposes of an open cursor. Deleting an already-gone cursor is ignored.
    ///
    /// # Errors
    /// Returns an error for failures other than a 404.
    pub async fn cursor_delete(&self, id: &str) -> Result<()> {
        let path = format!("/_api/cursor/{id}");
        match self.execute(Method::DELETE, &path, None).await {
            Ok(_) => Ok(()),
            Err(Error::Http { status: 404, .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Creates a replication batch (a pinned snapshot) with the given TTL in
    /// seconds, returning its id. Keep it alive with
    /// [`ArangoClient::replication_batch_extend`] and release it with
    /// [`ArangoClient::replication_batch_delete`].
    ///
    /// # Errors
    /// Returns an error if the request fails or the response lacks an id.
    pub async fn replication_batch_create(&self, ttl_secs: u32) -> Result<String> {
        let payload = serde_json::to_vec(&serde_json::json!({ "ttl": ttl_secs }))?;
        let body = self
            .execute(Method::POST, "/_api/replication/batch", Some(&payload))
            .await?;
        let value: serde_json::Value = serde_json::from_slice(&body)?;
        value
            .get("id")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| Error::config("replication batch response missing id"))
    }

    /// Extends a replication batch's TTL (in seconds), keeping the snapshot
    /// alive for a long-running transfer.
    ///
    /// # Errors
    /// Returns an error if the batch is gone or the request fails.
    pub async fn replication_batch_extend(&self, id: &str, ttl_secs: u32) -> Result<()> {
        let payload = serde_json::to_vec(&serde_json::json!({ "ttl": ttl_secs }))?;
        let path = format!("/_api/replication/batch/{id}");
        self.execute(Method::PUT, &path, Some(&payload)).await?;
        Ok(())
    }

    /// Deletes a replication batch, releasing the snapshot. A missing batch is
    /// not an error.
    ///
    /// # Errors
    /// Returns an error for failures other than a 404.
    pub async fn replication_batch_delete(&self, id: &str) -> Result<()> {
        let path = format!("/_api/replication/batch/{id}");
        match self.execute(Method::DELETE, &path, None).await {
            Ok(_) => Ok(()),
            Err(Error::Http { status: 404, .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Retrieves the replication inventory for the connected database, pinned
    /// to `batch_id`.
    ///
    /// # Errors
    /// Returns an error if the request fails or the response cannot be parsed.
    pub async fn replication_inventory(
        &self,
        batch_id: &str,
        include_system: bool,
    ) -> Result<Inventory> {
        let path = format!(
            "/_api/replication/inventory?batchId={batch_id}&includeSystem={include_system}"
        );
        let body = self.execute(Method::GET, &path, None).await?;
        Ok(serde_json::from_slice::<Inventory>(&body)?)
    }

    /// Fetches one chunk of a collection's replication dump, starting after
    /// `from_tick` and returning up to roughly `chunk_size` bytes.
    ///
    /// Callers page by passing the previous chunk's `last_included_tick` as the
    /// next `from_tick` until `has_more` is false.
    ///
    /// # Errors
    /// Returns an error if the request fails after retries.
    pub async fn replication_dump_chunk(
        &self,
        collection: &str,
        batch_id: &str,
        from_tick: u64,
        chunk_size: u64,
    ) -> Result<DumpChunk> {
        let mut url = self.url_for("/_api/replication/dump")?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("collection", collection);
            query.append_pair("batchId", batch_id);
            query.append_pair("from", &from_tick.to_string());
            query.append_pair("chunkSize", &chunk_size.to_string());
        }

        retry(&self.retry, || {
            let url = url.clone();
            async move {
                let request = self.apply_auth(self.http.request(Method::GET, url)).await?;
                let response = request.send().await.map_err(map_reqwest_error)?;
                let status = response.status();
                let last_included_tick = header_u64(&response, "x-arango-replication-lastincluded");
                let has_more = header_bool(&response, "x-arango-replication-checkmore");
                let body = response.bytes().await.map_err(map_reqwest_error)?;
                if status.is_success() {
                    Ok(DumpChunk {
                        body,
                        last_included_tick,
                        has_more,
                    })
                } else {
                    Err(http_error(status, body.as_ref()))
                }
            }
        })
        .await
    }

    /// Recreates a collection from its replication `parameters` and `indexes`
    /// (as returned by [`ArangoClient::replication_inventory`]). With
    /// `overwrite`, an existing collection of the same name is replaced.
    ///
    /// # Errors
    /// Returns an error if the request fails.
    pub async fn restore_collection(
        &self,
        parameters: &serde_json::Value,
        indexes: &[serde_json::Value],
        overwrite: bool,
    ) -> Result<()> {
        let body = serde_json::to_vec(&serde_json::json!({
            "parameters": parameters,
            "indexes": indexes,
        }))?;
        let path = format!("/_api/replication/restore-collection?overwrite={overwrite}");
        self.execute(Method::PUT, &path, Some(&body)).await?;
        Ok(())
    }

    /// Restores documents into `collection` from a replication dump body
    /// (`{"type":2300,"data":…}` JSONL, as produced by
    /// [`ArangoClient::replication_dump_chunk`]).
    ///
    /// # Errors
    /// Returns an error if the request fails after retries.
    pub async fn restore_data(&self, collection: &str, body: Bytes) -> Result<()> {
        let mut url = self.url_for("/_api/replication/restore-data")?;
        url.query_pairs_mut().append_pair("collection", collection);
        retry(&self.retry, || {
            self.send_body(Method::PUT, url.clone(), "application/json", body.clone())
        })
        .await?;
        Ok(())
    }

    /// Creates a database (idempotent: an existing database is not an error).
    /// Always targets `_system`, regardless of the client's configured
    /// database.
    ///
    /// # Errors
    /// Returns an error for failures other than a 409 (already exists).
    pub async fn create_database(&self, name: &str) -> Result<()> {
        let body = serde_json::to_vec(&serde_json::json!({ "name": name }))?;
        let url = self
            .base
            .join("/_db/_system/_api/database")
            .map_err(|err| Error::config(format!("invalid database URL: {err}")))?;
        match retry(&self.retry, || {
            self.send_body(
                Method::POST,
                url.clone(),
                "application/json",
                Bytes::from(body.clone()),
            )
        })
        .await
        {
            Ok(_) => Ok(()),
            Err(Error::Http { status: 409, .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Returns the number of documents in a collection.
    ///
    /// # Errors
    /// Returns an error if the collection does not exist or the request fails.
    pub async fn collection_count(&self, name: &str) -> Result<u64> {
        let path = format!("/_api/collection/{name}/count");
        let body = self.execute(Method::GET, &path, None).await?;
        let parsed: CollectionCount = serde_json::from_slice(&body)?;
        Ok(parsed.count)
    }

    /// Creates an index on `collection` from a definition (e.g.
    /// `{"type":"persistent","fields":["v"]}`).
    ///
    /// # Errors
    /// Returns an error if the request fails.
    pub async fn create_index(
        &self,
        collection: &str,
        definition: &serde_json::Value,
    ) -> Result<()> {
        let mut url = self.url_for("/_api/index")?;
        url.query_pairs_mut().append_pair("collection", collection);
        let body = Bytes::from(serde_json::to_vec(definition)?);
        retry(&self.retry, || {
            self.send_body(Method::POST, url.clone(), "application/json", body.clone())
        })
        .await?;
        Ok(())
    }

    /// Drops a database, ignoring a 404 so the call is idempotent.
    ///
    /// Always issued against `_system`, which is the only database from which
    /// databases may be dropped.
    ///
    /// # Errors
    /// Returns an error if the request fails for any reason other than the
    /// database being absent.
    pub async fn drop_database(&self, name: &str) -> Result<()> {
        let url = self
            .base
            .join(&format!("/_db/_system/_api/database/{name}"))
            .map_err(|err| Error::config(format!("invalid database URL: {err}")))?;
        let request = self
            .apply_auth(self.http.request(Method::DELETE, url))
            .await?;
        let response = request.send().await.map_err(map_reqwest_error)?;
        let status = response.status();
        let payload = response.bytes().await.map_err(map_reqwest_error)?;
        if status.is_success() || status.as_u16() == 404 {
            return Ok(());
        }
        Err(http_error(status, payload.as_ref()))
    }

    /// Creates a named graph from its edge definitions.
    ///
    /// Verified against ArangoDB 3.12: the server **creates any collection
    /// named in the definitions that does not yet exist**, so a graph can be
    /// declared before its data is loaded. An existing graph of the same name
    /// is refused with 409 / error 1925.
    ///
    /// # Errors
    /// Returns an error if the request fails, including when the graph already
    /// exists.
    pub async fn create_graph(&self, definition: &serde_json::Value) -> Result<()> {
        let payload = serde_json::to_vec(definition)?;
        self.execute(Method::POST, "/_api/gharial", Some(&payload))
            .await?;
        Ok(())
    }

    /// Drops a named graph, ignoring a 404 so the call is idempotent.
    ///
    /// `drop_collections` also removes the collections the graph referenced;
    /// without it they survive the graph, which is the server's default and
    /// the safe choice when the data was loaded separately.
    ///
    /// # Errors
    /// Returns an error if the request fails for any reason other than the
    /// graph being absent.
    pub async fn drop_graph(&self, name: &str, drop_collections: bool) -> Result<()> {
        let path = format!("/_api/gharial/{name}?dropCollections={drop_collections}");
        match self.execute(Method::DELETE, &path, None).await {
            Ok(_) => Ok(()),
            Err(Error::Http { status: 404, .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Creates a view from a definition as returned by the replication
    /// inventory.
    ///
    /// `id` and `globallyUniqueId` are stripped before the request. The server
    /// always assigns a fresh `id`, but it **honors a supplied
    /// `globallyUniqueId`** (verified on 3.12.4), so leaving one in would carry
    /// the source server's identifier onto a different deployment.
    ///
    /// Ordering matters and is the caller's responsibility: an `arangosearch`
    /// view whose links name a missing collection is refused with error 1203,
    /// and a `search-alias` view whose inverted index does not yet exist is
    /// refused with a 400.
    ///
    /// # Errors
    /// Returns an error if the request fails after retries.
    pub async fn create_view(&self, definition: &serde_json::Value) -> Result<()> {
        let mut body = definition.clone();
        if let Some(object) = body.as_object_mut() {
            object.remove("id");
            object.remove("globallyUniqueId");
        }
        let payload = serde_json::to_vec(&body)?;
        self.execute(Method::POST, "/_api/view", Some(&payload))
            .await?;
        Ok(())
    }

    /// Drops a view, ignoring a 404 so the call is idempotent.
    ///
    /// # Errors
    /// Returns an error if the request fails for any reason other than the
    /// view being absent.
    pub async fn drop_view(&self, name: &str) -> Result<()> {
        let path = format!("/_api/view/{name}");
        match self.execute(Method::DELETE, &path, None).await {
            Ok(_) => Ok(()),
            Err(Error::Http { status: 404, .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Removes every document from a collection, keeping its indexes and
    /// properties.
    ///
    /// # Errors
    /// Returns an error if the collection does not exist or the request fails.
    pub async fn truncate_collection(&self, name: &str) -> Result<()> {
        let path = format!("/_api/collection/{name}/truncate");
        self.execute(Method::PUT, &path, None).await?;
        Ok(())
    }

    /// Drops a collection.
    ///
    /// # Errors
    /// Returns an error if the collection does not exist or the request fails.
    pub async fn drop_collection(&self, name: &str) -> Result<()> {
        let path = format!("/_api/collection/{name}");
        self.execute(Method::DELETE, &path, None).await?;
        Ok(())
    }

    /// Creates a collection of the given `kind`.
    ///
    /// # Errors
    /// Returns an error if the request fails (including a 409 if the collection
    /// already exists).
    pub async fn create_collection(&self, name: &str, kind: CollectionKind) -> Result<()> {
        let body = serde_json::json!({ "name": name, "type": kind.type_id() });
        let payload = serde_json::to_vec(&body)?;
        self.execute(Method::POST, "/_api/collection", Some(&payload))
            .await?;
        Ok(())
    }

    /// Ensures a collection named `name` of `kind` exists, creating it if
    /// absent. If it already exists with a different kind, returns an error
    /// rather than silently importing into the wrong collection type.
    ///
    /// # Errors
    /// Returns [`Error::Config`] on a kind mismatch, or a transport/HTTP error.
    pub async fn ensure_collection(&self, name: &str, kind: CollectionKind) -> Result<()> {
        if let Some(info) = self.collection_info(name).await? {
            return match info.kind() {
                Some(existing) if existing == kind => Ok(()),
                Some(existing) => Err(Error::config(format!(
                    "collection '{name}' already exists as {existing:?}, but {kind:?} was requested"
                ))),
                None => Err(Error::config(format!(
                    "collection '{name}' already exists with an unsupported type"
                ))),
            };
        }
        self.create_collection(name, kind).await
    }

    /// Builds the absolute, database-scoped URL for an API path.
    fn url_for(&self, path: &str) -> Result<reqwest::Url> {
        let scoped = format!("/_db/{}{}", self.config.database, path);
        self.base
            .join(&scoped)
            .map_err(|err| Error::config(format!("invalid request URL '{scoped}': {err}")))
    }

    /// Applies the configured authentication to a request, obtaining or
    /// refreshing a JWT first when the auth mode calls for one.
    ///
    /// # Errors
    /// Returns an error if a JWT could not be minted or a login failed.
    async fn apply_auth(&self, request: RequestBuilder) -> Result<RequestBuilder> {
        Ok(match &self.config.auth {
            AuthConfig::None => request,
            AuthConfig::Basic { username, password } => {
                request.basic_auth(username, Some(password.expose()))
            }
            AuthConfig::Bearer { token } => request.bearer_auth(token.expose()),
            AuthConfig::JwtSecret { .. } | AuthConfig::JwtLogin { .. } => {
                request.bearer_auth(self.bearer_token().await?)
            }
        })
    }

    /// Turns a bare 401 into an explanation of what is actually wrong.
    ///
    /// A rejected JWT is the single most confusing failure in ArangoDB tooling:
    /// the server answers "not authorized" identically whether the secret is
    /// wrong, the claims are malformed, or the user lacks rights. Having just
    /// refreshed and been refused again, the client knows the credential itself
    /// is at fault and says so, naming the mode in use.
    fn explain_auth_failure(&self, error: Error) -> Error {
        if !is_unauthorized(&error) {
            return error;
        }
        let hint = match &self.config.auth {
            AuthConfig::JwtSecret { .. } => {
                "the JWT secret was rejected. It must match the server's \
                 --server.jwt-secret-keyfile byte for byte — a trailing newline in the \
                 secret file is the usual cause (this client already trims one). Confirm \
                 with: curl -H \"Authorization: bearer <token>\" <endpoint>/_api/version"
            }
            AuthConfig::JwtLogin { .. } => {
                "the login at POST /_open/auth succeeded earlier but the token was then \
                 refused. The user may lack rights on this database, or the server's JWT \
                 secret may have been rotated mid-run"
            }
            _ => return error,
        };
        // Use the inner message, not Display, which already prefixes "HTTP 401:".
        let detail = match &error {
            Error::Http { message, .. } => message.clone(),
            other => other.to_string(),
        };
        Error::http(401, format!("{detail}. Hint: {hint}"), ErrorContext::new())
    }

    /// Whether this client can obtain a fresh token by itself. A caller-supplied
    /// `Bearer` token cannot be re-obtained, so a 401 under that mode is final.
    fn can_refresh_token(&self) -> bool {
        matches!(
            self.config.auth,
            AuthConfig::JwtSecret { .. } | AuthConfig::JwtLogin { .. }
        )
    }

    /// Returns a usable bearer token, minting or logging in when the cache is
    /// empty or the cached token is at or near its expiry.
    async fn bearer_token(&self) -> Result<String> {
        if let Some(cached) = self.cached_token() {
            if !auth::is_expiring(cached.expires_at) {
                return Ok(cached.value);
            }
        }

        let token = match &self.config.auth {
            AuthConfig::JwtSecret { secret } => auth::mint_superuser_jwt(secret.expose())?,
            AuthConfig::JwtLogin { username, password } => {
                self.login(username, password.expose()).await?
            }
            // Unreachable: only the JWT modes reach this path.
            _ => return Err(Error::config("no JWT credentials configured")),
        };

        let expires_at = auth::token_expiry(&token);
        self.store_token(CachedToken {
            value: token.clone(),
            expires_at,
        });
        Ok(token)
    }

    /// Reads the cached token, never holding the lock across an await.
    fn cached_token(&self) -> Option<CachedToken> {
        self.token
            .read()
            .ok()
            .and_then(|guard| guard.as_ref().cloned())
    }

    /// Replaces the cached token.
    fn store_token(&self, token: CachedToken) {
        if let Ok(mut guard) = self.token.write() {
            *guard = Some(token);
        }
    }

    /// Drops the cached token so the next request obtains a fresh one.
    fn invalidate_token(&self) {
        if let Ok(mut guard) = self.token.write() {
            *guard = None;
        }
    }

    /// Exchanges a username and password for a user JWT at `/_open/auth`.
    ///
    /// The returned token carries the server's chosen lifetime — one hour on
    /// ArangoDB 3.12 — which is why [`bearer_token`](Self::bearer_token)
    /// refreshes rather than caching it indefinitely.
    async fn login(&self, username: &str, password: &str) -> Result<String> {
        let url = self
            .base
            .join("/_open/auth")
            .map_err(|err| Error::config(format!("invalid login URL for this endpoint: {err}")))?;
        let body = serde_json::to_vec(&serde_json::json!({
            "username": username,
            "password": password,
        }))?;

        let response = self
            .http
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(map_reqwest_error)?;

        let status = response.status();
        let payload = response.bytes().await.map_err(map_reqwest_error)?;
        if !status.is_success() {
            let detail =
                arango_error_message(payload.as_ref()).unwrap_or_else(|| status.to_string());
            return Err(Error::http(
                status.as_u16(),
                format!(
                    "JWT login failed for user '{username}' at /_open/auth: {detail}. \
                     Check the username and password; this endpoint does not accept a \
                     JWT secret (use --jwt-secret-file for that)."
                ),
                ErrorContext::new(),
            ));
        }

        serde_json::from_slice::<serde_json::Value>(&payload)
            .ok()
            .and_then(|v| v.get("jwt").and_then(|j| j.as_str().map(str::to_string)))
            .ok_or_else(|| Error::config("POST /_open/auth succeeded but returned no 'jwt' field"))
    }

    /// Executes a request with retries, returning the response body on success.
    async fn execute(&self, method: Method, path: &str, body: Option<&[u8]>) -> Result<Vec<u8>> {
        retry(&self.retry, || self.send_request(&method, path, body)).await
    }

    /// Performs a single request attempt with a body against a prebuilt URL.
    async fn send_body(
        &self,
        method: Method,
        url: reqwest::Url,
        content_type: &'static str,
        body: Bytes,
    ) -> Result<Vec<u8>> {
        match self
            .attempt_body(&method, &url, content_type, body.clone())
            .await
        {
            Err(err) if is_unauthorized(&err) && self.can_refresh_token() => {
                // The token lapsed or was revoked mid-run. Re-authenticate once
                // and retry; a second 401 is a real credential failure.
                self.invalidate_token();
                self.attempt_body(&method, &url, content_type, body)
                    .await
                    .map_err(|err| self.explain_auth_failure(err))
            }
            other => other,
        }
    }

    /// One request attempt with a body, with auth applied.
    async fn attempt_body(
        &self,
        method: &Method,
        url: &reqwest::Url,
        content_type: &'static str,
        body: Bytes,
    ) -> Result<Vec<u8>> {
        let mut request = self
            .apply_auth(self.http.request(method.clone(), url.clone()))
            .await?;
        request = request.header(reqwest::header::CONTENT_TYPE, content_type);
        request = request.body(body);

        let response = request.send().await.map_err(map_reqwest_error)?;
        let status = response.status();
        let payload = response.bytes().await.map_err(map_reqwest_error)?;

        if status.is_success() {
            return Ok(payload.to_vec());
        }

        Err(http_error(status, payload.as_ref()))
    }

    /// Performs a single HTTP request attempt.
    async fn send_request(
        &self,
        method: &Method,
        path: &str,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>> {
        match self.attempt_request(method, path, body).await {
            Err(err) if is_unauthorized(&err) && self.can_refresh_token() => {
                // See `send_body`: refresh once, then treat a 401 as terminal.
                self.invalidate_token();
                self.attempt_request(method, path, body)
                    .await
                    .map_err(|err| self.explain_auth_failure(err))
            }
            other => other,
        }
    }

    /// One request attempt against a database-scoped path, with auth applied.
    async fn attempt_request(
        &self,
        method: &Method,
        path: &str,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>> {
        let url = self.url_for(path)?;
        let mut request = self
            .apply_auth(self.http.request(method.clone(), url))
            .await?;
        if let Some(payload) = body {
            request = request.header(reqwest::header::CONTENT_TYPE, "application/json");
            request = request.body(payload.to_vec());
        }

        let response = request.send().await.map_err(map_reqwest_error)?;
        let status = response.status();
        let payload = response.bytes().await.map_err(map_reqwest_error)?;

        if status.is_success() {
            return Ok(payload.to_vec());
        }

        Err(http_error(status, payload.as_ref()))
    }
}

/// A builder for [`ArangoClient`].
#[derive(Debug, Clone)]
pub struct ArangoClientBuilder {
    config: ConnectionConfig,
    retry: RetryPolicy,
}

impl ArangoClientBuilder {
    fn new() -> Self {
        Self {
            config: ConnectionConfig::default(),
            retry: RetryPolicy::default(),
        }
    }

    /// Sets the base endpoint URL (e.g. `http://localhost:8529`).
    #[must_use]
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.config.endpoint = endpoint.into();
        self
    }

    /// Sets the target database.
    #[must_use]
    pub fn database(mut self, database: impl Into<String>) -> Self {
        self.config.database = database.into();
        self
    }

    /// Uses HTTP basic authentication.
    #[must_use]
    pub fn basic_auth(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.config.auth = AuthConfig::Basic {
            username: username.into(),
            password: Secret::new(password.into()),
        };
        self
    }

    /// Mints a **superuser** JWT from the server's JWT secret, the equivalent
    /// of ArangoDB's `--server.jwt-secret-keyfile`.
    ///
    /// The client signs a short-lived token itself and re-mints it as needed,
    /// so this mode cannot expire mid-operation. The secret is the raw contents
    /// of the server's JWT secret file.
    #[must_use]
    pub fn jwt_secret(mut self, secret: impl Into<String>) -> Self {
        self.config.auth = AuthConfig::JwtSecret {
            secret: Secret::new(secret.into()),
        };
        self
    }

    /// Authenticates by logging in at `POST /_open/auth` and using the returned
    /// user JWT.
    ///
    /// The server chooses the token lifetime (one hour on ArangoDB 3.12); the
    /// client re-authenticates as it nears expiry and after any 401.
    #[must_use]
    pub fn jwt_login(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.config.auth = AuthConfig::JwtLogin {
            username: username.into(),
            password: Secret::new(password.into()),
        };
        self
    }

    /// Uses JWT/bearer-token authentication with a token you already hold.
    #[must_use]
    pub fn bearer_auth(mut self, token: impl Into<String>) -> Self {
        self.config.auth = AuthConfig::Bearer {
            token: Secret::new(token.into()),
        };
        self
    }

    /// Replaces the TLS configuration.
    #[must_use]
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.config.tls = tls;
        self
    }

    /// Disables TLS certificate verification (development only).
    #[must_use]
    pub fn insecure(mut self, insecure: bool) -> Self {
        self.config.tls.verify_certificates = !insecure;
        self
    }

    /// Sets the per-request timeout.
    #[must_use]
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.config.request_timeout = timeout;
        self
    }

    /// Sets the connection-establishment timeout.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.config.connect_timeout = timeout;
        self
    }

    /// Replaces the retry policy.
    #[must_use]
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    /// Builds the client.
    ///
    /// # Errors
    /// Returns [`Error::Config`] if the endpoint URL is invalid, the CA file
    /// cannot be read, or the HTTP client cannot be constructed.
    pub fn build(self) -> Result<ArangoClient> {
        let endpoint = &self.config.endpoint;
        let base = reqwest::Url::parse(endpoint)
            .map_err(|err| Error::config(format!("invalid endpoint '{endpoint}': {err}")))?;

        let mut builder = reqwest::Client::builder()
            .connect_timeout(self.config.connect_timeout)
            .timeout(self.config.request_timeout);

        if !self.config.tls.verify_certificates {
            builder = builder.danger_accept_invalid_certs(true);
        }
        if let Some(ca_file) = &self.config.tls.ca_file {
            let pem = std::fs::read(ca_file)
                .map_err(|err| Error::config(format!("cannot read CA file: {err}")))?;
            let certificate = reqwest::Certificate::from_pem(&pem)
                .map_err(|err| Error::config(format!("invalid CA certificate: {err}")))?;
            builder = builder.add_root_certificate(certificate);
        }

        let http = builder
            .build()
            .map_err(|err| Error::config(format!("failed to build HTTP client: {err}")))?;

        Ok(ArangoClient {
            http,
            config: self.config,
            retry: self.retry,
            base,
            token: Arc::new(RwLock::new(None)),
        })
    }
}

/// Maps a `reqwest` transport error into the shared error type.
///
/// Transport-level failures are reported as [`Error::Connection`] so the retry
/// policy treats them as retryable.
fn map_reqwest_error(err: reqwest::Error) -> Error {
    if err.is_timeout() {
        Error::connection(format!("request timed out: {err}"))
    } else if err.is_connect() {
        Error::connection(format!("could not connect: {err}"))
    } else {
        Error::connection(err.to_string())
    }
}

/// Reads a `u64` response header, defaulting to `0` when absent or unparsable.
fn header_u64(response: &reqwest::Response, name: &str) -> u64 {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

/// Reads a boolean response header (`"true"`), defaulting to `false`.
fn header_bool(response: &reqwest::Response, name: &str) -> bool {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// Builds an [`Error::Http`] for a failed response.
///
/// When the body is ArangoDB's `{"errorMessage": …}` envelope that message is
/// the error. When it is not — a proxy's HTML page, a load balancer's plain
/// text, an empty body — the previous behavior was to report only the status
/// line and discard the body, which left the one clue the caller had on the
/// floor. The raw body is attached as `server_response` instead (truncated;
/// PRD §10).
fn http_error(status: reqwest::StatusCode, body: &[u8]) -> Error {
    match arango_error_message(body) {
        Some(message) => Error::http(status.as_u16(), message, ErrorContext::new()),
        None => {
            let raw = String::from_utf8_lossy(body);
            Error::http(
                status.as_u16(),
                status.to_string(),
                ErrorContext::new().server_response_truncated(raw),
            )
        }
    }
}

/// Whether an error is an HTTP 401, the signal that a token must be refreshed.
fn is_unauthorized(error: &Error) -> bool {
    matches!(error, Error::Http { status, .. } if *status == 401)
}

/// Extracts ArangoDB's `errorMessage` field from a JSON error body, if present.
fn arango_error_message(body: &[u8]) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    value
        .get("errorMessage")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_client_with_valid_endpoint() {
        let client = ArangoClient::builder()
            .endpoint("http://localhost:8529")
            .database("mydb")
            .basic_auth("root", "secret")
            .build()
            .unwrap();
        assert_eq!(client.database(), "mydb");
    }

    #[test]
    fn rejects_invalid_endpoint() {
        let result = ArangoClient::builder().endpoint("not a url").build();
        assert!(result.is_err());
    }

    #[test]
    fn scopes_url_to_database() {
        let client = ArangoClient::builder()
            .endpoint("http://localhost:8529")
            .database("mydb")
            .build()
            .unwrap();
        let url = client.url_for("/_api/version").unwrap();
        assert_eq!(url.as_str(), "http://localhost:8529/_db/mydb/_api/version");
    }

    #[test]
    fn insecure_disables_verification() {
        let builder = ArangoClient::builder().insecure(true);
        assert!(!builder.config.tls.verify_certificates);
    }

    #[test]
    fn debug_output_does_not_leak_password() {
        let client = ArangoClient::builder()
            .endpoint("http://localhost:8529")
            .basic_auth("root", "hunter2")
            .build()
            .unwrap();
        assert!(!format!("{client:?}").contains("hunter2"));
    }

    /// Live check against an ArangoDB server. Runs only when `ARANGO_ENDPOINT`
    /// is set (the CI `test` job provides one); otherwise it is a no-op.
    #[tokio::test]
    async fn version_against_live_server() {
        let Ok(endpoint) = std::env::var("ARANGO_ENDPOINT") else {
            return;
        };
        let password = std::env::var("ARANGO_ROOT_PASSWORD").unwrap_or_default();
        let client = ArangoClient::builder()
            .endpoint(endpoint)
            .database("_system")
            .basic_auth("root", password)
            .build()
            .unwrap();

        let info = client.version().await.unwrap();
        assert_eq!(info.server, "arango");
        assert!(!info.version.is_empty());
    }
}
