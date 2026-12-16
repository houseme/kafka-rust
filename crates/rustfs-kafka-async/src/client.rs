//! Async Kafka client for metadata and connection management.

use std::time::Duration;

use rustfs_kafka::client::{
    ApiVersionCache, ApiVersionsResponseData, ConsumerGroupHeartbeatOptions,
    ConsumerGroupHeartbeatResponseData, CreateTopicsResponseData, DeleteTopicsResponseData,
    GetTelemetrySubscriptionsOptions, PushTelemetryOptions, PushTelemetryResponseData,
    SecurityConfig, ShareAcknowledgeOptions, ShareAcknowledgeResponseData, ShareFetchOptions,
    ShareFetchResponseData, ShareGroupHeartbeatOptions, ShareGroupHeartbeatResponseData,
    TelemetrySubscriptionsResponseData, TopicConfig, build_consumer_group_heartbeat_request,
    build_create_topics_protocol_request, build_delete_topics_protocol_request,
    build_get_telemetry_subscriptions_request, build_push_telemetry_request,
    build_share_acknowledge_request, build_share_fetch_request,
    build_share_group_heartbeat_request, convert_api_versions_response,
    convert_consumer_group_heartbeat_response, convert_create_topics_response,
    convert_delete_topics_response, convert_get_telemetry_subscriptions_response,
    convert_push_telemetry_response, convert_share_acknowledge_response,
    convert_share_fetch_response, convert_share_group_heartbeat_response,
};
use rustfs_kafka::error::{ConnectionError, Error, ProtocolError, Result};
use tokio::task::JoinSet;
use tracing::{debug, info};

use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, RequestHeader, StreamsGroupDescribeRequest,
    StreamsGroupDescribeResponse, StreamsGroupHeartbeatRequest, StreamsGroupHeartbeatResponse,
    StreamsGroupTopologyDescriptionUpdateRequest, StreamsGroupTopologyDescriptionUpdateResponse,
    UnregisterControllerRequest, UnregisterControllerResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};

use crate::connection::{AsyncConnection, AsyncConnectionPool};
use crate::wire::{encode_kp_request, get_kp_response};

/// An async Kafka client for bootstrap and connection management.
///
/// This lightweight client manages a pool of broker connections and is
/// intended to be used by other async wrappers (producer/consumer) to obtain
/// connections to brokers without imposing `Sync`/`'static` constraints on the
/// higher-level code. It will attempt to connect to the provided bootstrap
/// hosts on creation (unless the host list is empty), but will not continuously
/// maintain metadata. Callers can use [`Self::ensure_connected`] to trigger a
/// reconnection to bootstrap hosts when necessary.
pub struct AsyncKafkaClient {
    pool: AsyncConnectionPool,
    bootstrap_hosts: Vec<String>,
    client_id: String,
    security: Option<SecurityConfig>,
    correlation: i32,
    api_versions: ApiVersionCache,
}

#[derive(Clone, Copy)]
enum RequestVersionMode {
    Exact,
    Negotiated,
}

impl AsyncKafkaClient {
    /// Creates a new async client and connects to the bootstrap brokers.
    pub async fn new(hosts: Vec<String>) -> Result<Self> {
        Self::with_client_id_and_security(hosts, "rustfs-kafka-async".to_owned(), None).await
    }

    /// Creates a new async client with a specific client ID.
    ///
    /// Connects to the provided `hosts` concurrently and keeps the first
    /// successful connection. A nonempty list of unreachable hosts returns
    /// `Error::Connection(ConnectionError::NoHostReachable)`.
    pub async fn with_client_id(hosts: Vec<String>, client_id: String) -> Result<Self> {
        Self::with_client_id_and_security(hosts, client_id, None).await
    }

    /// Creates a new async client with optional TLS security.
    pub async fn with_client_id_and_security(
        hosts: Vec<String>,
        client_id: String,
        security: Option<SecurityConfig>,
    ) -> Result<Self> {
        let mut pool = AsyncConnectionPool::new_with_security(security.clone());
        let connected = connect_any_bootstrap(&mut pool, &hosts, security.as_ref()).await;

        if !connected && !hosts.is_empty() {
            return Err(Error::Connection(ConnectionError::NoHostReachable));
        }

        info!(
            "AsyncKafkaClient created with {} bootstrap hosts",
            hosts.len()
        );

        Ok(Self {
            pool,
            bootstrap_hosts: hosts,
            client_id,
            security,
            correlation: 0,
            api_versions: ApiVersionCache::new(),
        })
    }

    /// Returns the client ID.
    #[must_use]
    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Returns the bootstrap hosts.
    #[must_use]
    pub fn bootstrap_hosts(&self) -> &[String] {
        &self.bootstrap_hosts
    }

    /// Returns the configured optional security settings.
    #[must_use]
    pub fn security(&self) -> Option<&SecurityConfig> {
        self.security.as_ref()
    }

    /// Gets (or creates) a mutable reference to a connection for `host`.
    ///
    /// Opens and stores a new connection when the pool has no reusable stream
    /// for `host`. The returned reference is tied to the mutable borrow of `self`.
    pub async fn get_connection(&mut self, host: &str) -> Result<&mut AsyncConnection> {
        self.pool.get(host).await
    }

    /// Gets the list of currently connected hosts.
    ///
    /// This returns the host addresses for which there is an established
    /// connection in the internal pool. The returned `Vec<&str>` is a snapshot
    /// of the current keys and does not hold any borrow on `self` afterwards.
    #[must_use]
    pub fn connected_hosts(&self) -> Vec<&str> {
        self.pool.hosts()
    }

    /// Returns the effective API version for `api_key` on `host`.
    ///
    /// If this client has cached an `ApiVersions` response for the host, the
    /// sync crate's default version is clamped to the broker-advertised range.
    /// Otherwise this returns the sync crate's default fallback version.
    #[must_use]
    pub fn resolved_api_version(&self, host: &str, api_key: i16) -> i16 {
        self.api_versions.get_or_fallback(host, api_key)
    }

    /// Ensures the client has at least one active connection.
    ///
    /// If the client was created with bootstrap hosts and the internal pool has
    /// no reusable connection, this attempts to reconnect to its bootstrap hosts.
    /// It is a no-op when `bootstrap_hosts` is empty
    /// or when the pool already has a reusable connection.
    pub async fn ensure_connected(&mut self) -> Result<()> {
        if !self.bootstrap_hosts.is_empty() && !self.pool.has_reusable_connection() {
            let security = self.security.clone();
            let connected =
                connect_any_bootstrap(&mut self.pool, &self.bootstrap_hosts, security.as_ref())
                    .await;
            if !connected {
                return Err(Error::Connection(ConnectionError::NoHostReachable));
            }
        }
        Ok(())
    }

    pub(crate) fn next_correlation_id(&mut self) -> i32 {
        self.correlation = (self.correlation + 1) % (1i32 << 30);
        self.correlation
    }

    async fn send_built_protocol_request<Req, Resp, Out, Build, Convert>(
        &mut self,
        operation: &'static str,
        api_version: i16,
        build_request: Build,
        convert_response: Convert,
    ) -> Result<Out>
    where
        Req: kafka_protocol::protocol::Encodable + kafka_protocol::protocol::HeaderVersion,
        Resp: kafka_protocol::protocol::Decodable + kafka_protocol::protocol::HeaderVersion,
        Build: FnOnce(i32, &str) -> (RequestHeader, Req),
        Convert: FnOnce(Resp) -> Out,
    {
        let correlation_id = self.next_correlation_id();
        let (header, request) = build_request(correlation_id, &self.client_id);
        let response = self
            .send_prebuilt_protocol_request(
                operation,
                api_version,
                RequestVersionMode::Negotiated,
                &header,
                &request,
            )
            .await?;
        Ok(convert_response(response))
    }

    async fn send_prebuilt_protocol_request<Req, Resp>(
        &mut self,
        operation: &'static str,
        api_version: i16,
        version_mode: RequestVersionMode,
        header: &RequestHeader,
        request: &Req,
    ) -> Result<Resp>
    where
        Req: kafka_protocol::protocol::Encodable + kafka_protocol::protocol::HeaderVersion,
        Resp: kafka_protocol::protocol::Decodable + kafka_protocol::protocol::HeaderVersion,
    {
        self.send_prebuilt_protocol_request_with_host(
            operation,
            api_version,
            version_mode,
            header,
            request,
            false,
        )
        .await
        .map(|(_, response)| response)
    }

    async fn send_prebuilt_protocol_request_with_host<Req, Resp>(
        &mut self,
        operation: &'static str,
        api_version: i16,
        version_mode: RequestVersionMode,
        header: &RequestHeader,
        request: &Req,
        capture_host: bool,
    ) -> Result<(Option<String>, Resp)>
    where
        Req: kafka_protocol::protocol::Encodable + kafka_protocol::protocol::HeaderVersion,
        Resp: kafka_protocol::protocol::Decodable + kafka_protocol::protocol::HeaderVersion,
    {
        let fallback_hosts = if self.bootstrap_hosts.is_empty() {
            Some(
                self.connected_hosts()
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        let host_count = fallback_hosts
            .as_ref()
            .map_or(self.bootstrap_hosts.len(), Vec::len);
        let mut last_err: Option<Error> = None;
        let retry_after_send = protocol_request_is_read_only(header.request_api_key);

        for host_index in 0..host_count {
            let host = fallback_hosts.as_ref().map_or_else(
                || self.bootstrap_hosts[host_index].as_str(),
                |hosts| hosts[host_index].as_str(),
            );
            let effective_api_version = match version_mode {
                RequestVersionMode::Exact => api_version,
                RequestVersionMode::Negotiated => {
                    self.api_versions
                        .negotiate(host, header.request_api_key, api_version)
                }
            };
            let mut header = header.clone();
            header.request_api_version = effective_api_version;
            let frame = match encode_kp_request(&header, request, effective_api_version) {
                Ok(frame) => frame,
                Err(error) => {
                    // This broker has not been contacted, so another host may
                    // advertise a request version that can encode this body.
                    last_err = Some(error.with_broker_context(host, operation));
                    continue;
                }
            };
            let conn = match self.pool.get(host).await {
                Ok(conn) => conn,
                Err(e) => {
                    last_err = Some(e.with_broker_context(host, operation));
                    continue;
                }
            };

            let sent = conn.send_request(&frame, header.correlation_id).await;
            drop(frame);
            match sent {
                Ok(()) => match get_kp_response::<Resp>(conn, effective_api_version).await {
                    Ok(resp) => return Ok((capture_host.then(|| host.to_owned()), resp)),
                    Err(e) => {
                        let error = e.with_broker_context(host, operation);
                        if !retry_after_send {
                            return Err(error);
                        }
                        last_err = Some(error);
                    }
                },
                Err(e) => {
                    let error = e.with_broker_context(host, operation);
                    if !retry_after_send {
                        return Err(error);
                    }
                    last_err = Some(error);
                }
            }
        }

        Err(last_err.unwrap_or(Error::Connection(ConnectionError::NoHostReachable)))
    }

    /// Sends a typed low-level `kafka-protocol` request and returns its raw generated response.
    ///
    /// This is intended for advanced users who need async protocol coverage beyond
    /// the stable high-level async producer and consumer methods. Callers are
    /// responsible for choosing a valid `api_key`, `api_version`, and generated
    /// request/response type pair.
    ///
    /// Connection setup failures may select another bootstrap broker. After
    /// sending starts, only recognized read-only APIs may fail over. Mutation
    /// and unclassified API errors are returned without replay; their delivery
    /// outcome may be uncertain. Local encoding errors occur before connection setup.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable, the request cannot be
    /// encoded, the response cannot be decoded, or the selected API/version is
    /// not accepted by the broker.
    pub async fn send_raw_protocol_request<Req, Resp>(
        &mut self,
        api_key: i16,
        api_version: i16,
        request: &Req,
    ) -> Result<Resp>
    where
        Req: kafka_protocol::protocol::Encodable + kafka_protocol::protocol::HeaderVersion,
        Resp: kafka_protocol::protocol::Decodable + kafka_protocol::protocol::HeaderVersion,
    {
        let correlation_id = self.next_correlation_id();
        let header = RequestHeader::default()
            .with_client_id(Some(StrBytes::from_string(self.client_id.clone())))
            .with_request_api_key(api_key)
            .with_request_api_version(api_version)
            .with_correlation_id(correlation_id);
        self.send_prebuilt_protocol_request(
            "RawProtocolRequest",
            api_version,
            RequestVersionMode::Exact,
            &header,
            request,
        )
        .await
    }

    /// Sends one Streams group heartbeat to the supplied group coordinator.
    ///
    /// The caller manages membership, epochs, and heartbeat scheduling.
    /// Select a version supported by the endpoint (0 or 1).
    /// Broker error codes are returned in the decoded response.
    ///
    /// # Errors
    /// Returns an error if encoding, connection setup, or the request exchange fails.
    pub async fn streams_group_heartbeat(
        &mut self,
        coordinator: &str,
        api_version: i16,
        request: &StreamsGroupHeartbeatRequest,
    ) -> Result<StreamsGroupHeartbeatResponse> {
        self.send_targeted_request(
            coordinator,
            ApiKey::StreamsGroupHeartbeat,
            api_version,
            request,
            "StreamsGroupHeartbeat",
        )
        .await
    }

    /// Describes Streams groups at the supplied group coordinator.
    ///
    /// Batch group IDs that share a coordinator. Version 1 can request topology descriptions.
    /// Select a version supported by the endpoint (0 or 1).
    /// Broker error codes are returned in the decoded response.
    ///
    /// # Errors
    /// Returns an error if encoding, connection setup, or the request exchange fails.
    pub async fn describe_streams_groups(
        &mut self,
        coordinator: &str,
        api_version: i16,
        request: &StreamsGroupDescribeRequest,
    ) -> Result<StreamsGroupDescribeResponse> {
        self.send_targeted_request(
            coordinator,
            ApiKey::StreamsGroupDescribe,
            api_version,
            request,
            "StreamsGroupDescribe",
        )
        .await
    }

    /// Updates the topology description at the supplied Streams group coordinator.
    ///
    /// Populate the request with the member ID and topology epoch for the current group.
    /// Select a version supported by the endpoint (0).
    /// Broker error codes are returned in the decoded response.
    ///
    /// # Errors
    /// Returns an error if encoding, connection setup, or the request exchange fails.
    pub async fn update_streams_group_topology_description(
        &mut self,
        coordinator: &str,
        api_version: i16,
        request: &StreamsGroupTopologyDescriptionUpdateRequest,
    ) -> Result<StreamsGroupTopologyDescriptionUpdateResponse> {
        self.send_targeted_request(
            coordinator,
            ApiKey::StreamsGroupTopologyDescriptionUpdate,
            api_version,
            request,
            "StreamsGroupTopologyDescriptionUpdate",
        )
        .await
    }

    /// Unregisters a `KRaft` controller through the supplied controller endpoint.
    ///
    /// Use an endpoint that accepts controller RPCs and an identity authorized for this operation.
    /// Select a version supported by the endpoint (0).
    /// Broker error codes are returned in the decoded response.
    ///
    /// # Errors
    /// Returns an error if encoding, connection setup, or the request exchange fails.
    pub async fn unregister_controller(
        &mut self,
        controller: &str,
        api_version: i16,
        request: &UnregisterControllerRequest,
    ) -> Result<UnregisterControllerResponse> {
        self.send_targeted_request(
            controller,
            ApiKey::UnregisterController,
            api_version,
            request,
            "UnregisterController",
        )
        .await
    }

    async fn send_targeted_request<Req, Resp>(
        &mut self,
        host: &str,
        api_key: ApiKey,
        api_version: i16,
        request: &Req,
        operation: &'static str,
    ) -> Result<Resp>
    where
        Req: Encodable + HeaderVersion,
        Resp: Decodable + HeaderVersion,
    {
        let header = RequestHeader::default()
            .with_client_id(Some(StrBytes::from_string(self.client_id.clone())))
            .with_request_api_key(api_key as i16)
            .with_request_api_version(api_version)
            .with_correlation_id(self.next_correlation_id());
        let exchange = async {
            let frame = encode_kp_request(&header, request, api_version)?;
            let conn = self.get_connection(host).await?;
            conn.send_request(&frame, header.correlation_id).await?;
            get_kp_response(conn, api_version).await
        };
        exchange
            .await
            .map_err(|error| error.with_broker_context(host, operation))
    }

    /// Fetches Kafka API version ranges advertised by a broker.
    ///
    /// This async convenience API uses the same raw generated protocol path as
    /// [`Self::send_raw_protocol_request`] and converts the response into the public
    /// `rustfs-kafka` response shape.
    /// A successful broker response refreshes the responding broker's version cache.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable or the broker response cannot be decoded.
    pub async fn fetch_api_versions(&mut self) -> Result<ApiVersionsResponseData> {
        let correlation_id = self.next_correlation_id();
        let header = RequestHeader::default()
            .with_client_id(Some(StrBytes::from_string(self.client_id.clone())))
            .with_request_api_key(ApiKey::ApiVersions as i16)
            .with_request_api_version(0)
            .with_correlation_id(correlation_id);
        let request = ApiVersionsRequest::default();
        let (host, response) = self
            .send_prebuilt_protocol_request_with_host(
                "ApiVersions",
                0,
                RequestVersionMode::Exact,
                &header,
                &request,
                true,
            )
            .await?;
        let host = host.ok_or(Error::Protocol(ProtocolError::Codec))?;
        let response = convert_api_versions_response(response);
        if response.error_code == 0 {
            self.api_versions
                .insert_api_versions(host, &response.api_keys);
        }
        Ok(response)
    }

    /// Creates topics using the generated `kafka-protocol` `CreateTopics` codec.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable, `timeout` does not fit the
    /// Kafka protocol field, or the broker response cannot be decoded.
    pub async fn create_topics(
        &mut self,
        topics: &[TopicConfig],
        timeout: Duration,
    ) -> Result<CreateTopicsResponseData> {
        let timeout_ms = duration_to_millis_i32(timeout)?;
        self.send_built_protocol_request(
            "CreateTopics",
            2,
            |correlation_id, client_id| {
                build_create_topics_protocol_request(correlation_id, client_id, topics, timeout_ms)
            },
            convert_create_topics_response,
        )
        .await
    }

    /// Deletes topics by name using the generated `kafka-protocol` `DeleteTopics` codec.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable, `timeout` does not fit the
    /// Kafka protocol field, or the broker response cannot be decoded.
    pub async fn delete_topics(
        &mut self,
        topic_names: &[&str],
        timeout: Duration,
    ) -> Result<DeleteTopicsResponseData> {
        let timeout_ms = duration_to_millis_i32(timeout)?;
        self.send_built_protocol_request(
            "DeleteTopics",
            2,
            |correlation_id, client_id| {
                build_delete_topics_protocol_request(
                    correlation_id,
                    client_id,
                    topic_names,
                    timeout_ms,
                )
            },
            convert_delete_topics_response,
        )
        .await
    }

    /// Fetches broker-side client telemetry subscription settings.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable or the broker response cannot be decoded.
    pub async fn get_telemetry_subscriptions(
        &mut self,
        client_instance_id: uuid::Uuid,
    ) -> Result<TelemetrySubscriptionsResponseData> {
        let options = GetTelemetrySubscriptionsOptions::for_client_instance(client_instance_id);
        self.send_built_protocol_request(
            "GetTelemetrySubscriptions",
            0,
            |correlation_id, client_id| {
                build_get_telemetry_subscriptions_request(correlation_id, client_id, options)
            },
            convert_get_telemetry_subscriptions_response,
        )
        .await
    }

    /// Pushes an encoded client telemetry payload to a broker.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable or the broker response cannot be decoded.
    pub async fn push_telemetry(
        &mut self,
        options: &PushTelemetryOptions,
    ) -> Result<PushTelemetryResponseData> {
        self.send_built_protocol_request(
            "PushTelemetry",
            0,
            |correlation_id, client_id| {
                build_push_telemetry_request(correlation_id, client_id, options)
            },
            convert_push_telemetry_response,
        )
        .await
    }

    /// Sends a low-level modern consumer-group heartbeat.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable or the broker response cannot be decoded.
    pub async fn consumer_group_heartbeat(
        &mut self,
        options: &ConsumerGroupHeartbeatOptions,
    ) -> Result<ConsumerGroupHeartbeatResponseData> {
        self.send_built_protocol_request(
            "ConsumerGroupHeartbeat",
            1,
            |correlation_id, client_id| {
                build_consumer_group_heartbeat_request(correlation_id, client_id, options)
            },
            convert_consumer_group_heartbeat_response,
        )
        .await
    }

    /// Sends a low-level share-group heartbeat.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable or the broker response cannot be decoded.
    pub async fn share_group_heartbeat(
        &mut self,
        options: &ShareGroupHeartbeatOptions,
    ) -> Result<ShareGroupHeartbeatResponseData> {
        self.send_built_protocol_request(
            "ShareGroupHeartbeat",
            1,
            |correlation_id, client_id| {
                build_share_group_heartbeat_request(correlation_id, client_id, options)
            },
            convert_share_group_heartbeat_response,
        )
        .await
    }

    /// Sends a low-level share fetch request.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable or the broker response cannot be decoded.
    pub async fn share_fetch(
        &mut self,
        options: &ShareFetchOptions,
    ) -> Result<ShareFetchResponseData> {
        self.send_built_protocol_request(
            "ShareFetch",
            1,
            |correlation_id, client_id| {
                build_share_fetch_request(correlation_id, client_id, options)
            },
            convert_share_fetch_response,
        )
        .await
    }

    /// Sends a low-level share acknowledgement request.
    ///
    /// # Errors
    ///
    /// Returns an error if brokers are unreachable or the broker response cannot be decoded.
    pub async fn share_acknowledge(
        &mut self,
        options: &ShareAcknowledgeOptions,
    ) -> Result<ShareAcknowledgeResponseData> {
        self.send_built_protocol_request(
            "ShareAcknowledge",
            1,
            |correlation_id, client_id| {
                build_share_acknowledge_request(correlation_id, client_id, options)
            },
            convert_share_acknowledge_response,
        )
        .await
    }
}

// API-key-only classification is deliberately conservative for body-dependent
// or stateful operations, including Metadata auto-creation, Fetch replica/session
// requests, ShareFetch, heartbeats, and telemetry registration.
fn protocol_request_is_read_only(api_key: i16) -> bool {
    matches!(
        ApiKey::try_from(api_key),
        Ok(ApiKey::ApiVersions
            | ApiKey::FindCoordinator
            | ApiKey::ListOffsets
            | ApiKey::OffsetFetch
            | ApiKey::FetchSnapshot
            | ApiKey::DescribeCluster
            | ApiKey::DescribeAcls
            | ApiKey::DescribeConfigs
            | ApiKey::DescribeDelegationToken
            | ApiKey::DescribeLogDirs
            | ApiKey::DescribeQuorum
            | ApiKey::ListPartitionReassignments
            | ApiKey::OffsetForLeaderEpoch
            | ApiKey::DescribeClientQuotas
            | ApiKey::DescribeUserScramCredentials
            | ApiKey::DescribeProducers
            | ApiKey::ListTransactions
            | ApiKey::DescribeTransactions
            | ApiKey::DescribeTopicPartitions
            | ApiKey::DescribeGroups
            | ApiKey::ListGroups
            | ApiKey::ConsumerGroupDescribe
            | ApiKey::ShareGroupDescribe
            | ApiKey::DescribeShareGroupOffsets
            | ApiKey::ListConfigResources)
    )
}

async fn connect_any_bootstrap(
    pool: &mut AsyncConnectionPool,
    hosts: &[String],
    security: Option<&SecurityConfig>,
) -> bool {
    let mut set = JoinSet::new();
    for host in hosts {
        let host = host.clone();
        let security = security.cloned();
        set.spawn(async move {
            let connection =
                crate::connection::AsyncConnection::connect(&host, security.as_ref()).await;
            (host, connection)
        });
    }

    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((host, Ok(connection))) => {
                pool.insert(host, connection);
                return true;
            }
            Ok((host, Err(e))) => {
                debug!("Failed to connect to {}: {}", host, e);
            }
            Err(e) => {
                debug!("Bootstrap connect task failed to join: {}", e);
            }
        }
    }

    false
}

fn duration_to_millis_i32(timeout: Duration) -> Result<i32> {
    i32::try_from(timeout.as_millis()).map_err(|_| Error::Protocol(ProtocolError::Codec))
}

#[cfg(test)]
mod tests {
    use bytes::{Buf, Bytes, BytesMut};
    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
    use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
    use kafka_protocol::messages::streams_group_describe_response::DescribedGroup;
    use kafka_protocol::messages::{
        ApiKey, ApiVersionsRequest, ApiVersionsResponse, CreateTopicsRequest, CreateTopicsResponse,
        DeleteTopicsRequest, DeleteTopicsResponse, ProduceRequest, ProduceResponse,
        RenewDelegationTokenRequest, RenewDelegationTokenResponse, ResponseHeader,
    };
    use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion};
    use rustfs_kafka::error::{ConnectionError, Error};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    #[test]
    fn sending_attempt_failover_is_limited_to_explicit_read_only_keys() {
        for key in [
            ApiKey::ApiVersions,
            ApiKey::FindCoordinator,
            ApiKey::OffsetFetch,
            ApiKey::DescribeCluster,
        ] {
            assert!(protocol_request_is_read_only(key as i16));
        }
        for key in [
            ApiKey::Produce,
            ApiKey::CreateTopics,
            ApiKey::DeleteTopics,
            ApiKey::RenewDelegationToken,
            ApiKey::AlterConfigs,
            ApiKey::OffsetCommit,
            ApiKey::ConsumerGroupHeartbeat,
            ApiKey::ShareGroupHeartbeat,
            ApiKey::ShareFetch,
            ApiKey::ShareAcknowledge,
            ApiKey::GetTelemetrySubscriptions,
            ApiKey::PushTelemetry,
            ApiKey::Metadata,
            ApiKey::Fetch,
        ] {
            assert!(!protocol_request_is_read_only(key as i16));
        }
        assert!(!protocol_request_is_read_only(i16::MAX));
    }

    #[tokio::test]
    async fn kafka_019_requests_use_the_selected_endpoint_and_version() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (header, request) = read_probe_request::<StreamsGroupHeartbeatRequest>(
                &mut stream,
                ApiKey::StreamsGroupHeartbeat as i16,
                1,
            )
            .await;
            assert_eq!(request.member_id.as_str(), "member");
            write_probe_response(
                &mut stream,
                &header,
                &StreamsGroupHeartbeatResponse::default().with_error_code(116),
                None,
            )
            .await;

            let (header, request) = read_probe_request::<StreamsGroupDescribeRequest>(
                &mut stream,
                ApiKey::StreamsGroupDescribe as i16,
                1,
            )
            .await;
            assert!(request.include_topology_description);
            write_probe_response(
                &mut stream,
                &header,
                &StreamsGroupDescribeResponse::default()
                    .with_groups(vec![DescribedGroup::default().with_error_code(69)]),
                None,
            )
            .await;

            let (header, request) =
                read_probe_request::<StreamsGroupTopologyDescriptionUpdateRequest>(
                    &mut stream,
                    ApiKey::StreamsGroupTopologyDescriptionUpdate as i16,
                    0,
                )
                .await;
            assert_eq!(request.topology_epoch, 7);
            write_probe_response(
                &mut stream,
                &header,
                &StreamsGroupTopologyDescriptionUpdateResponse::default().with_error_code(135),
                None,
            )
            .await;

            let (header, request) = read_probe_request::<UnregisterControllerRequest>(
                &mut stream,
                ApiKey::UnregisterController as i16,
                0,
            )
            .await;
            assert_eq!(request.controller_id, 17);
            write_probe_response(
                &mut stream,
                &header,
                &UnregisterControllerResponse::default().with_error_code(136),
                None,
            )
            .await;
        });
        let mut client = failover_client(vec!["unused.invalid:9092".into()]).await;
        let request =
            StreamsGroupDescribeRequest::default().with_include_topology_description(true);
        assert!(
            client
                .describe_streams_groups(&host, 0, &request)
                .await
                .is_err()
        );

        let request = StreamsGroupHeartbeatRequest::default()
            .with_member_id(StrBytes::from_static_str("member"));
        let response = client
            .streams_group_heartbeat(&host, 1, &request)
            .await
            .unwrap();
        assert_eq!(response.error_code, 116);

        let request =
            StreamsGroupDescribeRequest::default().with_include_topology_description(true);
        let response = client
            .describe_streams_groups(&host, 1, &request)
            .await
            .unwrap();
        assert_eq!(response.groups[0].error_code, 69);

        let request =
            StreamsGroupTopologyDescriptionUpdateRequest::default().with_topology_epoch(7);
        let response = client
            .update_streams_group_topology_description(&host, 0, &request)
            .await
            .unwrap();
        assert_eq!(response.error_code, 135);

        let request = UnregisterControllerRequest::default().with_controller_id(17);
        let response = client
            .unregister_controller(&host, 0, &request)
            .await
            .unwrap();
        assert_eq!(response.error_code, 136);
        server.await.unwrap();
    }

    #[derive(Clone, Copy)]
    enum MutationCase {
        Create,
        Delete,
        RawRenew,
        RawUnknown,
    }

    #[derive(Clone, Copy)]
    enum ReplyFault {
        Eof,
        Correlation,
    }

    async fn failover_client(hosts: Vec<String>) -> AsyncKafkaClient {
        // Bypass parallel bootstrap setup so any backup socket comes from the
        // operation under test, not an independent constructor connection.
        let mut client = AsyncKafkaClient::with_client_id(vec![], "async-failover-test".to_owned())
            .await
            .unwrap();
        client.bootstrap_hosts = hosts;
        client
    }

    async fn read_probe_request<R: Decodable + HeaderVersion>(
        socket: &mut TcpStream,
        api_key: i16,
        version: i16,
    ) -> (RequestHeader, R) {
        let size = socket.read_i32().await.unwrap();
        let mut frame = vec![0; usize::try_from(size).unwrap()];
        socket.read_exact(&mut frame).await.unwrap();
        let mut bytes = Bytes::from(frame);
        let header = RequestHeader::decode(&mut bytes, R::header_version(version)).unwrap();
        assert_eq!(header.request_api_key, api_key);
        assert_eq!(header.request_api_version, version);
        assert_eq!(
            header.client_id.as_ref().unwrap().as_str(),
            "async-failover-test"
        );
        let request = R::decode(&mut bytes, version).unwrap();
        assert!(bytes.is_empty());
        (header, request)
    }

    async fn write_probe_response<R: Encodable + HeaderVersion>(
        socket: &mut TcpStream,
        header: &RequestHeader,
        response: &R,
        fault: Option<ReplyFault>,
    ) {
        if matches!(fault, Some(ReplyFault::Eof)) {
            return;
        }
        let mut frame = BytesMut::new();
        ResponseHeader::default()
            .with_correlation_id(
                header.correlation_id + i32::from(matches!(fault, Some(ReplyFault::Correlation))),
            )
            .encode(&mut frame, R::header_version(header.request_api_version))
            .unwrap();
        response
            .encode(&mut frame, header.request_api_version)
            .unwrap();
        socket
            .write_i32(i32::try_from(frame.len()).unwrap())
            .await
            .unwrap();
        socket.write_all(&frame).await.unwrap();
    }

    fn create_probe_response() -> CreateTopicsResponse {
        CreateTopicsResponse::default().with_topics(vec![
            CreatableTopicResult::default().with_name(StrBytes::from_static_str("topic-a").into()),
        ])
    }

    fn delete_probe_response() -> DeleteTopicsResponse {
        DeleteTopicsResponse::default().with_responses(vec![
            DeletableTopicResult::default()
                .with_name(Some(StrBytes::from_static_str("topic-a").into())),
        ])
    }

    async fn invoke_mutation(client: &mut AsyncKafkaClient, case: MutationCase) -> Result<()> {
        match case {
            MutationCase::Create => client
                .create_topics(&[TopicConfig::new("topic-a")], Duration::from_secs(1))
                .await
                .map(|_| ()),
            MutationCase::Delete => client
                .delete_topics(&["topic-a"], Duration::from_secs(1))
                .await
                .map(|_| ()),
            MutationCase::RawRenew => {
                let request = RenewDelegationTokenRequest::default()
                    .with_hmac(Bytes::from_static(b"mock-token"))
                    .with_renew_period_ms(1_234);
                client
                    .send_raw_protocol_request::<_, RenewDelegationTokenResponse>(
                        ApiKey::RenewDelegationToken as i16,
                        1,
                        &request,
                    )
                    .await
                    .map(|_| ())
            }
            MutationCase::RawUnknown => {
                let (_, request) = build_create_topics_protocol_request(
                    1,
                    "async-failover-test",
                    &[TopicConfig::new("topic-a")],
                    1_000,
                );
                client
                    .send_raw_protocol_request::<_, CreateTopicsResponse>(i16::MAX, 2, &request)
                    .await
                    .map(|_| ())
            }
        }
    }

    #[tokio::test]
    async fn typed_and_raw_mutations_return_the_primary_failure_without_replay() {
        for case in [
            MutationCase::Create,
            MutationCase::Delete,
            MutationCase::RawRenew,
            MutationCase::RawUnknown,
        ] {
            for fault in [ReplyFault::Eof, ReplyFault::Correlation] {
                tokio::time::timeout(Duration::from_secs(5), async {
                    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let primary_host = primary.local_addr().unwrap().to_string();
                    let backup_host = backup.local_addr().unwrap().to_string();
                    let server = tokio::spawn(async move {
                        let (mut socket, _) = primary.accept().await.unwrap();
                        match case {
                            MutationCase::Create | MutationCase::RawUnknown => {
                                let key = if matches!(case, MutationCase::RawUnknown) { i16::MAX } else { ApiKey::CreateTopics as i16 };
                                let (header, request) = read_probe_request::<CreateTopicsRequest>(&mut socket, key, 2).await;
                                assert_eq!(request.topics.len(), 1);
                                assert_eq!(request.topics[0].name.as_str(), "topic-a");
                                write_probe_response(&mut socket, &header, &create_probe_response(), Some(fault)).await;
                            }
                            MutationCase::Delete => {
                                let (header, request) = read_probe_request::<DeleteTopicsRequest>(&mut socket, ApiKey::DeleteTopics as i16, 2).await;
                                assert_eq!(request.topic_names.len(), 1);
                                assert_eq!(request.topic_names[0].as_str(), "topic-a");
                                write_probe_response(&mut socket, &header, &delete_probe_response(), Some(fault)).await;
                            }
                            MutationCase::RawRenew => {
                                let (header, request) = read_probe_request::<RenewDelegationTokenRequest>(&mut socket, ApiKey::RenewDelegationToken as i16, 1).await;
                                assert_eq!(request.hmac.as_ref(), b"mock-token");
                                assert_eq!(request.renew_period_ms, 1_234);
                                write_probe_response(&mut socket, &header, &RenewDelegationTokenResponse::default(), Some(fault)).await;
                            }
                        }
                    });
                    let mut client = failover_client(vec![primary_host.clone(), backup_host]).await;
                    let error = invoke_mutation(&mut client, case).await.unwrap_err();
                    match error {
                        Error::BrokerRequestError { broker, source, .. } => {
                            assert_eq!(broker, primary_host);
                            match fault {
                                ReplyFault::Eof => assert!(matches!(*source, Error::Connection(ConnectionError::Io(ref error)) if error.kind() == std::io::ErrorKind::UnexpectedEof)),
                                ReplyFault::Correlation => assert!(matches!(*source, Error::Protocol(ProtocolError::Codec))),
                            }
                        }
                        error => panic!("unexpected mutation error: {error:?}"),
                    }
                    server.await.unwrap();
                    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(backup.poll_accept(cx).is_pending())).await);
                }).await.expect("mutation must return its first uncertain-delivery failure");
            }
        }
    }

    #[tokio::test]
    async fn complete_mutation_response_followed_by_eof_succeeds_without_backup_replay() {
        for delete in [false, true] {
            tokio::time::timeout(Duration::from_secs(5), async {
                let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let primary_host = primary.local_addr().unwrap().to_string();
                let backup_host = backup.local_addr().unwrap().to_string();
                let server = tokio::spawn(async move {
                    let (mut socket, _) = primary.accept().await.unwrap();
                    if delete {
                        let (header, _) = read_probe_request::<DeleteTopicsRequest>(
                            &mut socket,
                            ApiKey::DeleteTopics as i16,
                            2,
                        )
                        .await;
                        write_probe_response(&mut socket, &header, &delete_probe_response(), None)
                            .await;
                    } else {
                        let (header, _) = read_probe_request::<CreateTopicsRequest>(
                            &mut socket,
                            ApiKey::CreateTopics as i16,
                            2,
                        )
                        .await;
                        write_probe_response(&mut socket, &header, &create_probe_response(), None)
                            .await;
                    }
                    // A valid complete response remains successful when FIN follows it.
                });
                let mut client = failover_client(vec![primary_host, backup_host]).await;
                if delete {
                    let response = client
                        .delete_topics(&["topic-a"], Duration::from_secs(1))
                        .await
                        .unwrap();
                    assert_eq!(response.results.len(), 1);
                    assert_eq!(response.results[0].error_code, 0);
                } else {
                    let response = client
                        .create_topics(&[TopicConfig::new("topic-a")], Duration::from_secs(1))
                        .await
                        .unwrap();
                    assert_eq!(response.results.len(), 1);
                    assert_eq!(response.results[0].error_code, 0);
                }
                server.await.unwrap();
                assert!(
                    std::future::poll_fn(|cx| std::task::Poll::Ready(
                        backup.poll_accept(cx).is_pending()
                    ))
                    .await
                );
            })
            .await
            .expect("valid mutation response must be returned before following EOF");
        }
    }

    #[tokio::test]
    async fn read_only_failover_updates_only_the_responding_broker_version_cache() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let primary_host = primary.local_addr().unwrap().to_string();
            let backup_host = backup.local_addr().unwrap().to_string();
            let first = tokio::spawn(async move {
                let (mut socket, _) = primary.accept().await.unwrap();
                read_probe_request::<ApiVersionsRequest>(
                    &mut socket,
                    ApiKey::ApiVersions as i16,
                    0,
                )
                .await;
            });
            let second = tokio::spawn(async move {
                let (mut socket, _) = backup.accept().await.unwrap();
                let (header, _) = read_probe_request::<ApiVersionsRequest>(
                    &mut socket,
                    ApiKey::ApiVersions as i16,
                    0,
                )
                .await;
                assert_eq!(header.correlation_id, 1);
                let response = ApiVersionsResponse::default().with_api_keys(vec![
                    ApiVersion::default()
                        .with_api_key(ApiKey::CreateTopics as i16)
                        .with_min_version(4)
                        .with_max_version(7),
                ]);
                write_probe_response(&mut socket, &header, &response, None).await;
            });
            let mut client = failover_client(vec![primary_host.clone(), backup_host.clone()]).await;
            let original = client.resolved_api_version(&primary_host, ApiKey::CreateTopics as i16);
            let response = client.fetch_api_versions().await.unwrap();
            assert_eq!(response.api_keys.len(), 1);
            assert_eq!(
                client.resolved_api_version(&backup_host, ApiKey::CreateTopics as i16),
                4
            );
            assert_eq!(
                client.resolved_api_version(&primary_host, ApiKey::CreateTopics as i16),
                original
            );
            first.await.unwrap();
            second.await.unwrap();
        })
        .await
        .expect("recognized read-only API may try another broker after EOF");
    }

    #[tokio::test]
    async fn mutation_connection_setup_failure_can_select_another_bootstrap() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let unavailable = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let unavailable_host = unavailable.local_addr().unwrap().to_string();
            let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backup_host = backup.local_addr().unwrap().to_string();
            drop(unavailable);
            let server = tokio::spawn(async move {
                let (mut socket, _) = backup.accept().await.unwrap();
                let (header, request) = read_probe_request::<CreateTopicsRequest>(
                    &mut socket,
                    ApiKey::CreateTopics as i16,
                    2,
                )
                .await;
                assert_eq!(request.topics.len(), 1);
                write_probe_response(&mut socket, &header, &create_probe_response(), None).await;
            });
            let mut client = failover_client(vec![unavailable_host, backup_host]).await;
            assert_eq!(
                client
                    .create_topics(&[TopicConfig::new("topic-a")], Duration::from_secs(1))
                    .await
                    .unwrap()
                    .results
                    .len(),
                1
            );
            server.await.unwrap();
        })
        .await
        .expect("pre-send connection failure permits mutation bootstrap failover");
    }

    #[tokio::test]
    async fn invalid_mutation_is_rejected_before_any_broker_connection() {
        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = failover_client(vec![
            first.local_addr().unwrap().to_string(),
            second.local_addr().unwrap().to_string(),
        ])
        .await;
        let result = client
            .create_topics(
                &[TopicConfig::new("x".repeat(32_768))],
                Duration::from_secs(1),
            )
            .await;
        assert!(
            matches!(result, Err(Error::BrokerRequestError { source, .. }) if matches!(*source, Error::Protocol(ProtocolError::Codec)))
        );
        assert!(client.connected_hosts().is_empty());
        for listener in [&first, &second] {
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    listener.poll_accept(cx).is_pending()
                ))
                .await
            );
        }
    }

    #[tokio::test]
    async fn raw_produce_is_not_replayed_on_another_broker_after_response_eof() {
        let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_host = primary.local_addr().unwrap().to_string();
        let backup_host = backup.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = primary.accept().await.unwrap();
            let size = socket.read_i32().await.unwrap();
            let mut frame = vec![0; usize::try_from(size).unwrap()];
            socket.read_exact(&mut frame).await.unwrap();
            let mut frame = bytes::Bytes::from(frame);
            let header =
                RequestHeader::decode(&mut frame, ProduceRequest::header_version(9)).unwrap();
            assert_eq!(header.request_api_key, ApiKey::Produce as i16);
            assert_eq!(header.request_api_version, 9);
            ProduceRequest::decode(&mut frame, 9).unwrap();
            assert!(!frame.has_remaining());
            // The broker may already have accepted the request before EOF.
        });
        let mut client = AsyncKafkaClient::new(vec![]).await.unwrap();
        client.bootstrap_hosts = vec![primary_host, backup_host];
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            client.send_raw_protocol_request::<_, ProduceResponse>(
                ApiKey::Produce as i16,
                9,
                &ProduceRequest::default().with_acks(1),
            ),
        )
        .await
        .expect("Produce should return its first transport failure");
        assert!(matches!(result, Err(Error::BrokerRequestError { .. })));
        assert!(
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(backup.poll_accept(cx).is_pending())
            })
            .await
        );
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn new_with_empty_hosts_succeeds() {
        let result = AsyncKafkaClient::new(vec![]).await;
        assert!(result.is_ok());
        let client = result.unwrap();
        assert!(client.bootstrap_hosts().is_empty());
        assert!(client.connected_hosts().is_empty());
    }

    #[tokio::test]
    async fn new_with_unreachable_hosts_returns_error() {
        let result = AsyncKafkaClient::new(vec!["127.0.0.1:1".to_owned()]).await;
        assert!(matches!(
            result,
            Err(Error::Connection(ConnectionError::NoHostReachable))
        ));
    }

    #[tokio::test]
    async fn with_client_id_unreachable_returns_error() {
        let result = AsyncKafkaClient::with_client_id(
            vec!["127.0.0.1:1".to_owned()],
            "my-custom-client".to_owned(),
        )
        .await;
        assert!(matches!(
            result,
            Err(Error::Connection(ConnectionError::NoHostReachable))
        ));
    }

    #[tokio::test]
    async fn ensure_connected_with_empty_hosts_is_ok() {
        let client = AsyncKafkaClient {
            pool: AsyncConnectionPool::new(),
            bootstrap_hosts: vec![],
            client_id: "test".to_owned(),
            security: None,
            correlation: 0,
            api_versions: ApiVersionCache::new(),
        };
        // ensure_connected with empty bootstrap_hosts is a no-op
        assert!(client.bootstrap_hosts.is_empty());
        assert!(client.connected_hosts().is_empty());
    }

    #[tokio::test]
    async fn raw_protocol_request_surfaces_no_host() {
        let mut client = AsyncKafkaClient::new(vec![]).await.unwrap();
        let request = kafka_protocol::messages::FetchSnapshotRequest::default();

        let result: Result<kafka_protocol::messages::FetchSnapshotResponse> = client
            .send_raw_protocol_request(
                kafka_protocol::messages::ApiKey::FetchSnapshot as i16,
                1,
                &request,
            )
            .await;

        assert!(matches!(
            result,
            Err(Error::Connection(ConnectionError::NoHostReachable))
        ));
    }

    #[tokio::test]
    async fn async_typed_protocol_helpers_surface_no_host() {
        let mut client = AsyncKafkaClient::new(vec![]).await.unwrap();

        assert_no_host(client.fetch_api_versions().await);
        assert_no_host(
            client
                .create_topics(&[TopicConfig::new("topic-a")], Duration::from_secs(10))
                .await,
        );
        assert_no_host(
            client
                .delete_topics(&["topic-a"], Duration::from_secs(10))
                .await,
        );
        assert_no_host(client.get_telemetry_subscriptions(uuid::Uuid::nil()).await);
        assert_no_host(
            client
                .push_telemetry(&PushTelemetryOptions::new(
                    uuid::Uuid::nil(),
                    0,
                    bytes::Bytes::new(),
                ))
                .await,
        );
        assert_no_host(
            client
                .consumer_group_heartbeat(&ConsumerGroupHeartbeatOptions::new(
                    "group-a", "member-a",
                ))
                .await,
        );
        assert_no_host(
            client
                .share_group_heartbeat(&ShareGroupHeartbeatOptions::new("share-a", "member-a"))
                .await,
        );
        assert_no_host(
            client
                .share_fetch(&ShareFetchOptions::new("share-a", "member-a"))
                .await,
        );
        assert_no_host(
            client
                .share_acknowledge(&ShareAcknowledgeOptions::new("share-a", "member-a"))
                .await,
        );
    }

    #[test]
    fn duration_to_millis_rejects_timeout_overflow() {
        assert!(duration_to_millis_i32(Duration::from_millis(i32::MAX as u64)).is_ok());
        assert!(matches!(
            duration_to_millis_i32(Duration::from_millis(i32::MAX as u64 + 1)),
            Err(Error::Protocol(ProtocolError::Codec))
        ));
    }

    #[tokio::test]
    async fn raw_protocol_request_round_trips_generated_types() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut size_buf = [0u8; 4];
            socket.read_exact(&mut size_buf).await.unwrap();
            let size = i32::from_be_bytes(size_buf);
            let mut frame = vec![0; usize::try_from(size).unwrap()];
            socket.read_exact(&mut frame).await.unwrap();

            let mut bytes = bytes::Bytes::from(frame);
            let header =
                RequestHeader::decode(&mut bytes, ApiVersionsRequest::header_version(0)).unwrap();
            assert_eq!(header.request_api_key, ApiKey::ApiVersions as i16);
            assert_eq!(header.request_api_version, 0);
            assert_eq!(header.correlation_id, 1);
            assert_eq!(
                header.client_id.as_ref().map(ToString::to_string),
                Some("async-raw-test".to_owned())
            );
            assert!(!bytes.has_remaining());

            let mut response_frame = Vec::new();
            response_frame.extend_from_slice(&1i32.to_be_bytes());
            response_frame.extend_from_slice(&0i16.to_be_bytes());
            response_frame.extend_from_slice(&1i32.to_be_bytes());
            response_frame.extend_from_slice(&(ApiKey::ApiVersions as i16).to_be_bytes());
            response_frame.extend_from_slice(&0i16.to_be_bytes());
            response_frame.extend_from_slice(&4i16.to_be_bytes());

            let total_len = i32::try_from(response_frame.len()).unwrap();
            socket.write_all(&total_len.to_be_bytes()).await.unwrap();
            socket.write_all(&response_frame).await.unwrap();
        });

        let mut client =
            AsyncKafkaClient::with_client_id(vec![addr.to_string()], "async-raw-test".to_owned())
                .await
                .unwrap();

        let response: ApiVersionsResponse = client
            .send_raw_protocol_request(
                ApiKey::ApiVersions as i16,
                0,
                &ApiVersionsRequest::default(),
            )
            .await
            .unwrap();

        server.await.unwrap();
        assert_eq!(response.error_code, 0);
        assert_eq!(response.api_keys.len(), 1);
        assert_eq!(response.api_keys[0].api_key, ApiKey::ApiVersions as i16);
    }

    #[tokio::test]
    async fn raw_protocol_request_preserves_explicit_version_with_cache() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut size_buf = [0u8; 4];
            socket.read_exact(&mut size_buf).await.unwrap();
            let size = i32::from_be_bytes(size_buf);
            let mut frame = vec![0; usize::try_from(size).unwrap()];
            socket.read_exact(&mut frame).await.unwrap();

            let mut bytes = bytes::Bytes::from(frame);
            let header =
                RequestHeader::decode(&mut bytes, ApiVersionsRequest::header_version(0)).unwrap();
            assert_eq!(header.request_api_key, ApiKey::ApiVersions as i16);
            assert_eq!(header.request_api_version, 0);

            let mut response_frame = Vec::new();
            response_frame.extend_from_slice(&1i32.to_be_bytes());
            response_frame.extend_from_slice(&0i16.to_be_bytes());
            response_frame.extend_from_slice(&0i32.to_be_bytes());

            let total_len = i32::try_from(response_frame.len()).unwrap();
            socket.write_all(&total_len.to_be_bytes()).await.unwrap();
            socket.write_all(&response_frame).await.unwrap();
        });

        let mut client = AsyncKafkaClient::with_client_id(
            vec![addr.to_string()],
            "async-raw-version-test".to_owned(),
        )
        .await
        .unwrap();
        client.api_versions.insert_api_versions(
            addr.to_string(),
            &[rustfs_kafka::client::BrokerApiVersion {
                api_key: ApiKey::ApiVersions as i16,
                min_version: 1,
                max_version: 4,
            }],
        );

        let response: ApiVersionsResponse = client
            .send_raw_protocol_request(
                ApiKey::ApiVersions as i16,
                0,
                &ApiVersionsRequest::default(),
            )
            .await
            .unwrap();

        server.await.unwrap();
        assert_eq!(response.error_code, 0);
        assert!(response.api_keys.is_empty());
    }

    #[tokio::test]
    async fn fetch_api_versions_caches_success_and_preserves_it_after_rejection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let api_key = ApiKey::CreateTopics as i16;
        let unsupported = rustfs_kafka::error::KafkaCode::UnsupportedVersion as i16;

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            for (error_code, max_version) in [(0, 1), (unsupported, 0)] {
                let (header, _) = read_probe_request::<ApiVersionsRequest>(
                    &mut socket,
                    ApiKey::ApiVersions as i16,
                    0,
                )
                .await;
                let response = ApiVersionsResponse::default()
                    .with_error_code(error_code)
                    .with_api_keys(vec![
                        kafka_protocol::messages::api_versions_response::ApiVersion::default()
                            .with_api_key(api_key)
                            .with_min_version(0)
                            .with_max_version(max_version),
                    ]);
                write_probe_response(&mut socket, &header, &response, None).await;
            }
        });

        let mut client = failover_client(vec![host.clone()]).await;
        for error_code in [0, unsupported] {
            let response = client.fetch_api_versions().await.unwrap();
            assert_eq!(response.error_code, error_code);
            assert_eq!(response.api_keys[0].api_key, api_key);
            assert_eq!(client.resolved_api_version(&host, api_key), 1);
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn typed_create_topics_uses_real_header_context() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut size_buf = [0u8; 4];
            socket.read_exact(&mut size_buf).await.unwrap();
            let size = i32::from_be_bytes(size_buf);
            let mut frame = vec![0; usize::try_from(size).unwrap()];
            socket.read_exact(&mut frame).await.unwrap();

            let mut bytes = bytes::Bytes::from(frame);
            let header =
                RequestHeader::decode(&mut bytes, CreateTopicsRequest::header_version(2)).unwrap();
            assert_eq!(header.request_api_key, ApiKey::CreateTopics as i16);
            assert_eq!(header.request_api_version, 2);
            assert_eq!(header.correlation_id, 1);
            assert_eq!(
                header.client_id.as_ref().map(ToString::to_string),
                Some("async-typed-test".to_owned())
            );

            assert_eq!(bytes.get_i32(), 1);
            let topic_name_len = usize::try_from(bytes.get_i16()).unwrap();
            assert_eq!(&bytes.copy_to_bytes(topic_name_len)[..], b"topic-a");
            assert_eq!(bytes.get_i32(), 1);
            assert_eq!(bytes.get_i16(), 1);
            assert_eq!(bytes.get_i32(), 0);
            assert_eq!(bytes.get_i32(), 0);
            assert_eq!(bytes.get_i32(), 10_000);
            assert_eq!(bytes.get_u8(), 0);
            assert!(!bytes.has_remaining());

            let mut response_frame = Vec::new();
            response_frame.extend_from_slice(&1i32.to_be_bytes());
            response_frame.extend_from_slice(&0i32.to_be_bytes());
            response_frame.extend_from_slice(&1i32.to_be_bytes());
            response_frame.extend_from_slice(&7i16.to_be_bytes());
            response_frame.extend_from_slice(b"topic-a");
            response_frame.extend_from_slice(&0i16.to_be_bytes());
            response_frame.extend_from_slice(&(-1i16).to_be_bytes());

            let total_len = i32::try_from(response_frame.len()).unwrap();
            socket.write_all(&total_len.to_be_bytes()).await.unwrap();
            socket.write_all(&response_frame).await.unwrap();
        });

        let mut client =
            AsyncKafkaClient::with_client_id(vec![addr.to_string()], "async-typed-test".to_owned())
                .await
                .unwrap();

        let response = client
            .create_topics(&[TopicConfig::new("topic-a")], Duration::from_secs(10))
            .await
            .unwrap();

        server.await.unwrap();
        assert_eq!(response.results.len(), 1);
        assert_eq!(response.results[0].name, "topic-a");
        assert_eq!(response.results[0].error_code, 0);
    }

    fn assert_no_host<T>(result: Result<T>) {
        assert!(matches!(
            result,
            Err(Error::Connection(ConnectionError::NoHostReachable))
        ));
    }
}
