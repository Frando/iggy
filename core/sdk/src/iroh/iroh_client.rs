/* Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use crate::leader_aware::{LeaderRedirectionState, check_and_redirect_to_leader};
use crate::prelude::AutoLogin;
use iggy_binary_protocol::{
    BinaryClient, BinaryTransport, Client, PersonalAccessTokenClient, UserClient,
};

use crate::prelude::{IggyDuration, IggyError, IggyTimestamp, IrohClientConfig};
use async_broadcast::{Receiver, Sender, broadcast};
use async_trait::async_trait;
use bytes::Bytes;
use iggy_common::{
    ClientState, Command, Credentials, DiagnosticEvent, IrohConnectionStringOptions,
    TransportProtocol,
};
use iroh::{Endpoint, EndpointId, SecretKey};
use iroh::endpoint::Connection;
use quinn::{IdleTimeout, RecvStream, VarInt};
use rand::rng;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::sleep;
use tracing::{error, info, trace, warn};

const REQUEST_INITIAL_BYTES_LENGTH: usize = 4;
const RESPONSE_INITIAL_BYTES_LENGTH: usize = 8;
const NAME: &str = "Iggy";
const IROH_ALPN: &[u8] = b"iggy";

/// Iroh client for interacting with the Iggy API.
#[derive(Debug)]
pub struct IrohClient {
    pub(crate) endpoint: Endpoint,
    pub(crate) connection: Arc<Mutex<Option<Arc<Connection>>>>,
    pub(crate) config: Arc<IrohClientConfig>,
    pub(crate) state: Mutex<ClientState>,
    events: (Sender<DiagnosticEvent>, Receiver<DiagnosticEvent>),
    pub(crate) connected_at: Mutex<Option<IggyTimestamp>>,
    leader_redirection_state: Mutex<LeaderRedirectionState>,
    pub(crate) current_endpoint_id: Mutex<EndpointId>,
}

unsafe impl Send for IrohClient {}
unsafe impl Sync for IrohClient {}

impl Default for IrohClient {
    fn default() -> Self {
        let endpoint_id = SecretKey::generate(&mut rng()).public().to_string();
        let config = Arc::new(IrohClientConfig {
            endpoint_id,
            ..IrohClientConfig::default()
        });
        IrohClient::from_config_blocking(config).unwrap()
    }
}

#[async_trait]
impl Client for IrohClient {
    async fn connect(&self) -> Result<(), IggyError> {
        IrohClient::connect(self).await
    }

    async fn disconnect(&self) -> Result<(), IggyError> {
        IrohClient::disconnect(self).await
    }

    async fn shutdown(&self) -> Result<(), IggyError> {
        IrohClient::shutdown(self).await
    }

    async fn subscribe_events(&self) -> Receiver<DiagnosticEvent> {
        self.events.1.clone()
    }
}

#[async_trait]
impl BinaryTransport for IrohClient {
    async fn get_state(&self) -> ClientState {
        *self.state.lock().await
    }

    async fn set_state(&self, state: ClientState) {
        *self.state.lock().await = state;
    }

    async fn publish_event(&self, event: DiagnosticEvent) {
        if let Err(error) = self.events.0.broadcast(event).await {
            error!("Failed to send an Iroh diagnostic event: {error}");
        }
    }

    async fn send_with_response<T: Command>(&self, command: &T) -> Result<Bytes, IggyError> {
        command.validate()?;
        self.send_raw_with_response(command.code(), command.to_bytes())
            .await
    }

    async fn send_raw_with_response(&self, code: u32, payload: Bytes) -> Result<Bytes, IggyError> {
        let result = self.send_raw(code, payload.clone()).await;
        if result.is_ok() {
            return result;
        }

        let error = result.unwrap_err();
        if !matches!(
            error,
            IggyError::Disconnected | IggyError::EmptyResponse | IggyError::Unauthenticated
        ) {
            return Err(error);
        }

        if !self.config.reconnection.enabled {
            return Err(IggyError::Disconnected);
        }

        self.disconnect().await?;
        info!(
            "Reconnecting to the server: {}, by client",
            self.config.endpoint_id
        );
        self.connect().await?;
        self.send_raw(code, payload).await
    }

    fn get_heartbeat_interval(&self) -> IggyDuration {
        self.config.heartbeat_interval
    }
}

impl BinaryClient for IrohClient {}

impl IrohClient {
    /// Create a new Iroh client for the provided configuration.
    pub async fn create(config: Arc<IrohClientConfig>) -> Result<Self, IggyError> {
        let endpoint_id = EndpointId::from_str(&config.endpoint_id).map_err(|error| {
            error!("Invalid endpoint ID: {error}");
            IggyError::InvalidServerAddress
        })?;

        let transport = configure_transport(&config)?;
        let endpoint = Endpoint::builder()
            .transport_config(transport)
            .alpns(vec![IROH_ALPN.to_vec()])
            .bind()
            .await
            .map_err(|error| {
                error!("Failed to bind Iroh endpoint: {error}");
                IggyError::IrohError
            })?;

        Ok(IrohClient {
            endpoint,
            connection: Arc::new(Mutex::new(None)),
            config,
            state: Mutex::new(ClientState::Disconnected),
            events: broadcast(100),
            connected_at: Mutex::new(None),
            leader_redirection_state: Mutex::new(LeaderRedirectionState::new()),
            current_endpoint_id: Mutex::new(endpoint_id),
        })
    }

    /// Create a new Iroh client synchronously by blocking on the async constructor.
    pub fn from_config_blocking(config: Arc<IrohClientConfig>) -> Result<Self, IggyError> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| {
                error!("Failed to build tokio runtime: {error}");
                IggyError::InvalidConfiguration
            })?;
        rt.block_on(IrohClient::create(config))
    }

    /// Creates a new Iroh client for the provided configuration.
    pub fn new(endpoint_id: &str, auto_sign_in: AutoLogin) -> Result<Self, IggyError> {
        Self::from_config_blocking(Arc::new(IrohClientConfig {
            endpoint_id: endpoint_id.to_string(),
            auto_login: auto_sign_in,
            ..Default::default()
        }))
    }

    /// Create a new Iroh client from the provided connection string.
    pub fn from_connection_string(connection_string: &str) -> Result<Self, IggyError> {
        let (endpoint_id, auto_login, options) =
            parse_connection_string(connection_string)?;
        let config = Arc::new(IrohClientConfig::from((endpoint_id, auto_login, options)));
        IrohClient::from_config_blocking(config)
    }

    async fn handle_response(
        recv: &mut RecvStream,
        response_buffer_size: usize,
    ) -> Result<Bytes, IggyError> {
        let buffer = recv
            .read_to_end(response_buffer_size)
            .await
            .map_err(|error| {
                error!("Failed to read response data: {error}");
                IggyError::IrohError
            })?;
        if buffer.is_empty() {
            return Err(IggyError::EmptyResponse);
        }

        let status = u32::from_le_bytes(
            buffer[..4]
                .try_into()
                .map_err(|_| IggyError::InvalidNumberEncoding)?,
        );
        if status != 0 {
            error!(
                "Received an invalid response with status: {} ({}).",
                status,
                IggyError::from_code_as_string(status)
            );

            return Err(IggyError::from_code(status));
        }

        let length = u32::from_le_bytes(
            buffer[4..RESPONSE_INITIAL_BYTES_LENGTH]
                .try_into()
                .map_err(|_| IggyError::InvalidNumberEncoding)?,
        );
        trace!("Status: OK. Response length: {}", length);
        if length <= 1 {
            return Ok(Bytes::new());
        }

        Ok(Bytes::copy_from_slice(
            &buffer[RESPONSE_INITIAL_BYTES_LENGTH..RESPONSE_INITIAL_BYTES_LENGTH + length as usize],
        ))
    }

    async fn connect(&self) -> Result<(), IggyError> {
        loop {
            match self.get_state().await {
                ClientState::Shutdown => {
                    trace!("Cannot connect. Client is shutdown.");
                    return Err(IggyError::ClientShutdown);
                }
                ClientState::Connected
                | ClientState::Authenticating
                | ClientState::Authenticated => {
                    trace!("Client is already connected.");
                    return Ok(());
                }
                ClientState::Connecting => {
                    trace!("Client is already connecting.");
                    return Ok(());
                }
                _ => {}
            }

            self.set_state(ClientState::Connecting).await;
            if let Some(connected_at) = self.connected_at.lock().await.as_ref() {
                let now = IggyTimestamp::now();
                let elapsed = now.as_micros() - connected_at.as_micros();
                let interval = self.config.reconnection.reestablish_after.as_micros();
                trace!(
                    "Elapsed time since last connection: {}",
                    IggyDuration::from(elapsed)
                );
                if elapsed < interval {
                    let remaining = IggyDuration::from(interval - elapsed);
                    info!("Trying to connect to the server in: {remaining}");
                    sleep(remaining.get_duration()).await;
                }
            }

            let mut retry_count = 0;
            let connection;
            let remote_address;
            loop {
                let endpoint_id = self.current_endpoint_id.lock().await.clone();
                info!("{NAME} client is connecting to endpoint: {}...", endpoint_id);
                let connection_result = self
                    .endpoint
                    .connect(endpoint_id, IROH_ALPN)
                    .await;

                if connection_result.is_err() {
                    error!("Failed to connect to endpoint: {}", endpoint_id);
                    if !self.config.reconnection.enabled {
                        warn!("Automatic reconnection is disabled.");
                        return Err(IggyError::CannotEstablishConnection);
                    }

                    let unlimited_retries = self.config.reconnection.max_retries.is_none();
                    let max_retries = self.config.reconnection.max_retries.unwrap_or_default();
                    let max_retries_str =
                        if let Some(max_retries) = self.config.reconnection.max_retries {
                            max_retries.to_string()
                        } else {
                            "unlimited".to_string()
                        };

                    let interval_str = self.config.reconnection.interval.as_human_time_string();
                    warn!(
                        "{NAME} client: {} failed to connect (retry {}/{}), retrying in {}...",
                        endpoint_id,
                        retry_count,
                        max_retries_str,
                        interval_str
                    );

                    retry_count += 1;
                    if !unlimited_retries && retry_count > max_retries {
                        warn!("{NAME} client: {endpoint_id} reached max retries.");
                        return Err(IggyError::CannotEstablishConnection);
                    }

                    sleep(self.config.reconnection.interval.get_duration()).await;
                    continue;
                }

                connection = connection_result.unwrap();
                remote_address = connection.remote_address();
                info!("{NAME} client has connected to endpoint: {endpoint_id}");
                break;
            }

            let now = IggyTimestamp::now();
            info!(
                "{NAME} client has connected to endpoint: {remote_address} at {now}",
            );
            self.set_state(ClientState::Connected).await;
            self.connection.lock().await.replace(Arc::new(connection));
            self.connected_at.lock().await.replace(now);
            self.publish_event(DiagnosticEvent::Connected).await;

            let should_redirect = match &self.config.auto_login {
                AutoLogin::Disabled => {
                    info!("Automatic sign-in is disabled.");
                    false
                }
                AutoLogin::Enabled(credentials) => {
                    info!("{NAME} client: {} is signing in...", self.config.endpoint_id);
                    self.set_state(ClientState::Authenticating).await;
                    match credentials {
                        Credentials::UsernamePassword(username, password) => {
                            self.login_user(username, password).await?;
                            self.publish_event(DiagnosticEvent::SignedIn).await;
                            info!(
                                "{NAME} client: {} has signed in with the user credentials, username: {username}",
                                self.config.endpoint_id
                            );
                        }
                        Credentials::PersonalAccessToken(token) => {
                            self.login_with_personal_access_token(token).await?;
                            self.publish_event(DiagnosticEvent::SignedIn).await;
                            info!(
                                "{NAME} client: {} has signed in with a personal access token.",
                                self.config.endpoint_id
                            );
                        }
                    }

                    self.handle_leader_redirection().await?
                }
            };

            if should_redirect {
                continue;
            }

            return Ok(());
        }
    }

    async fn shutdown(&self) -> Result<(), IggyError> {
        match self.get_state().await {
            ClientState::Shutdown => {
                trace!("Cannot shutdown. Client is already shutdown.");
                return Err(IggyError::ClientShutdown);
            }
            ClientState::Disconnected => {
                trace!("Cannot shutdown. Client is disconnected.");
            }
            _ => {}
        }

        let connection = self.connection.lock().await.take();
        if let Some(connection) = connection {
            connection.close(0u32.into(), b"");
        }
        self.disconnect().await?;
        self.endpoint.close().await;
        self.set_state(ClientState::Shutdown).await;
        self.publish_event(DiagnosticEvent::Shutdown).await;
        info!("{NAME} Iroh client has been shutdown.");
        Ok(())
    }

    async fn disconnect(&self) -> Result<(), IggyError> {
        if self.get_state().await == ClientState::Disconnected {
            return Ok(());
        }

        info!(
            "{NAME} client: {} is disconnecting from server...",
            self.config.endpoint_id
        );
        self.set_state(ClientState::Disconnected).await;
        if let Some(connection) = self.connection.lock().await.take() {
            connection.close(0u32.into(), b"");
        }
        self.publish_event(DiagnosticEvent::Disconnected).await;
        let now = IggyTimestamp::now();
        info!(
            "{NAME} client: {} has disconnected from server at: {now}.",
            self.config.endpoint_id
        );
        Ok(())
    }

    async fn send_raw(&self, code: u32, payload: Bytes) -> Result<Bytes, IggyError> {
        match self.get_state().await {
            ClientState::Shutdown => {
                trace!("Cannot send data. Client is shutdown.");
                return Err(IggyError::ClientShutdown);
            }
            ClientState::Disconnected => {
                trace!(
                    "Cannot send data. Client is not connected.",
                );
                return Err(IggyError::NotConnected);
            }
            ClientState::Connecting => {
                trace!("Cannot send data. Client is still connecting.");
                return Err(IggyError::NotConnected);
            }
            _ => {}
        }

        let connection = self.connection.clone();
        let response_buffer_size = self.config.response_buffer_size;
        tokio::spawn(async move {
            let connection = connection.lock().await;
            if let Some(connection) = connection.as_ref() {
                let payload_length = payload.len() + REQUEST_INITIAL_BYTES_LENGTH;
                let (mut send, mut recv) = connection.open_bi().await.map_err(|error| {
                    error!("Failed to open a bidirectional stream: {error}");
                    IggyError::IrohError
                })?;
                trace!("Sending an Iroh request with code: {code}");
                send.write_all(&(payload_length as u32).to_le_bytes())
                    .await
                    .map_err(|error| {
                        error!("Failed to write payload length: {error}");
                        IggyError::IrohError
                    })?;
                send.write_all(&code.to_le_bytes()).await.map_err(|error| {
                    error!("Failed to write payload code: {error}");
                    IggyError::IrohError
                })?;
                send.write_all(&payload).await.map_err(|error| {
                    error!("Failed to write payload: {error}");
                    IggyError::IrohError
                })?;
                send.finish().map_err(|error| {
                    error!("Failed to finish sending data: {error}");
                    IggyError::IrohError
                })?;
                trace!("Sent an Iroh request with code: {code}, waiting for a response...");
                return IrohClient::handle_response(&mut recv, response_buffer_size as usize).await;
            }

            error!("Cannot send data. Client is not connected.");
            Err(IggyError::NotConnected)
        })
        .await
        .map_err(|e| {
            error!("Task execution failed during Iroh request: {}", e);
            IggyError::IrohError
        })?
    }

    pub(crate) async fn handle_leader_redirection(&self) -> Result<bool, IggyError> {
        let current_endpoint = self.current_endpoint_id.lock().await.to_string();
        let leader_address = check_and_redirect_to_leader(self, &current_endpoint, TransportProtocol::Iroh).await?;

        if let Some(new_leader_address) = leader_address {
            let mut redirection_state = self.leader_redirection_state.lock().await;
            if !redirection_state.can_redirect() {
                warn!("Maximum leader redirections reached, continuing with current connection");
                return Ok(false);
            }

            info!(
                "Current node is not leader, redirecting to leader at: {}",
                new_leader_address
            );
            redirection_state.increment_redirect(new_leader_address.clone());
            drop(redirection_state);

            self.connected_at.lock().await.take();
            self.disconnect().await?;
            let endpoint_id = EndpointId::from_str(&new_leader_address).map_err(|error| {
                error!("Invalid endpoint ID: {error}");
                IggyError::InvalidServerAddress
            })?;
            *self.current_endpoint_id.lock().await = endpoint_id;

            Ok(true)
        } else {
            self.leader_redirection_state.lock().await.reset();
            Ok(false)
        }
    }
}

fn configure_transport(config: &IrohClientConfig) -> Result<quinn::TransportConfig, IggyError> {
    let max_concurrent_bidi_streams = VarInt::try_from(config.max_concurrent_bidi_streams);
    if max_concurrent_bidi_streams.is_err() {
        error!(
            "Invalid 'max_concurrent_bidi_streams': {}",
            config.max_concurrent_bidi_streams
        );
        return Err(IggyError::InvalidConfiguration);
    }

    let receive_window = VarInt::try_from(config.receive_window);
    if receive_window.is_err() {
        error!("Invalid 'receive_window': {}", config.receive_window);
        return Err(IggyError::InvalidConfiguration);
    }

    let mut transport = quinn::TransportConfig::default();
    transport.initial_mtu(config.initial_mtu);
    transport.send_window(config.send_window);
    transport.receive_window(receive_window.unwrap());
    transport.datagram_send_buffer_size(config.datagram_send_buffer_size as usize);
    transport.max_concurrent_bidi_streams(max_concurrent_bidi_streams.unwrap());
    if config.keep_alive_interval > 0 {
        transport.keep_alive_interval(Some(Duration::from_millis(config.keep_alive_interval)));
    }
    if config.max_idle_timeout > 0 {
        let max_idle_timeout =
            IdleTimeout::try_from(Duration::from_millis(config.max_idle_timeout));
        if max_idle_timeout.is_err() {
            error!("Invalid 'max_idle_timeout': {}", config.max_idle_timeout);
            return Err(IggyError::InvalidConfiguration);
        }
        transport.max_idle_timeout(Some(max_idle_timeout.unwrap()));
    }

    Ok(transport)
}

fn parse_connection_string(
    connection_string: &str,
) -> Result<(String, AutoLogin, IrohConnectionStringOptions), IggyError> {
    if connection_string.is_empty() {
        return Err(IggyError::InvalidConnectionString);
    }

    if !connection_string.starts_with("iggy+iroh://") {
        return Err(IggyError::InvalidConnectionString);
    }

    let connection_string = connection_string.replace("iggy+iroh://", "");
    let parts = connection_string.split('@').collect::<Vec<&str>>();
    if parts.len() != 2 {
        return Err(IggyError::InvalidConnectionString);
    }

    let credentials = parts[0].split(':').collect::<Vec<&str>>();
    let mut auto_login = AutoLogin::Disabled;
    if credentials.len() == 1 {
        if credentials[0].is_empty() {
            return Err(IggyError::InvalidConnectionString);
        }
        auto_login = AutoLogin::Enabled(Credentials::PersonalAccessToken(
            credentials[0].to_owned(),
        ));
    } else if credentials.len() == 2 {
        let username = credentials[0];
        let password = credentials[1];
        if username.is_empty() || password.is_empty() {
            return Err(IggyError::InvalidConnectionString);
        }
        auto_login = AutoLogin::Enabled(Credentials::UsernamePassword(
            username.to_owned(),
            password.to_owned(),
        ));
    } else {
        return Err(IggyError::InvalidConnectionString);
    }

    let endpoint_and_options = parts[1].split('?').collect::<Vec<&str>>();
    if endpoint_and_options.len() > 2 {
        return Err(IggyError::InvalidConnectionString);
    }

    let endpoint_id = endpoint_and_options[0];
    if endpoint_id.is_empty() {
        return Err(IggyError::InvalidConnectionString);
    }

    let options = if let Some(options) = endpoint_and_options.get(1) {
        IrohConnectionStringOptions::parse_options(options)?
    } else {
        IrohConnectionStringOptions::default()
    };

    Ok((endpoint_id.to_owned(), auto_login, options))
}
