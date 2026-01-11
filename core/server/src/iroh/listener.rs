/*
 * Licensed to the Apache Software Foundation (ASF) under one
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

use crate::binary::command::{ServerCommand, ServerCommandHandler};
use crate::iroh::COMPONENT;
use crate::shard::IggyShard;
use crate::shard::task_registry::ShutdownToken;
use crate::streaming::session::Session;
use anyhow::anyhow;
use iggy_common::{GET_CLUSTER_METADATA_CODE, IggyError, SenderKind, TransportProtocol};
use iroh::{Endpoint, endpoint::Connection};
use quinn::ConnectionError as QuinnConnectionError;
use std::rc::Rc;
use tracing::{error, info, trace};

const INITIAL_BYTES_LENGTH: usize = 4;

pub async fn start(
    endpoint: Endpoint,
    shard: Rc<IggyShard>,
    shutdown: ShutdownToken,
) -> Result<(), IggyError> {
    loop {
        tokio::select! {
            _ = shutdown.wait() => {
                info!("{COMPONENT} listener received shutdown signal, closing endpoint.");
                endpoint.close().await;
                break;
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else {
                    info!("{COMPONENT} endpoint closed.");
                    break;
                };

                let remote_addr = incoming.remote_address();
                trace!("{COMPONENT} incoming connection from {remote_addr}");
                if shard.is_shutting_down() {
                    info!("{COMPONENT} rejecting new connection from {remote_addr} during shutdown");
                    continue;
                }
                let accept = match incoming.accept() {
                    Ok(accept) => accept,
                    Err(error) => {
                        error!("{COMPONENT} failed to accept incoming connection: {error}");
                        continue;
                    }
                };

                match accept.await {
                    Ok(connection) => {
                        if let Err(error) = handle_connection(connection, shard.clone()).await {
                            error!("{COMPONENT} connection from {remote_addr} failed: {error}");
                        }
                    }
                    Err(error) => {
                        error!("{COMPONENT} failed to establish connection from {remote_addr}: {error}");
                    }
                }
            }
        }
    }

    Ok(())
}

async fn handle_connection(
    connection: Connection,
    shard: Rc<IggyShard>,
) -> Result<(), IggyError> {
    let remote_addr = connection.remote_address();
    info!("{COMPONENT} client has connected: {remote_addr}");
    let session = Rc::new(shard.add_client(&remote_addr, TransportProtocol::Iroh));
    let client_id = session.client_id;

    loop {
        match connection.accept_bi().await {
            Ok(stream) => {
                if let Err(error) = handle_stream(stream, shard.clone(), &session).await {
                    error!("{COMPONENT} stream from {remote_addr} failed: {error}");
                }
            }
            Err(QuinnConnectionError::ApplicationClosed { .. }) => {
                info!("{COMPONENT} connection from {remote_addr} closed.");
                break;
            }
            Err(error) => {
                error!("{COMPONENT} error while accepting stream: {error}");
                return Err(IggyError::IrohError);
            }
        }
    }

    shard.delete_client(client_id);
    info!("{COMPONENT} connection {client_id} closed");
    Ok(())
}

type BiStream = (quinn::SendStream, quinn::RecvStream);

async fn handle_stream(
    stream: BiStream,
    shard: Rc<IggyShard>,
    session: &Session,
) -> anyhow::Result<()> {
    let (send_stream, mut recv_stream) = stream;
    let mut length_buffer = [0u8; INITIAL_BYTES_LENGTH];
    let mut code_buffer = [0u8; INITIAL_BYTES_LENGTH];

    recv_stream.read_exact(&mut length_buffer).await?;
    recv_stream.read_exact(&mut code_buffer).await?;

    let length = u32::from_le_bytes(length_buffer);
    let code = u32::from_le_bytes(code_buffer);
    trace!("{COMPONENT} received request length {length}, code {code}");

    let mut sender = SenderKind::get_iroh_sender(send_stream, recv_stream);

    let command = match ServerCommand::from_code_and_reader(code, &mut sender, length - 4).await {
        Ok(command) => command,
        Err(error) => {
            sender.send_error_response(error.clone()).await?;
            return Err(anyhow!("Failed to parse command: {error}"));
        }
    };

    trace!("{COMPONENT} received command: {command}, payload size: {length}");

    match command.handle(&mut sender, length, session, &shard).await {
        Ok(_) => {
            trace!(
                "Command handled successfully, session: {:?}. {COMPONENT} response sent.",
                session
            );
            Ok(())
        }
        Err(error) => {
            if code == GET_CLUSTER_METADATA_CODE && matches!(error, IggyError::FeatureUnavailable) {
                sender.send_error_response(error).await?;
                trace!("{COMPONENT} error response was sent.");
                Ok(())
            } else {
                error!(
                    "Command failed, session: {:?}, error: {error}.",
                    session
                );
                if matches!(error, IggyError::ClientNotFound(_) | IggyError::StaleClient) {
                    sender.send_error_response(error.clone()).await?;
                    trace!("{COMPONENT} error response was sent.");
                    Err(anyhow!("Client invalid: {error}"))
                } else {
                    sender.send_error_response(error).await?;
                    trace!("{COMPONENT} error response was sent.");
                    Ok(())
                }
            }
        }
    }
}
