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

use crate::configs::iroh::IrohConfig;
use crate::iroh::{COMPONENT, IROH_ALPN, listener};
use crate::shard::IggyShard;
use crate::shard::task_registry::ShutdownToken;
use iggy_common::IggyError;
use iroh::{Endpoint, SecretKey};
use rand::rng;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::rc::Rc;
use tracing::{error, info};

/// Starts the Iroh server on the current runtime.
pub async fn spawn_iroh_server(
    shard: Rc<IggyShard>,
    shutdown: ShutdownToken,
) -> Result<(), IggyError> {
    let config = shard.config.iroh.clone();

    run_iroh_server(config, shard, shutdown).await
}

async fn run_iroh_server(
    config: IrohConfig,
    shard: Rc<IggyShard>,
    shutdown: ShutdownToken,
) -> Result<(), IggyError> {
    let secret_key = load_or_create_secret_key(&config.secret_key_path)?;
    let endpoint = build_endpoint(&config, secret_key).await?;
    let endpoint_id = endpoint.id();

    info!(
        "{COMPONENT} server started. Endpoint id: {endpoint_id}, bind address: {}",
        config.bind_address
    );

    listener::start(endpoint, shard, shutdown).await
}

fn load_or_create_secret_key(path: &str) -> Result<SecretKey, IggyError> {
    let path = Path::new(path);
    if path.exists() {
        let data = fs::read_to_string(path).map_err(|error| {
            error!("{COMPONENT} failed to read secret key file {path:?}: {error}");
            IggyError::InvalidConfiguration
        })?;
        let key_bytes = hex::decode(data.trim()).map_err(|error| {
            error!("{COMPONENT} invalid secret key hex in {path:?}: {error}");
            IggyError::InvalidConfiguration
        })?;
        let key_bytes: [u8; 32] = key_bytes
            .as_slice()
            .try_into()
            .map_err(|_| IggyError::InvalidConfiguration)?;
        return Ok(SecretKey::from_bytes(&key_bytes));
    }

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|error| {
            error!("{COMPONENT} failed to create secret key directory {parent:?}: {error}");
            IggyError::InvalidConfiguration
        })?;
    }

    let secret_key = SecretKey::generate(&mut rng());
    let encoded = hex::encode(secret_key.to_bytes());
    fs::write(path, encoded.as_bytes()).map_err(|error| {
        error!("{COMPONENT} failed to write secret key file {path:?}: {error}");
        IggyError::InvalidConfiguration
    })?;

    Ok(secret_key)
}

async fn build_endpoint(
    config: &IrohConfig,
    secret_key: SecretKey,
) -> Result<Endpoint, IggyError> {
    let bind_address: SocketAddr = config.bind_address.parse().map_err(|error| {
        error!("{COMPONENT} invalid bind address {}: {error}", config.bind_address);
        IggyError::InvalidServerAddress
    })?;

    let mut builder = Endpoint::builder()
        .alpns(vec![IROH_ALPN.to_vec()])
        .secret_key(secret_key);

    builder = match bind_address {
        SocketAddr::V4(addr) => builder.bind_addr_v4(addr),
        SocketAddr::V6(addr) => builder.bind_addr_v6(addr),
    };

    builder.bind().await.map_err(|error| {
        error!("{COMPONENT} failed to bind endpoint: {error}");
        IggyError::CannotCreateEndpoint
    })
}
