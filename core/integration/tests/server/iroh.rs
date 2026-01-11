// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use iggy::prelude::{
    AutoLogin, Client, CompressionAlgorithm, Consumer, Credentials, Identifier, IggyExpiry,
    IggyMessage, IrohClient, IrohClientConfig, MaxTopicSize, Partitioning, PollingStrategy,
    TopicClient, StreamClient, MessageClient,
};
use iggy_common::defaults::{DEFAULT_ROOT_PASSWORD, DEFAULT_ROOT_USERNAME};
use integration::test_server::{IpAddrKind, TestServer};
use iroh::SecretKey;
use serial_test::serial;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::sleep;

const STREAM_NAME: &str = "iroh-stream";
const TOPIC_NAME: &str = "iroh-topic";
const PARTITION_ID: u32 = 1;

#[tokio::test]
#[serial]
async fn should_send_and_receive_messages_over_iroh() {
    let temp_dir = tempfile::tempdir().unwrap();
    let secret_key_path = temp_dir.path().join("iroh_secret_key");

    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let bind_addr = socket.local_addr().unwrap();
    drop(socket);

    let mut envs = HashMap::new();
    envs.insert("IGGY_IROH_ENABLED".to_string(), "true".to_string());
    envs.insert("IGGY_IROH_BIND_ADDRESS".to_string(), bind_addr.to_string());
    envs.insert(
        "IGGY_IROH_SECRET_KEY_PATH".to_string(),
        secret_key_path.display().to_string(),
    );

    let mut test_server = TestServer::new(Some(envs), true, None, IpAddrKind::V4);
    test_server.start();

    wait_for_secret_key(&secret_key_path).await;

    let endpoint_id = load_endpoint_id(&secret_key_path);

    let client_config = Arc::new(IrohClientConfig {
        endpoint_id: endpoint_id.clone(),
        auto_login: AutoLogin::Enabled(Credentials::UsernamePassword(
            DEFAULT_ROOT_USERNAME.to_string(),
            DEFAULT_ROOT_PASSWORD.to_string(),
        )),
        ..IrohClientConfig::default()
    });

    let client = IrohClient::create(client_config.clone()).await.unwrap();
    client.connect().await.unwrap();

    client.create_stream(STREAM_NAME).await.unwrap();
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            1,
            CompressionAlgorithm::default(),
            None,
            IggyExpiry::NeverExpire,
            MaxTopicSize::Unlimited,
        )
        .await
        .unwrap();

    let mut messages = vec![IggyMessage::builder()
        .payload("iroh-payload".into())
        .build()
        .unwrap()];

    client
        .send_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .unwrap();

    let second_client = IrohClient::create(client_config.clone()).await.unwrap();
    second_client.connect().await.unwrap();

    let polled = second_client
        .poll_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            Some(PARTITION_ID),
            &Consumer::default(),
            &PollingStrategy::offset(0),
            1,
            false,
        )
        .await
        .unwrap();

    assert_eq!(polled.messages.len(), 1);
    assert_eq!(polled.messages[0].payload, "iroh-payload".into());
}

async fn wait_for_secret_key(path: &Path) {
    for _ in 0..50 {
        if path.exists() {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("Iroh secret key file was not created.");
}

fn load_endpoint_id(path: &Path) -> String {
    let contents = std::fs::read_to_string(path).unwrap();
    let key_bytes = hex::decode(contents.trim()).unwrap();
    let key_bytes: [u8; 32] = key_bytes.as_slice().try_into().unwrap();
    SecretKey::from_bytes(&key_bytes).public().to_string()
}
