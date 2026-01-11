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

use super::{PooledBuffer, Sender};
use crate::IggyError;
use compio::buf::{IoBufMut, SetBufInit};
use quinn::{ClosedStream, RecvStream, SendStream, WriteError};
use tracing::{debug, error};

const COMPONENT: &str = "IROH";
const STATUS_OK: &[u8] = &[0; 4];

#[derive(Debug)]
pub struct IrohSender {
    pub(crate) send: SendStream,
    pub(crate) recv: RecvStream,
}

impl Sender for IrohSender {
    /// Reads data from the Iroh stream directly into the buffer.
    async fn read<B: IoBufMut>(&mut self, mut buffer: B) -> (Result<(), IggyError>, B) {
        let len = buffer.buf_capacity();
        let slice = unsafe { std::slice::from_raw_parts_mut(buffer.as_buf_mut_ptr(), len) };
        match self.recv.read_exact(slice).await {
            Ok(()) => {
                unsafe { buffer.set_buf_init(len) };
                (Ok(()), buffer)
            }
            Err(error) => {
                error!("Failed to read from the stream: {:?}", error);
                (Err(IggyError::IrohError), buffer)
            }
        }
    }

    async fn send_empty_ok_response(&mut self) -> Result<(), IggyError> {
        self.send_ok_response(&[]).await
    }

    async fn send_ok_response(&mut self, payload: &[u8]) -> Result<(), IggyError> {
        self.send_response(STATUS_OK, payload).await
    }

    async fn send_error_response(&mut self, error: IggyError) -> Result<(), IggyError> {
        self.send_response(&error.as_code().to_le_bytes(), &[]).await
    }

    async fn shutdown(&mut self) -> Result<(), IggyError> {
        Ok(())
    }

    async fn send_ok_response_vectored(
        &mut self,
        length: &[u8],
        slices: Vec<PooledBuffer>,
    ) -> Result<(), IggyError> {
        debug!("Sending vectored response with status: {:?}...", STATUS_OK);

        let headers = [STATUS_OK, length].concat();
        self.send
            .write_all(&headers)
            .await
            .map_err(|e: WriteError| {
                error!("{COMPONENT} (error: {e}) - failed to write headers to stream");
                IggyError::IrohError
            })?;

        let mut total_bytes_written = 0;

        for slice in slices {
            let slice_data = &*slice;
            if !slice_data.is_empty() {
                self.send
                    .write_all(slice_data)
                    .await
                    .map_err(|e: WriteError| {
                        error!("{COMPONENT} (error: {e}) - failed to write slice to stream");
                        IggyError::IrohError
                    })?;

                total_bytes_written += slice_data.len();
            }
        }

        debug!(
            "Sent vectored response: {} bytes of payload",
            total_bytes_written
        );

        self.send.finish().map_err(|e: ClosedStream| {
            error!("{COMPONENT} (error: {e}) - failed to finish send stream");
            IggyError::IrohError
        })?;

        debug!("Sent vectored response with status: {:?}", STATUS_OK);
        Ok(())
    }
}

impl IrohSender {
    async fn send_response(&mut self, status: &[u8], payload: &[u8]) -> Result<(), IggyError> {
        debug!(
            "Sending response of len: {} with status: {:?}...",
            payload.len(),
            status
        );
        let length = (payload.len() as u32).to_le_bytes();
        self.send
            .write_all(&[status, &length, payload].as_slice().concat())
            .await
            .map_err(|e: WriteError| {
                error!("{COMPONENT} (error: {e}) - failed to write buffer to the stream");
                IggyError::IrohError
            })?;
        self.send.finish().map_err(|e: ClosedStream| {
            error!("{COMPONENT} (error: {e}) - failed to finish send stream");
            IggyError::IrohError
        })?;
        debug!("Sent response with status: {:?}", status);
        Ok(())
    }
}
