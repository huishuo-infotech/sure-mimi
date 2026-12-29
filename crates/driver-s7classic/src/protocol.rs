//! Pure-Rust async RFC1006 (TPKT) + COTP (ISO 8073) + S7Comm Classic Put/Get client.

use crate::address::S7Area;
use crate::config::S7ClassicConfig;
use std::sync::atomic::{AtomicU16, Ordering};
use suremimi_driver_sdk::{DriverError, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const TPKT_VERSION: u8 = 0x03;
const S7_PROTOCOL_ID: u8 = 0x32;
const S7_ROSCTR_JOB: u8 = 0x01;
const S7_ROSCTR_ACK_DATA: u8 = 0x03;
const S7_FUNC_SETUP_COMM: u8 = 0xF0;
const S7_FUNC_READ_VAR: u8 = 0x04;
const S7_FUNC_WRITE_VAR: u8 = 0x05;

/// Async ISO-on-TCP S7 Classic client (single TCP session with negotiated PDU size).
pub struct S7ClassicClient {
    stream: TcpStream,
    pdu_size: u16,
    pdu_ref: AtomicU16,
    io_timeout: std::time::Duration,
}

impl S7ClassicClient {
    /// Establish TCP + COTP CR/CC + S7 SetupCommunication handshake.
    pub async fn connect(cfg: &S7ClassicConfig) -> Result<Self> {
        let addr = cfg.socket_addr();
        let stream = timeout(cfg.connect_timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| DriverError::Timeout {
                operation: format!("connect {addr}"),
                timeout_ms: cfg.connect_timeout.as_millis() as u64,
            })?
            .map_err(|e| DriverError::ConnectionFailed {
                endpoint: addr.clone(),
                reason: e.to_string(),
            })?;
        let _ = stream.set_nodelay(true);

        let mut client = Self {
            stream,
            pdu_size: cfg.requested_pdu_size,
            pdu_ref: AtomicU16::new(1),
            io_timeout: cfg.io_timeout,
        };

        client.cotp_connect(cfg).await?;
        client.setup_communication(cfg.requested_pdu_size).await?;
        Ok(client)
    }

    /// Negotiated S7 PDU size in bytes (typically 240 on S7-300/ET200S, 480–960 on S7-400/1500).
    pub fn pdu_size(&self) -> u16 {
        self.pdu_size
    }

    fn next_ref(&self) -> u16 {
        self.pdu_ref.fetch_add(1, Ordering::Relaxed)
    }

    async fn send_tpkt(&mut self, payload: &[u8]) -> Result<()> {
        let total_len = (4 + payload.len()) as u16;
        let mut frame = Vec::with_capacity(total_len as usize);
        frame.push(TPKT_VERSION);
        frame.push(0x00);
        frame.extend_from_slice(&total_len.to_be_bytes());
        frame.extend_from_slice(payload);

        timeout(self.io_timeout, self.stream.write_all(&frame))
            .await
            .map_err(|_| DriverError::Timeout {
                operation: "s7classic_write".into(),
                timeout_ms: self.io_timeout.as_millis() as u64,
            })?
            .map_err(|e| DriverError::Protocol(format!("S7 classic TCP write failed: {e}")))
    }

    async fn recv_tpkt(&mut self) -> Result<Vec<u8>> {
        let mut hdr = [0u8; 4];
        timeout(self.io_timeout, self.stream.read_exact(&mut hdr))
            .await
            .map_err(|_| DriverError::Timeout {
                operation: "s7classic_write".into(),
                timeout_ms: self.io_timeout.as_millis() as u64,
            })?
            .map_err(|e| DriverError::Protocol(format!("S7 classic TCP read header failed: {e}")))?;

        if hdr[0] != TPKT_VERSION {
            return Err(DriverError::Protocol(format!(
                "invalid TPKT version 0x{:02X} (expected 0x03)",
                hdr[0]
            )));
        }
        let total_len = u16::from_be_bytes([hdr[2], hdr[3]]) as usize;
        if total_len < 4 {
            return Err(DriverError::Protocol(format!(
                "invalid TPKT length {total_len}"
            )));
        }
        let mut body = vec![0u8; total_len - 4];
        timeout(self.io_timeout, self.stream.read_exact(&mut body))
            .await
            .map_err(|_| DriverError::Timeout {
                operation: "s7classic_write".into(),
                timeout_ms: self.io_timeout.as_millis() as u64,
            })?
            .map_err(|e| DriverError::Protocol(format!("S7 classic TCP read body failed: {e}")))?;
        Ok(body)
    }

    async fn cotp_connect(&mut self, cfg: &S7ClassicConfig) -> Result<()> {
        let local = cfg.local_tsap.to_be_bytes();
        let remote = cfg.remote_tsap.to_be_bytes();
        let cotp_cr: [u8; 18] = [
            0x11, // LI = 17 bytes follow
            0xE0, // CR (Connect Request)
            0x00, 0x00, // Dst Ref
            0x00, 0x01, // Src Ref
            0x00, // Class 0
            0xC0, 0x01, 0x0A, // TPDU size = 1024
            0xC1, 0x02, local[0], local[1], // Src TSAP
            0xC2, 0x02, remote[0], remote[1], // Dst TSAP
        ];
        self.send_tpkt(&cotp_cr).await?;
        let resp = self.recv_tpkt().await?;
        if resp.len() < 2 || (resp[1] & 0xF0) != 0xD0 {
            return Err(DriverError::ConnectionFailed {
                endpoint: cfg.socket_addr(),
                reason: format!(
                    "COTP connect rejected (pdu_type=0x{:02X})",
                    resp.get(1).copied().unwrap_or(0)
                ),
            });
        }
        Ok(())
    }

    async fn setup_communication(&mut self, requested_pdu: u16) -> Result<()> {
        let pdu_ref = self.next_ref().to_be_bytes();
        let pdu_be = requested_pdu.to_be_bytes();
        let mut payload = Vec::with_capacity(21);
        // COTP DT Data header
        payload.extend_from_slice(&[0x02, 0xF0, 0x80]);
        // S7 Header (10 bytes)
        payload.extend_from_slice(&[
            S7_PROTOCOL_ID,
            S7_ROSCTR_JOB,
            0x00,
            0x00,
            pdu_ref[0],
            pdu_ref[1],
            0x00,
            0x08, // param length
            0x00,
            0x00, // data length
        ]);
        // S7 SetupCommunication Param (8 bytes)
        payload.extend_from_slice(&[
            S7_FUNC_SETUP_COMM,
            0x00,
            0x00,
            0x01, // Max AmQ calling
            0x00,
            0x01, // Max AmQ called
            pdu_be[0],
            pdu_be[1],
        ]);

        self.send_tpkt(&payload).await?;
        let resp = self.recv_tpkt().await?;
        let s7 = strip_cotp_dt(&resp)?;
        check_s7_ack(s7, "SetupCommunication")?;
        if s7.len() < 20 {
            return Err(DriverError::Protocol(format!(
                "SetupCommunication response too short ({} bytes)",
                s7.len()
            )));
        }
        let negotiated = u16::from_be_bytes([s7[18], s7[19]]);
        if negotiated < 64 {
            return Err(DriverError::Protocol(format!(
                "invalid negotiated S7 PDU size {negotiated}"
            )));
        }
        self.pdu_size = negotiated;
        Ok(())
    }

    /// Read a contiguous byte range from an S7 area, automatically splitting across multiple PDUs.
    pub async fn read_area(
        &mut self,
        area: S7Area,
        db_number: u16,
        start_byte: u32,
        total_len: usize,
    ) -> Result<Vec<u8>> {
        if total_len == 0 {
            return Ok(Vec::new());
        }
        // Overhead in Ack_Data response: 12B S7 header + 2B param + 4B data item header = 18B
        let max_chunk = (self.pdu_size as usize).saturating_sub(18).max(16);
        let mut out = Vec::with_capacity(total_len);
        let mut offset = 0usize;
        while offset < total_len {
            let chunk_len = (total_len - offset).min(max_chunk);
            let chunk = self
                .read_area_chunk(area, db_number, start_byte + offset as u32, chunk_len as u16)
                .await?;
            out.extend_from_slice(&chunk);
            offset += chunk_len;
        }
        Ok(out)
    }

    async fn read_area_chunk(
        &mut self,
        area: S7Area,
        db_number: u16,
        start_byte: u32,
        byte_len: u16,
    ) -> Result<Vec<u8>> {
        let pdu_ref = self.next_ref().to_be_bytes();
        let bit_addr = start_byte.saturating_mul(8);
        let len_be = byte_len.to_be_bytes();
        let db_be = if area == S7Area::DataBlock {
            db_number.to_be_bytes()
        } else {
            [0x00, 0x00]
        };

        let mut payload = Vec::with_capacity(27);
        payload.extend_from_slice(&[0x02, 0xF0, 0x80]); // COTP DT
        payload.extend_from_slice(&[
            S7_PROTOCOL_ID,
            S7_ROSCTR_JOB,
            0x00,
            0x00,
            pdu_ref[0],
            pdu_ref[1],
            0x00,
            0x0E, // param len = 14
            0x00,
            0x00, // data len = 0
        ]);
        payload.extend_from_slice(&[
            S7_FUNC_READ_VAR,
            0x01, // item count = 1
            0x12, // variable specification
            0x0A, // length of following address spec
            0x10, // syntax id: S7ANY
            0x02, // transport size: BYTE
            len_be[0],
            len_be[1],
            db_be[0],
            db_be[1],
            area.code(),
            ((bit_addr >> 16) & 0xFF) as u8,
            ((bit_addr >> 8) & 0xFF) as u8,
            (bit_addr & 0xFF) as u8,
        ]);

        self.send_tpkt(&payload).await?;
        let resp = self.recv_tpkt().await?;
        let s7 = strip_cotp_dt(&resp)?;
        check_s7_ack(s7, "ReadVar")?;

        let param_len = u16::from_be_bytes([s7[6], s7[7]]) as usize;
        let data_start = 12 + param_len;
        if s7.len() < data_start + 4 {
            return Err(DriverError::Protocol(format!(
                "S7 ReadVar response missing data item (len={})",
                s7.len()
            )));
        }
        let item = &s7[data_start..];
        let return_code = item[0];
        if return_code != 0xFF {
            return Err(DriverError::Protocol(format!(
                "S7 ReadVar item error 0x{return_code:02X} ({}) at area=0x{:02X} db={db_number} byte={start_byte}",
                s7_item_error_text(return_code),
                area.code()
            )));
        }
        let transport_size = item[1];
        let raw_len = u16::from_be_bytes([item[2], item[3]]) as usize;
        let actual_bytes = match transport_size {
            0x03 | 0x04 | 0x05 => raw_len / 8,
            _ => raw_len,
        };
        if item.len() < 4 + actual_bytes || actual_bytes < byte_len as usize {
            return Err(DriverError::Protocol(format!(
                "S7 ReadVar truncated payload: expected {byte_len}B, got {actual_bytes}B"
            )));
        }
        Ok(item[4..4 + byte_len as usize].to_vec())
    }

    /// Write a single bit (`Bool`) directly via S7 WriteVar (`transport_size = 0x01`).
    pub async fn write_bit(
        &mut self,
        area: S7Area,
        db_number: u16,
        byte_offset: u32,
        bit_offset: u8,
        value: bool,
    ) -> Result<()> {
        let pdu_ref = self.next_ref().to_be_bytes();
        let bit_addr = byte_offset.saturating_mul(8) + (bit_offset & 0x07) as u32;
        let db_be = if area == S7Area::DataBlock {
            db_number.to_be_bytes()
        } else {
            [0x00, 0x00]
        };

        let mut payload = Vec::with_capacity(32);
        payload.extend_from_slice(&[0x02, 0xF0, 0x80]); // COTP DT
        payload.extend_from_slice(&[
            S7_PROTOCOL_ID,
            S7_ROSCTR_JOB,
            0x00,
            0x00,
            pdu_ref[0],
            pdu_ref[1],
            0x00,
            0x0E, // param len = 14
            0x00,
            0x05, // data len = 5
        ]);
        payload.extend_from_slice(&[
            S7_FUNC_WRITE_VAR,
            0x01,
            0x12,
            0x0A,
            0x10,
            0x01, // transport size: BIT
            0x00,
            0x01, // count = 1 bit
            db_be[0],
            db_be[1],
            area.code(),
            ((bit_addr >> 16) & 0xFF) as u8,
            ((bit_addr >> 8) & 0xFF) as u8,
            (bit_addr & 0xFF) as u8,
        ]);
        payload.extend_from_slice(&[
            0x00, // reserved
            0x03, // data transport size: BIT
            0x00,
            0x01, // length = 1 bit
            if value { 0x01 } else { 0x00 },
        ]);

        self.send_tpkt(&payload).await?;
        let resp = self.recv_tpkt().await?;
        let s7 = strip_cotp_dt(&resp)?;
        check_s7_ack(s7, "WriteBit")?;
        let param_len = u16::from_be_bytes([s7[6], s7[7]]) as usize;
        let rc = s7.get(12 + param_len).copied().unwrap_or(0);
        if rc != 0xFF {
            return Err(DriverError::Protocol(format!(
                "S7 WriteBit error 0x{rc:02X} ({})",
                s7_item_error_text(rc)
            )));
        }
        Ok(())
    }

    /// Write a contiguous byte slice to an S7 area, chunked to negotiated PDU size.
    pub async fn write_area(
        &mut self,
        area: S7Area,
        db_number: u16,
        start_byte: u32,
        data: &[u8],
    ) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        // Overhead in WriteVar Job: 10B S7 hdr + 14B param + 4B data hdr = 28B
        let max_chunk = (self.pdu_size as usize).saturating_sub(28).max(16);
        let mut offset = 0usize;
        while offset < data.len() {
            let chunk_len = (data.len() - offset).min(max_chunk);
            self.write_area_chunk(
                area,
                db_number,
                start_byte + offset as u32,
                &data[offset..offset + chunk_len],
            )
            .await?;
            offset += chunk_len;
        }
        Ok(())
    }

    async fn write_area_chunk(
        &mut self,
        area: S7Area,
        db_number: u16,
        start_byte: u32,
        chunk: &[u8],
    ) -> Result<()> {
        let pdu_ref = self.next_ref().to_be_bytes();
        let bit_addr = start_byte.saturating_mul(8);
        let len_be = (chunk.len() as u16).to_be_bytes();
        let data_len_be = ((4 + chunk.len()) as u16).to_be_bytes();
        let bit_len_be = ((chunk.len() as u16).saturating_mul(8)).to_be_bytes();
        let db_be = if area == S7Area::DataBlock {
            db_number.to_be_bytes()
        } else {
            [0x00, 0x00]
        };

        let mut payload = Vec::with_capacity(31 + chunk.len());
        payload.extend_from_slice(&[0x02, 0xF0, 0x80]); // COTP DT
        payload.extend_from_slice(&[
            S7_PROTOCOL_ID,
            S7_ROSCTR_JOB,
            0x00,
            0x00,
            pdu_ref[0],
            pdu_ref[1],
            0x00,
            0x0E, // param len = 14
            data_len_be[0],
            data_len_be[1],
        ]);
        payload.extend_from_slice(&[
            S7_FUNC_WRITE_VAR,
            0x01,
            0x12,
            0x0A,
            0x10,
            0x02, // transport size: BYTE
            len_be[0],
            len_be[1],
            db_be[0],
            db_be[1],
            area.code(),
            ((bit_addr >> 16) & 0xFF) as u8,
            ((bit_addr >> 8) & 0xFF) as u8,
            (bit_addr & 0xFF) as u8,
        ]);
        payload.extend_from_slice(&[
            0x00, // reserved
            0x04, // data transport size: BYTE/WORD/DWORD (length in bits)
            bit_len_be[0],
            bit_len_be[1],
        ]);
        payload.extend_from_slice(chunk);

        self.send_tpkt(&payload).await?;
        let resp = self.recv_tpkt().await?;
        let s7 = strip_cotp_dt(&resp)?;
        check_s7_ack(s7, "WriteVar")?;
        let param_len = u16::from_be_bytes([s7[6], s7[7]]) as usize;
        let rc = s7.get(12 + param_len).copied().unwrap_or(0);
        if rc != 0xFF {
            return Err(DriverError::Protocol(format!(
                "S7 WriteVar error 0x{rc:02X} ({})",
                s7_item_error_text(rc)
            )));
        }
        Ok(())
    }
}

fn strip_cotp_dt(resp: &[u8]) -> Result<&[u8]> {
    if resp.len() < 3 {
        return Err(DriverError::Protocol("COTP DT frame too short".into()));
    }
    let li = resp[0] as usize;
    if resp.len() < li + 1 || resp[1] != 0xF0 {
        return Err(DriverError::Protocol(format!(
            "unexpected COTP PDU type 0x{:02X} (expected 0xF0 DT)",
            resp[1]
        )));
    }
    Ok(&resp[li + 1..])
}

fn check_s7_ack(s7: &[u8], op: &str) -> Result<()> {
    if s7.len() < 12 || s7[0] != S7_PROTOCOL_ID || s7[1] != S7_ROSCTR_ACK_DATA {
        return Err(DriverError::Protocol(format!(
            "invalid S7 {op} Ack_Data header (len={}, proto=0x{:02X}, rosctr=0x{:02X})",
            s7.len(),
            s7.first().copied().unwrap_or(0),
            s7.get(1).copied().unwrap_or(0)
        )));
    }
    let err_class = s7[10];
    let err_code = s7[11];
    if err_class != 0 || err_code != 0 {
        return Err(DriverError::Protocol(format!(
            "S7 {op} PLC error class=0x{err_class:02X} code=0x{err_code:02X}"
        )));
    }
    Ok(())
}

fn s7_item_error_text(code: u8) -> &'static str {
    match code {
        0x01 => "Hardware fault",
        0x03 => "Accessing the object not allowed (check Put/Get permission)",
        0x05 => "Address out of range",
        0x06 => "Data type not supported",
        0x07 => "Data type inconsistent",
        0x0A => "Object does not exist (DB/area missing)",
        0xFF => "Success",
        _ => "Unknown S7 error",
    }
}
