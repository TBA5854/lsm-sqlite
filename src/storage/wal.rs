use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write, Seek, SeekFrom, BufWriter};
use std::path::{Path, PathBuf};

use crc32fast::Hasher;
use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum WalOperation {
    Insert = 1,
    Update = 2,
    Delete = 3,
    CreateTable = 4,
    DropTable = 5,
    AlterTable = 6,
    Checkpoint = 7,
    TxnBegin = 8,
    TxnCommit = 9,
    TxnAbort = 10,
    PageWrite = 11,
}

impl TryFrom<u8> for WalOperation {
    type Error = WalError;
    fn try_from(v: u8) -> Result<Self, WalError> {
        match v {
            1 => Ok(Self::Insert),
            2 => Ok(Self::Update),
            3 => Ok(Self::Delete),
            4 => Ok(Self::CreateTable),
            5 => Ok(Self::DropTable),
            6 => Ok(Self::AlterTable),
            7 => Ok(Self::Checkpoint),
            8 => Ok(Self::TxnBegin),
            9 => Ok(Self::TxnCommit),
            10 => Ok(Self::TxnAbort),
            11 => Ok(Self::PageWrite),
            _ => Err(WalError::Corrupted { offset: 0, reason: format!("invalid operation byte: {v}") }),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalRecord {
    pub lsn: u64,
    pub txn_id: u64,
    pub operation: WalOperation,
    pub table_id: Option<u64>,
    pub payload: Vec<u8>,
    pub prev_lsn: u64,
    pub checksum: u32,
}

const RECORD_HEADER_SIZE: usize = 8 + 8 + 1 + 1 + 8 + 4 + 4; // lsn + txn_id + op + has_table + prev_lsn + payload_len + checksum = 34

impl WalRecord {
    fn compute_checksum(&self) -> u32 {
        let mut hasher = Hasher::new();
        hasher.update(&self.lsn.to_le_bytes());
        hasher.update(&self.txn_id.to_le_bytes());
        hasher.update(&[self.operation as u8]);
        if let Some(tid) = self.table_id {
            hasher.update(&tid.to_le_bytes());
        }
        hasher.update(&self.payload);
        hasher.update(&self.prev_lsn.to_le_bytes());
        hasher.finalize()
    }

    fn serialize(&self) -> Vec<u8> {
        let payload_len = self.payload.len() as u32;
        let total = RECORD_HEADER_SIZE + if self.table_id.is_some() { 8 } else { 0 } + self.payload.len();
        let mut buf = Vec::with_capacity(total);

        buf.extend_from_slice(&self.lsn.to_le_bytes());
        buf.extend_from_slice(&self.txn_id.to_le_bytes());
        buf.push(self.operation as u8);
        match self.table_id {
            Some(tid) => { buf.push(1); buf.extend_from_slice(&tid.to_le_bytes()); }
            None => { buf.push(0); }
        }
        buf.extend_from_slice(&self.prev_lsn.to_le_bytes());
        buf.extend_from_slice(&payload_len.to_le_bytes());
        buf.extend_from_slice(&self.payload);
        buf.extend_from_slice(&self.checksum.to_le_bytes());
        buf
    }

    fn deserialize(data: &[u8], offset: u64) -> Result<(Self, usize), WalError> {
        if data.len() < 26 {
            return Err(WalError::Corrupted { offset, reason: "record too short".into() });
        }
        let mut pos = 0;

        let lsn = u64::from_le_bytes(data[pos..pos+8].try_into().unwrap()); pos += 8;
        let txn_id = u64::from_le_bytes(data[pos..pos+8].try_into().unwrap()); pos += 8;
        let op = WalOperation::try_from(data[pos])?; pos += 1;
        let has_table = data[pos]; pos += 1;
        let table_id = if has_table == 1 {
            if data.len() < pos + 8 { return Err(WalError::Corrupted { offset, reason: "truncated table_id".into() }); }
            let tid = u64::from_le_bytes(data[pos..pos+8].try_into().unwrap()); pos += 8;
            Some(tid)
        } else { None };

        if data.len() < pos + 12 {
            return Err(WalError::Corrupted { offset, reason: "truncated record".into() });
        }
        let prev_lsn = u64::from_le_bytes(data[pos..pos+8].try_into().unwrap()); pos += 8;
        let payload_len = u32::from_le_bytes(data[pos..pos+4].try_into().unwrap()) as usize; pos += 4;

        if data.len() < pos + payload_len + 4 {
            return Err(WalError::Corrupted { offset, reason: "truncated payload".into() });
        }
        let payload = data[pos..pos+payload_len].to_vec(); pos += payload_len;
        let checksum = u32::from_le_bytes(data[pos..pos+4].try_into().unwrap()); pos += 4;

        let record = Self { lsn, txn_id, operation: op, table_id, payload, prev_lsn, checksum };
        let expected = record.compute_checksum();
        if checksum != expected {
            return Err(WalError::Corrupted {
                offset,
                reason: format!("checksum mismatch at LSN {lsn}: expected {expected:#x}, got {checksum:#x}"),
            });
        }

        Ok((record, pos))
    }
}

pub struct WalWriter {
    writer: BufWriter<File>,
    current_lsn: u64,
    path: PathBuf,
}

impl WalWriter {
    pub fn create(path: &Path) -> Result<Self, WalError> {
        let file = OpenOptions::new()
            .create(true).truncate(true).write(true).read(true)
            .open(path)?;
        Ok(Self {
            writer: BufWriter::new(file),
            current_lsn: 1,
            path: path.to_path_buf(),
        })
    }

    pub fn open(path: &Path) -> Result<Self, WalError> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        let mut highest_lsn = 0u64;

        let file_size = file.seek(SeekFrom::End(0))?;
        if file_size > 0 {
            file.seek(SeekFrom::Start(0))?;
            let mut data = Vec::new();
            file.read_to_end(&mut data)?;
            let mut offset = 0;
            while offset < data.len() {
                match WalRecord::deserialize(&data[offset..], offset as u64) {
                    Ok((record, consumed)) => {
                        if record.lsn > highest_lsn { highest_lsn = record.lsn; }
                        offset += consumed;
                    }
                    Err(_) => break,
                }
            }
        }

        file.seek(SeekFrom::End(0))?;

        Ok(Self {
            writer: BufWriter::new(file),
            current_lsn: highest_lsn + 1,
            path: path.to_path_buf(),
        })
    }

    pub fn append(&mut self, mut record: WalRecord) -> Result<u64, WalError> {
        record.lsn = self.current_lsn;
        record.checksum = record.compute_checksum();
        let lsn = self.current_lsn;
        self.current_lsn += 1;

        let serialized = record.serialize();
        self.writer.write_all(&serialized)?;
        Ok(lsn)
    }

    pub fn flush(&mut self) -> Result<(), WalError> {
        self.writer.flush()?;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<(), WalError> {
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;
        Ok(())
    }

    pub fn current_lsn(&self) -> u64 {
        self.current_lsn
    }

    pub fn truncate(&mut self, up_to_lsn: u64) -> Result<(), WalError> {
        self.writer.flush()?;
        let file = self.writer.get_mut();
        file.seek(SeekFrom::Start(0))?;

        let mut data = Vec::new();
        file.read_to_end(&mut data)?;

        let mut remaining = Vec::new();
        let mut offset = 0;
        while offset < data.len() {
            match WalRecord::deserialize(&data[offset..], offset as u64) {
                Ok((record, consumed)) => {
                    if record.lsn > up_to_lsn {
                        remaining.extend_from_slice(&data[offset..offset + consumed]);
                    }
                    offset += consumed;
                }
                Err(_) => break,
            }
        }

        file.seek(SeekFrom::Start(0))?;
        file.set_len(0)?;
        file.write_all(&remaining)?;
        file.sync_all()?;

        Ok(())
    }
}

pub struct WalReader {
    data: Vec<u8>,
    offset: usize,
}

impl WalReader {
    pub fn open(path: &Path) -> Result<Self, WalError> {
        let mut file = File::open(path)?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;
        Ok(Self { data, offset: 0 })
    }

    pub fn read_next(&mut self) -> Result<Option<WalRecord>, WalError> {
        if self.offset >= self.data.len() {
            return Ok(None);
        }
        match WalRecord::deserialize(&self.data[self.offset..], self.offset as u64) {
            Ok((record, consumed)) => {
                self.offset += consumed;
                Ok(Some(record))
            }
            Err(WalError::Corrupted { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub fn collect_all(&mut self) -> Result<Vec<WalRecord>, WalError> {
        let mut records = Vec::new();
        while let Some(record) = self.read_next()? {
            records.push(record);
        }
        Ok(records)
    }

    pub fn collect_active_txns(&mut self) -> Result<Vec<u64>, WalError> {
        self.offset = 0;
        let mut active: HashSet<u64> = HashSet::new();
        while let Some(record) = self.read_next()? {
            match record.operation {
                WalOperation::TxnBegin => { active.insert(record.txn_id); }
                WalOperation::TxnCommit | WalOperation::TxnAbort => { active.remove(&record.txn_id); }
                _ => {}
            }
        }
        Ok(active.into_iter().collect())
    }

    pub fn committed_txns(&mut self) -> Result<HashSet<u64>, WalError> {
        self.offset = 0;
        let mut committed = HashSet::new();
        while let Some(record) = self.read_next()? {
            if record.operation == WalOperation::TxnCommit {
                committed.insert(record.txn_id);
            }
        }
        Ok(committed)
    }
}

pub fn needs_recovery(wal_path: &Path, checkpoint_lsn: u64) -> Result<bool, WalError> {
    if !wal_path.exists() {
        return Ok(false);
    }
    let mut reader = WalReader::open(wal_path)?;
    while let Some(record) = reader.read_next()? {
        if record.lsn > checkpoint_lsn {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("WAL corrupted at offset {offset}: {reason}")]
    Corrupted { offset: u64, reason: String },
    #[error("WAL I/O error: {0}")]
    Io(#[from] io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wal_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("tba_wal_{name}.tba-wal"))
    }

    #[test]
    fn test_write_and_read() {
        let path = wal_path("write_read");
        let _ = std::fs::remove_file(&path);

        {
            let mut writer = WalWriter::create(&path).unwrap();
            let record = WalRecord {
                lsn: 0, txn_id: 1, operation: WalOperation::TxnBegin,
                table_id: None, payload: vec![], prev_lsn: 0, checksum: 0,
            };
            let lsn = writer.append(record).unwrap();
            assert_eq!(lsn, 1);

            let record2 = WalRecord {
                lsn: 0, txn_id: 1, operation: WalOperation::Insert,
                table_id: Some(100), payload: b"row_data".to_vec(), prev_lsn: 1, checksum: 0,
            };
            let lsn2 = writer.append(record2).unwrap();
            assert_eq!(lsn2, 2);
            writer.sync().unwrap();
        }

        let mut reader = WalReader::open(&path).unwrap();
        let records = reader.collect_all().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].operation, WalOperation::TxnBegin);
        assert_eq!(records[1].operation, WalOperation::Insert);
        assert_eq!(records[1].payload, b"row_data");
        assert_eq!(records[1].table_id, Some(100));

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn test_active_txns() {
        let path = wal_path("active_txns");
        let _ = std::fs::remove_file(&path);

        {
            let mut writer = WalWriter::create(&path).unwrap();
            for (txn_id, op) in [
                (1, WalOperation::TxnBegin),
                (2, WalOperation::TxnBegin),
                (1, WalOperation::TxnCommit),
                (3, WalOperation::TxnBegin),
            ] {
                writer.append(WalRecord {
                    lsn: 0, txn_id, operation: op,
                    table_id: None, payload: vec![], prev_lsn: 0, checksum: 0,
                }).unwrap();
            }
            writer.sync().unwrap();
        }

        let mut reader = WalReader::open(&path).unwrap();
        let mut active = reader.collect_active_txns().unwrap();
        active.sort();
        assert_eq!(active, vec![2, 3]);

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn test_truncate() {
        let path = wal_path("truncate");
        let _ = std::fs::remove_file(&path);

        {
            let mut writer = WalWriter::create(&path).unwrap();
            for i in 1..=5 {
                writer.append(WalRecord {
                    lsn: 0, txn_id: i, operation: WalOperation::Insert,
                    table_id: Some(1), payload: vec![i as u8], prev_lsn: 0, checksum: 0,
                }).unwrap();
            }
            writer.sync().unwrap();
            writer.truncate(3).unwrap();
        }

        let mut reader = WalReader::open(&path).unwrap();
        let records = reader.collect_all().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].lsn, 4);
        assert_eq!(records[1].lsn, 5);

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn test_needs_recovery() {
        let path = wal_path("needs_recovery");
        let _ = std::fs::remove_file(&path);

        assert!(!needs_recovery(&path, 0).unwrap());

        {
            let mut writer = WalWriter::create(&path).unwrap();
            writer.append(WalRecord {
                lsn: 0, txn_id: 1, operation: WalOperation::Insert,
                table_id: None, payload: vec![], prev_lsn: 0, checksum: 0,
            }).unwrap();
            writer.sync().unwrap();
        }

        assert!(needs_recovery(&path, 0).unwrap());
        assert!(!needs_recovery(&path, 1).unwrap());

        std::fs::remove_file(&path).ok();
    }
}
