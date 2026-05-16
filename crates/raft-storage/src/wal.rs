use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 4] = b"KWAL";
const HEADER_LEN: usize = 16;
const MAX_RECORD_LEN: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalRecord {
    pub offset: u64,
    pub data: Vec<u8>,
}

#[derive(Debug)]
pub enum WalError {
    Io(io::Error),
    Corrupt { offset: u64, reason: String },
    RecordTooLarge { length: u64 },
}

impl fmt::Display for WalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WalError::Io(error) => write!(formatter, "WAL I/O error: {error}"),
            WalError::Corrupt { offset, reason } => {
                write!(formatter, "WAL corruption at offset {offset}: {reason}")
            }
            WalError::RecordTooLarge { length } => {
                write!(
                    formatter,
                    "WAL record length {length} exceeds the configured limit"
                )
            }
        }
    }
}

impl std::error::Error for WalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            WalError::Io(error) => Some(error),
            WalError::Corrupt { .. } | WalError::RecordTooLarge { .. } => None,
        }
    }
}

impl From<io::Error> for WalError {
    fn from(error: io::Error) -> Self {
        WalError::Io(error)
    }
}

#[derive(Debug)]
pub struct Wal {
    file: File,
    path: PathBuf,
    records: Vec<WalRecord>,
    end_offset: u64,
    needs_sync: bool,
}

impl Wal {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        let (records, end_offset) = scan_and_recover(&mut file)?;

        file.seek(SeekFrom::Start(end_offset))?;

        Ok(Self {
            file,
            path,
            records,
            end_offset,
            needs_sync: false,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn records(&self) -> &[WalRecord] {
        &self.records
    }

    pub fn end_offset(&self) -> u64 {
        self.end_offset
    }

    pub fn needs_sync(&self) -> bool {
        self.needs_sync
    }

    pub fn append(&mut self, data: &[u8]) -> Result<WalRecord, WalError> {
        let length = data.len() as u64;
        validate_record_length(length)?;

        let offset = self.end_offset;
        let frame = encode_frame(data)?;

        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(&frame)?;
        self.end_offset = checked_record_end(offset, length)?;

        let record = WalRecord {
            offset,
            data: data.to_vec(),
        };
        self.records.push(record.clone());
        self.needs_sync = true;

        Ok(record)
    }

    pub fn sync(&mut self) -> Result<(), WalError> {
        self.file.sync_data()?;
        self.needs_sync = false;

        Ok(())
    }
}

fn scan_and_recover(file: &mut File) -> Result<(Vec<WalRecord>, u64), WalError> {
    let file_len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut records = Vec::new();

    while offset < file_len {
        let remaining = file_len - offset;

        if remaining < HEADER_LEN as u64 {
            truncate_to(file, offset)?;
            return Ok((records, offset));
        }

        file.seek(SeekFrom::Start(offset))?;

        let mut header = [0u8; HEADER_LEN];
        file.read_exact(&mut header)?;

        if &header[0..4] != MAGIC {
            return Err(WalError::Corrupt {
                offset,
                reason: "bad record magic".to_owned(),
            });
        }

        let length = read_u64(&header[4..12]);
        validate_record_length(length)?;

        let record_end = checked_record_end(offset, length)?;
        if record_end > file_len {
            truncate_to(file, offset)?;
            return Ok((records, offset));
        }

        let expected_crc = read_u32(&header[12..16]);
        let length_usize =
            usize::try_from(length).map_err(|_| WalError::RecordTooLarge { length })?;
        let mut data = vec![0u8; length_usize];
        file.read_exact(&mut data)?;
        let actual_crc = crc32(&data);

        if actual_crc != expected_crc {
            if record_end == file_len {
                truncate_to(file, offset)?;
                return Ok((records, offset));
            }

            return Err(WalError::Corrupt {
                offset,
                reason: "record CRC32 mismatch".to_owned(),
            });
        }

        records.push(WalRecord { offset, data });
        offset = record_end;
    }

    Ok((records, offset))
}

fn encode_frame(data: &[u8]) -> Result<Vec<u8>, WalError> {
    let length = data.len() as u64;
    validate_record_length(length)?;

    let mut frame = Vec::with_capacity(HEADER_LEN + data.len());

    frame.extend_from_slice(MAGIC);
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&crc32(data).to_be_bytes());
    frame.extend_from_slice(data);

    Ok(frame)
}

fn truncate_to(file: &mut File, offset: u64) -> Result<(), WalError> {
    file.set_len(offset)?;
    file.seek(SeekFrom::Start(offset))?;

    Ok(())
}

fn checked_record_end(offset: u64, length: u64) -> Result<u64, WalError> {
    let data_start = offset
        .checked_add(HEADER_LEN as u64)
        .ok_or_else(|| WalError::Corrupt {
            offset,
            reason: "record offset overflow".to_owned(),
        })?;

    data_start
        .checked_add(length)
        .ok_or(WalError::RecordTooLarge { length })
}

fn validate_record_length(length: u64) -> Result<(), WalError> {
    if length > MAX_RECORD_LEN {
        return Err(WalError::RecordTooLarge { length });
    }

    Ok(())
}

fn read_u64(bytes: &[u8]) -> u64 {
    let mut value = [0u8; 8];
    value.copy_from_slice(bytes);

    u64::from_be_bytes(value)
}

fn read_u32(bytes: &[u8]) -> u32 {
    let mut value = [0u8; 4];
    value.copy_from_slice(bytes);

    u32::from_be_bytes(value)
}

fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;

    for byte in data {
        crc ^= u32::from(*byte);

        for _ in 0..8 {
            let mask = 0u32.wrapping_sub(crc & 1);
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }

    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn append_and_reopen_replays_records_in_order() {
        let path = test_wal_path("append_and_reopen");
        let mut wal = Wal::open(&path).expect("wal should open");

        let first = wal.append(b"first").expect("first append should succeed");
        let second = wal.append(b"second").expect("second append should succeed");
        wal.sync().expect("wal sync should succeed");

        assert_eq!(first.offset, 0);
        assert_eq!(second.offset, HEADER_LEN as u64 + b"first".len() as u64);
        drop(wal);

        let wal = Wal::open(&path).expect("wal should reopen");
        let records = wal.records();

        assert_eq!(records.len(), 2);
        assert_eq!(records[0].data, b"first");
        assert_eq!(records[1].data, b"second");

        remove_test_file(&path);
    }

    #[test]
    fn wal_tracks_unsynced_appends_until_sync() {
        let path = test_wal_path("dirty_tracking");
        let mut wal = Wal::open(&path).expect("wal should open");

        assert!(!wal.needs_sync());

        wal.append(b"first").expect("append should succeed");

        assert!(wal.needs_sync());

        wal.sync().expect("wal sync should succeed");

        assert!(!wal.needs_sync());

        drop(wal);

        let wal = Wal::open(&path).expect("wal should reopen");

        assert!(!wal.needs_sync());
        assert_eq!(wal.records().len(), 1);

        remove_test_file(&path);
    }

    #[test]
    fn open_truncates_partial_final_header() {
        let path = test_wal_path("partial_final_header");
        let mut wal = Wal::open(&path).expect("wal should open");

        wal.append(b"stable").expect("append should succeed");
        wal.sync().expect("wal sync should succeed");
        let stable_end = wal.end_offset();
        drop(wal);

        let mut file = OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("test wal should open for append");
        file.write_all(b"KWA")
            .expect("partial header write should succeed");
        drop(file);

        let wal = Wal::open(&path).expect("wal should recover partial header");

        assert_eq!(wal.records().len(), 1);
        assert_eq!(wal.records()[0].data, b"stable");
        assert_eq!(wal.end_offset(), stable_end);
        assert_eq!(file_len(&path), stable_end);

        remove_test_file(&path);
    }

    #[test]
    fn open_truncates_partial_final_payload() {
        let path = test_wal_path("partial_final_payload");
        let mut wal = Wal::open(&path).expect("wal should open");

        wal.append(b"first").expect("first append should succeed");
        let second = wal.append(b"second").expect("second append should succeed");
        wal.sync().expect("wal sync should succeed");
        drop(wal);

        let partial_len = second.offset + HEADER_LEN as u64 + 2;
        OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("test wal should open for truncate")
            .set_len(partial_len)
            .expect("test wal truncate should succeed");

        let wal = Wal::open(&path).expect("wal should recover partial payload");

        assert_eq!(wal.records().len(), 1);
        assert_eq!(wal.records()[0].data, b"first");
        assert_eq!(wal.end_offset(), second.offset);
        assert_eq!(file_len(&path), second.offset);

        remove_test_file(&path);
    }

    #[test]
    fn open_truncates_corrupt_final_record() {
        let path = test_wal_path("corrupt_final_record");
        let mut wal = Wal::open(&path).expect("wal should open");

        wal.append(b"first").expect("first append should succeed");
        let second = wal.append(b"second").expect("second append should succeed");
        wal.sync().expect("wal sync should succeed");
        drop(wal);

        corrupt_byte(&path, second.offset + HEADER_LEN as u64 + 1);

        let wal = Wal::open(&path).expect("wal should recover corrupt final record");

        assert_eq!(wal.records().len(), 1);
        assert_eq!(wal.records()[0].data, b"first");
        assert_eq!(wal.end_offset(), second.offset);
        assert_eq!(file_len(&path), second.offset);

        remove_test_file(&path);
    }

    #[test]
    fn open_rejects_corrupt_middle_record() {
        let path = test_wal_path("corrupt_middle_record");
        let mut wal = Wal::open(&path).expect("wal should open");

        wal.append(b"first").expect("first append should succeed");
        let second = wal.append(b"second").expect("second append should succeed");
        wal.append(b"third").expect("third append should succeed");
        wal.sync().expect("wal sync should succeed");
        drop(wal);

        corrupt_byte(&path, second.offset + HEADER_LEN as u64 + 1);

        let error = Wal::open(&path).expect_err("middle corruption should be rejected");

        assert!(matches!(error, WalError::Corrupt { offset, .. } if offset == second.offset));

        remove_test_file(&path);
    }

    #[test]
    fn crc32_matches_known_vector() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    fn test_wal_path(test_name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after Unix epoch")
            .as_nanos();
        let file_name = format!("keel-{test_name}-{}-{nanos}.wal", std::process::id());

        std::env::temp_dir().join(file_name)
    }

    fn corrupt_byte(path: &Path, offset: u64) {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .expect("test wal should open for corruption");

        file.seek(SeekFrom::Start(offset))
            .expect("test wal seek should succeed");

        let mut byte = [0u8; 1];
        file.read_exact(&mut byte)
            .expect("test wal byte read should succeed");
        byte[0] ^= 0xff;

        file.seek(SeekFrom::Start(offset))
            .expect("test wal seek should succeed");
        file.write_all(&byte)
            .expect("test wal byte write should succeed");
    }

    fn file_len(path: &Path) -> u64 {
        std::fs::metadata(path)
            .expect("test wal metadata should exist")
            .len()
    }

    fn remove_test_file(path: &Path) {
        let _ = std::fs::remove_file(path);
    }
}
