//! Versioned chunks: one stream's rows over a contiguous range of slots, with
//! every version of each, encoded as Parquet. See docs/design/storage-0.2.md.
//!
//! A chunk is immutable. Its versions are sorted by (slot, since), so the
//! versions of a key sit next to each other and the last is current. A read
//! as of epoch E takes the last version of each key with `since <= E`. A
//! deletion is a version with neither a number nor text.

use crate::{
    Result, Scalar, Value, invalid,
    model::{Row, Slot},
};
use bytes::Bytes;
use duckdb::arrow::{
    array::{Array, ArrayRef, Float64Array, Int64Array, StringArray, UInt32Array, UInt64Array},
    compute::concat_batches,
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use parquet::{
    arrow::{
        ArrowWriter,
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder},
        arrow_writer::ArrowWriterOptions,
    },
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        properties::{EnabledStatistics, WriterProperties, WriterVersion},
        reader::ChunkReader,
    },
    schema::types::ColumnPath,
};
use std::{fs::File, io::Write, ops::Range, sync::Arc};

/// The zstd level chunks are written with.
const ZSTD_LEVEL: i32 = 3;
pub(crate) const ROW_GROUP_ROWS: usize = 4096;

/// One version of a key: current from epoch `since` until the key's next
/// version. `row` is None for a deletion.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Version {
    pub slot: Slot,
    pub since: u64,
    pub row: Option<Row>,
}

/// A decoded chunk, stored column by column.
#[derive(Clone, Debug)]
pub(crate) struct Chunk {
    time: Int64Array,
    sample: Int64Array,
    since: UInt64Array,
    /// Null for text readings and deletions.
    value: Float64Array,
    /// Null for numbers and deletions. Absent when no version is text.
    text: Option<StringArray>,
    quality: UInt32Array,
    revision: UInt64Array,
}

impl Chunk {
    /// A chunk of `versions`, which must be nonempty and sorted by (slot,
    /// since) with no two alike.
    pub(crate) fn from_versions(versions: impl IntoIterator<Item = Version>) -> Result<Self> {
        let versions = versions.into_iter();
        let rows = versions.size_hint().0;
        let mut time = Vec::with_capacity(rows);
        let mut sample = Vec::with_capacity(rows);
        let mut since = Vec::with_capacity(rows);
        let mut value = Vec::with_capacity(rows);
        let mut text: Vec<Option<String>> = Vec::new();
        let mut quality = Vec::with_capacity(rows);
        let mut revision = Vec::with_capacity(rows);
        for (i, version) in versions.enumerate() {
            time.push(version.slot.0);
            sample.push(version.slot.1);
            since.push(version.since);
            let (number, string, q, r) = match version.row {
                None => (None, None, 0, 0),
                Some(Row { data, revision }) => match data.value {
                    Scalar::Number(n) => (Some(n), None, data.quality, revision),
                    Scalar::Text(s) => (None, Some(s), data.quality, revision),
                },
            };
            value.push(number);
            if string.is_some() && text.is_empty() {
                text.resize(i, None);
            }
            if string.is_some() || !text.is_empty() {
                text.push(string);
            }
            quality.push(q);
            revision.push(r);
        }
        let chunk = Self {
            time: time.into(),
            sample: sample.into(),
            since: since.into(),
            value: value.into(),
            text: (!text.is_empty()).then(|| text.into()),
            quality: quality.into(),
            revision: revision.into(),
        };
        chunk.check()?;
        Ok(chunk)
    }

    /// Rejects an empty chunk and versions out of order.
    fn check(&self) -> Result<()> {
        if self.is_empty() {
            return Err(invalid("a chunk needs at least one version"));
        }
        let ordered = (1..self.len()).all(|i| {
            (self.slot(i - 1), self.since.value(i - 1)) < (self.slot(i), self.since.value(i))
        });
        if !ordered {
            return Err(invalid("chunk versions must be sorted by slot and epoch"));
        }
        if let Some(text) = &self.text
            && (0..self.len()).any(|i| !self.value.is_null(i) && !text.is_null(i))
        {
            return Err(invalid(
                "a chunk version needs at most one of value and text",
            ));
        }
        Ok(())
    }

    /// Versions, not keys.
    pub(crate) fn len(&self) -> usize {
        self.time.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn first_slot(&self) -> Slot {
        self.slot(0)
    }

    pub(crate) fn last_slot(&self) -> Slot {
        self.slot(self.len() - 1)
    }

    /// The latest epoch of any version: a change feed cursor at or after it
    /// has nothing to read here.
    pub(crate) fn max_since(&self) -> u64 {
        self.since.values().iter().copied().max().unwrap_or(0)
    }

    pub(crate) fn min_since(&self) -> u64 {
        self.since.values().iter().copied().min().unwrap_or(0)
    }

    pub(crate) fn row_group_ranges(
        &self,
        target_rows: usize,
    ) -> impl Iterator<Item = Range<usize>> {
        let mut start = 0;
        std::iter::from_fn(move || {
            if start >= self.len() || target_rows == 0 {
                return None;
            }
            let mut end = start.saturating_add(target_rows).min(self.len());
            if end < self.len() && self.slot(end - 1) == self.slot(end) {
                end += self.slot_run(end);
            }
            let range = start..end;
            start = end;
            Some(range)
        })
    }

    pub(crate) fn group_bounds(&self, range: Range<usize>) -> (Slot, Slot, u64, u64) {
        let epochs = &self.since.values()[range.clone()];
        (
            self.slot(range.start),
            self.slot(range.end - 1),
            *epochs.iter().min().expect("nonempty group"),
            *epochs.iter().max().expect("nonempty group"),
        )
    }

    /// Bytes held by the decoded columns.
    pub(crate) fn decoded_bytes(&self) -> usize {
        self.time.get_buffer_memory_size()
            + self.sample.get_buffer_memory_size()
            + self.since.get_buffer_memory_size()
            + self.value.get_buffer_memory_size()
            + self.text.as_ref().map_or(0, |t| t.get_buffer_memory_size())
            + self.quality.get_buffer_memory_size()
            + self.revision.get_buffer_memory_size()
    }

    fn slot(&self, i: usize) -> Slot {
        (self.time.value(i), self.sample.value(i))
    }

    /// The version at index `i`.
    pub(crate) fn version(&self, i: usize) -> Version {
        Version {
            slot: self.slot(i),
            since: self.since.value(i),
            row: self.row(i),
        }
    }

    /// The row at index `i`, or None for a deletion.
    fn row(&self, i: usize) -> Option<Row> {
        let value = if self.value.is_valid(i) {
            Scalar::Number(self.value.value(i))
        } else {
            let text = self.text.as_ref().filter(|t| t.is_valid(i))?;
            Scalar::Text(text.value(i).to_owned())
        };
        Some(Row {
            data: Value {
                value,
                quality: self.quality.value(i),
            },
            revision: self.revision.value(i),
        })
    }

    /// The first index whose version fails `before`, which must hold for a
    /// prefix of the versions.
    fn partition_point(&self, before: impl Fn(usize) -> bool) -> usize {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let mid = low + (high - low) / 2;
            if before(mid) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        low
    }

    /// The indices of `slot`'s versions, oldest first.
    fn versions_of(&self, slot: &Slot) -> Range<usize> {
        let start = self.partition_point(|i| self.slot(i) < *slot);
        let end = start + self.slot_run(start);
        start..end
    }

    /// The number of versions from `start` with the same slot as it.
    fn slot_run(&self, start: usize) -> usize {
        let Some(slot) = (start < self.len()).then(|| self.slot(start)) else {
            return 0;
        };
        (start..self.len())
            .take_while(|&i| self.slot(i) == slot)
            .count()
    }

    /// Within `versions` of one key, the index of the version current as of
    /// `at`, or of the latest when `at` is None. None if the key had no
    /// version yet.
    fn select(&self, versions: Range<usize>, at: Option<u64>) -> Option<usize> {
        match at {
            None => versions.last(),
            Some(at) => versions.rev().find(|&i| self.since.value(i) <= at),
        }
    }

    /// `slot`'s row as of epoch `at`, or its current row when `at` is None.
    pub(crate) fn get(&self, slot: &Slot, at: Option<u64>) -> Option<Row> {
        self.row(self.select(self.versions_of(slot), at)?)
    }

    /// Each key's row as of epoch `at`, or its current row when `at` is None,
    /// in slot order; deleted keys are skipped.
    pub(crate) fn rows(&self, at: Option<u64>) -> Rows<'_> {
        Rows {
            chunk: self,
            at,
            front: 0,
            back: self.len(),
        }
    }

    /// Encodes a block as Parquet, with every version of a key in one row group.
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let mut encoded = Vec::new();
        self.encode_to(&mut encoded, ROW_GROUP_ROWS)?;
        Ok(encoded)
    }

    pub(crate) fn encode_to(&self, output: impl Write + Send, target_rows: usize) -> Result<()> {
        if target_rows == 0 {
            return Err(invalid("Parquet row group size must be positive"));
        }
        let batch = self.batch(self.text.is_some())?;
        let mut writer =
            ArrowWriter::try_new_with_options(output, batch.schema(), Self::writer_options()?)?;
        for range in self.row_group_ranges(target_rows) {
            writer.write(&batch.slice(range.start, range.len()))?;
            writer.flush()?;
        }
        writer.close()?;
        Ok(())
    }

    /// Writes independently prepared, key-aligned groups one at a time.
    pub(crate) fn write_groups(
        output: impl Write + Send,
        groups: impl IntoIterator<Item = Result<Self>>,
        mut completed: impl FnMut(&Self),
    ) -> Result<()> {
        let mut groups = groups.into_iter();
        let first = groups
            .next()
            .ok_or_else(|| invalid("a block needs at least one row group"))??;
        // Text can first appear in any group, so the streaming schema always
        // has a nullable text column.
        let batch = first.batch(true)?;
        let mut writer =
            ArrowWriter::try_new_with_options(output, batch.schema(), Self::writer_options()?)?;
        writer.write(&batch)?;
        writer.flush()?;
        completed(&first);
        let mut previous = first.last_slot();
        drop(batch);
        drop(first);
        for group in groups {
            let group = group?;
            if previous >= group.first_slot() {
                return Err(invalid("block groups overlap or are out of order"));
            }
            writer.write(&group.batch(true)?)?;
            writer.flush()?;
            completed(&group);
            previous = group.last_slot();
        }
        writer.close()?;
        Ok(())
    }

    fn batch(&self, text_column: bool) -> Result<RecordBatch> {
        let mut fields = vec![
            Field::new("time", DataType::Int64, false),
            Field::new("sample", DataType::Int64, false),
            Field::new("since", DataType::UInt64, false),
            Field::new("value", DataType::Float64, true),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(self.time.clone()),
            Arc::new(self.sample.clone()),
            Arc::new(self.since.clone()),
            Arc::new(self.value.clone()),
        ];
        if text_column {
            fields.push(Field::new("text", DataType::Utf8, true));
            let text = self
                .text
                .clone()
                .unwrap_or_else(|| StringArray::new_null(self.len()));
            columns.push(Arc::new(text));
        }
        fields.push(Field::new("quality", DataType::UInt32, false));
        fields.push(Field::new("revision", DataType::UInt64, false));
        columns.push(Arc::new(self.quality.clone()));
        columns.push(Arc::new(self.revision.clone()));
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns,
        )?)
    }

    fn writer_options() -> Result<ArrowWriterOptions> {
        let column = |name: &str| ColumnPath::from(name);
        let mut properties = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(ZSTD_LEVEL)?))
            // Flush at key boundaries below, including when one key has
            // more versions than the target row group size.
            .set_max_row_group_row_count(None)
            .set_statistics_enabled(EnabledStatistics::None)
            .set_offset_index_disabled(true)
            .set_dictionary_enabled(false)
            .set_column_dictionary_enabled(column("quality"), true)
            .set_column_dictionary_enabled(column("text"), true)
            .set_column_encoding(column("value"), Encoding::BYTE_STREAM_SPLIT);
        for name in ["time", "sample", "since", "revision"] {
            properties =
                properties.set_column_encoding(column(name), Encoding::DELTA_BINARY_PACKED);
        }
        Ok(ArrowWriterOptions::new()
            .with_properties(properties.build())
            .with_skip_arrow_metadata(true))
    }

    /// Decodes a chunk written by `encode`, checking its schema and order.
    pub(crate) fn decode(encoded: Bytes) -> Result<Self> {
        Self::decode_from(encoded, None)
    }

    /// Reads a whole block or one row group from a file or an in-memory buffer.
    pub(crate) fn decode_from(
        input: impl ChunkReader + 'static,
        group: Option<usize>,
    ) -> Result<Self> {
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(input, options)?;
        Self::decode_builder(builder, group)
    }

    /// Reads a block one row group at a time with a shared footer.
    pub(crate) fn file_groups(file: File) -> Result<impl Iterator<Item = Result<Self>>> {
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let metadata = ArrowReaderMetadata::load(&file, options)?;
        let groups = metadata.metadata().num_row_groups();
        if groups == 0 {
            return Err(invalid("a block needs at least one row group"));
        }
        Ok((0..groups).map(move |group| {
            let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                file.try_clone()?,
                metadata.clone(),
            );
            Self::decode_builder(builder, Some(group))
        }))
    }

    fn decode_builder(
        mut builder: ParquetRecordBatchReaderBuilder<impl ChunkReader + 'static>,
        group: Option<usize>,
    ) -> Result<Self> {
        let rows = if let Some(group) = group {
            let rows = builder
                .metadata()
                .row_groups()
                .get(group)
                .ok_or_else(|| invalid("no such Parquet row group"))?
                .num_rows();
            builder = builder.with_row_groups(vec![group]);
            rows
        } else {
            builder.metadata().file_metadata().num_rows()
        };
        let rows =
            usize::try_from(rows).map_err(|_| invalid("a chunk has a negative row count"))?;
        let schema = builder.schema().clone();
        let batches = builder
            .with_batch_size(rows.max(1))
            .build()?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let batch = concat_batches(&schema, &batches)?;
        let chunk = Self {
            time: required(&batch, "time")?,
            sample: required(&batch, "sample")?,
            since: required(&batch, "since")?,
            value: column(&batch, "value")?
                .ok_or_else(|| invalid("a chunk needs a value column"))?,
            text: column(&batch, "text")?,
            quality: required(&batch, "quality")?,
            revision: required(&batch, "revision")?,
        };
        chunk.check()?;
        Ok(chunk)
    }
}

/// A column of `batch` by name, if present, of type `A`.
fn column<A: Array + Clone + 'static>(batch: &RecordBatch, name: &str) -> Result<Option<A>> {
    let Some(array) = batch.column_by_name(name) else {
        return Ok(None);
    };
    let array = array
        .as_any()
        .downcast_ref::<A>()
        .ok_or_else(|| invalid(format!("chunk column {name} has the wrong type")))?;
    Ok(Some(array.clone()))
}

/// A column of `batch` that must be present with no nulls.
fn required<A: Array + Clone + 'static>(batch: &RecordBatch, name: &str) -> Result<A> {
    let array: A =
        column(batch, name)?.ok_or_else(|| invalid(format!("a chunk needs a {name} column")))?;
    if array.null_count() != 0 {
        return Err(invalid(format!("chunk column {name} must not have nulls")));
    }
    Ok(array)
}

/// Each key's row as of an epoch, from either end. See `Chunk::rows`.
pub(crate) struct Rows<'a> {
    chunk: &'a Chunk,
    at: Option<u64>,
    /// Versions not yet visited: `front..back`, both at key boundaries.
    front: usize,
    back: usize,
}

impl Iterator for Rows<'_> {
    type Item = (Slot, Row);

    fn next(&mut self) -> Option<Self::Item> {
        while self.front < self.back {
            let start = self.front;
            self.front += self.chunk.slot_run(start);
            if let Some(row) = self
                .chunk
                .select(start..self.front, self.at)
                .and_then(|i| self.chunk.row(i))
            {
                return Some((self.chunk.slot(start), row));
            }
        }
        None
    }
}

impl DoubleEndedIterator for Rows<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        while self.front < self.back {
            let end = self.back;
            let slot = self.chunk.slot(end - 1);
            self.back = (self.front..end)
                .rev()
                .take_while(|&i| self.chunk.slot(i) == slot)
                .last()
                .expect("a key has a version");
            if let Some(row) = self
                .chunk
                .select(self.back..end, self.at)
                .and_then(|i| self.chunk.row(i))
            {
                return Some((slot, row));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(n: f64, revision: u64) -> Option<Row> {
        Some(Row {
            data: Value::new(n),
            revision,
        })
    }

    fn text(s: &str, revision: u64) -> Option<Row> {
        Some(Row {
            data: Value {
                value: Scalar::Text(s.into()),
                quality: 7,
            },
            revision,
        })
    }

    fn version(slot: Slot, since: u64, row: Option<Row>) -> Version {
        Version { slot, since, row }
    }

    /// Key (1,0) is corrected at epoch 5, (2,0) is deleted at epoch 6, (2,1)
    /// is text, and (3,0) first appears at epoch 4.
    fn sample() -> Vec<Version> {
        vec![
            version((1, 0), 1, number(1.0, 1)),
            version((1, 0), 5, number(1.5, 9)),
            version((2, 0), 2, number(2.0, 2)),
            version((2, 0), 6, None),
            version((2, 1), 2, text("on", 3)),
            version((3, 0), 4, number(3.0, 4)),
        ]
    }

    #[test]
    fn round_trips_every_version() {
        let chunk = Chunk::from_versions(sample()).unwrap();
        let decoded = Chunk::decode(chunk.encode().unwrap().into()).unwrap();
        let versions: Vec<_> = (0..decoded.len()).map(|i| decoded.version(i)).collect();
        assert_eq!(versions, sample());
        assert_eq!(decoded.first_slot(), (1, 0));
        assert_eq!(decoded.last_slot(), (3, 0));
        assert_eq!(decoded.max_since(), 6);
    }

    #[test]
    fn reading_one_row_group_includes_all_versions_of_each_key() {
        let chunk = Chunk::from_versions(sample()).unwrap();
        let mut file = tempfile::tempfile().unwrap();
        chunk.encode_to(&mut file, 1).unwrap();
        let block = |group| Chunk::decode_from(file.try_clone().unwrap(), group).unwrap();
        let versions = |chunk: Chunk| {
            (0..chunk.len())
                .map(|i| chunk.version(i))
                .collect::<Vec<_>>()
        };
        assert_eq!(versions(block(Some(0))), sample()[0..2]);
        assert_eq!(versions(block(Some(1))), sample()[2..4]);
        assert_eq!(versions(block(Some(2))), sample()[4..5]);
        assert_eq!(versions(block(Some(3))), sample()[5..6]);
        assert_eq!(versions(block(None)), sample());
        let streamed: Vec<_> = Chunk::file_groups(file.try_clone().unwrap())
            .unwrap()
            .flat_map(|group| versions(group.unwrap()))
            .collect();
        assert_eq!(streamed, sample());
        assert!(Chunk::decode_from(file, Some(4)).is_err());
    }

    #[test]
    fn numbers_alone_have_no_text_column() {
        let chunk = Chunk::from_versions([version((1, 0), 1, number(1.0, 1))]).unwrap();
        assert!(chunk.text.is_none());
        assert!(
            Chunk::decode(chunk.encode().unwrap().into())
                .unwrap()
                .text
                .is_none()
        );
    }

    #[test]
    fn text_after_numbers_backfills_nulls() {
        let chunk = Chunk::from_versions([
            version((1, 0), 1, number(1.0, 1)),
            version((2, 0), 1, text("a", 2)),
        ])
        .unwrap();
        assert_eq!(chunk.get(&(1, 0), None), number(1.0, 1));
        assert_eq!(chunk.get(&(2, 0), None), text("a", 2));
    }

    #[test]
    fn reads_current_rows_and_as_of_an_epoch() {
        let chunk = Chunk::from_versions(sample()).unwrap();
        let slots = |at| chunk.rows(at).map(|(slot, _)| slot).collect::<Vec<_>>();
        assert_eq!(slots(None), [(1, 0), (2, 1), (3, 0)]);
        assert_eq!(slots(Some(0)), []);
        assert_eq!(slots(Some(3)), [(1, 0), (2, 0), (2, 1)]);
        assert_eq!(slots(Some(5)), [(1, 0), (2, 0), (2, 1), (3, 0)]);

        assert_eq!(chunk.get(&(1, 0), None), number(1.5, 9));
        assert_eq!(chunk.get(&(1, 0), Some(4)), number(1.0, 1));
        assert_eq!(chunk.get(&(2, 0), Some(5)), number(2.0, 2));
        assert_eq!(chunk.get(&(2, 0), Some(6)), None);
        assert_eq!(chunk.get(&(3, 0), Some(3)), None);
        assert_eq!(chunk.get(&(9, 0), None), None);
    }

    #[test]
    fn rows_run_from_both_ends() {
        let chunk = Chunk::from_versions(sample()).unwrap();
        for at in [None, Some(3), Some(5)] {
            let forward: Vec<_> = chunk.rows(at).collect();
            let mut backward: Vec<_> = chunk.rows(at).rev().collect();
            backward.reverse();
            assert_eq!(forward, backward);
            // Meeting in the middle yields each key once.
            let mut rows = chunk.rows(at);
            let mut mixed = Vec::new();
            let mut tail = Vec::new();
            loop {
                match (rows.next(), rows.next_back()) {
                    (None, None) => break,
                    (a, b) => {
                        mixed.extend(a);
                        tail.extend(b);
                    }
                }
            }
            mixed.extend(tail.into_iter().rev());
            assert_eq!(mixed, forward);
        }
    }

    #[test]
    fn rejects_unordered_and_empty_versions() {
        assert!(Chunk::from_versions([]).is_err());
        let mut versions = sample();
        versions.swap(0, 1);
        assert!(Chunk::from_versions(versions).is_err());
        let duplicate = [
            version((1, 0), 1, number(1.0, 1)),
            version((1, 0), 1, number(2.0, 2)),
        ];
        assert!(Chunk::from_versions(duplicate).is_err());
    }

    #[test]
    fn rejects_garbage() {
        assert!(Chunk::decode(Bytes::from_static(b"not parquet")).is_err());
    }

    /// Encoded and decoded size, and decode time, on the Benicia deployment:
    /// each stream's 30 days at 1/min in one chunk, one request and one
    /// epoch per minute.
    ///
    /// ESCAPEMENT_BENICIA=path/to/benicia_043200_20250101T000000.parquet \
    ///   cargo test --release --lib chunk::tests::benicia -- --ignored --nocapture
    #[test]
    #[ignore = "needs ESCAPEMENT_BENICIA"]
    fn benicia() {
        use duckdb::arrow::{array::TimestampMicrosecondArray, compute::cast, datatypes::TimeUnit};
        use std::time::{Duration, Instant};

        // `cargo test -- --include-ignored` runs this too; it measures nothing then.
        let Ok(path) = std::env::var("ESCAPEMENT_BENICIA") else {
            eprintln!("skipped: ESCAPEMENT_BENICIA is not set");
            return;
        };
        let file = std::fs::File::open(path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let schema = reader.schema().clone();
        let batches: Vec<_> = reader
            .build()
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        let batch = concat_batches(&schema, &batches).unwrap();
        let stamps = cast(
            batch.column_by_name("timestamp").unwrap(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
        )
        .unwrap();
        let stamps = stamps
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();

        let (mut streams, mut rows, mut encoded_bytes, mut decoded_bytes) = (0, 0, 0, 0);
        let (mut encode, mut decode) = (Duration::ZERO, Duration::ZERO);
        for (field, values) in schema.fields().iter().zip(batch.columns()) {
            let Some(values) = values.as_any().downcast_ref::<Float64Array>() else {
                continue;
            };
            let versions: Vec<_> = (0..values.len())
                .filter(|&i| values.is_valid(i))
                .map(|i| {
                    version(
                        (stamps.value(i) * 1000, 0),
                        i as u64 + 1,
                        number(values.value(i), i as u64 + 1),
                    )
                })
                .collect();
            let chunk =
                Chunk::from_versions(versions).unwrap_or_else(|e| panic!("{}: {e}", field.name()));
            let started = Instant::now();
            let encoded = Bytes::from(chunk.encode().unwrap());
            encode += started.elapsed();
            let fastest = (0..5)
                .map(|_| {
                    let start = Instant::now();
                    let decoded = Chunk::decode(encoded.clone()).unwrap();
                    let elapsed = start.elapsed();
                    assert_eq!(decoded.len(), chunk.len());
                    elapsed
                })
                .min()
                .unwrap();
            streams += 1;
            rows += chunk.len();
            encoded_bytes += encoded.len();
            decoded_bytes += chunk.decoded_bytes();
            decode += fastest;
        }
        let per_row = |bytes: usize| bytes as f64 / rows as f64;
        println!(
            "{streams} streams, {rows} rows: {:.2} B/row encoded, {:.1} B/row decoded, \
             per 256k rows: encode {:.2} ms, decode {:.2} ms",
            per_row(encoded_bytes),
            per_row(decoded_bytes),
            encode.as_secs_f64() * 1e3 / rows as f64 * 262_144.0,
            decode.as_secs_f64() * 1e3 / rows as f64 * 262_144.0,
        );
    }
}
