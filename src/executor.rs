use crate::*;
use arrow_ipc::{reader::FileReader, writer::FileWriter};
use duckdb::arrow::{
    array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, StringArray, UInt32Array},
    datatypes::{DataType, Field, Float64Type, Int64Type, Schema, UInt32Type},
    record_batch::RecordBatch,
};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Read,
    path::PathBuf,
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

pub trait Executor: Send + Sync {
    fn evaluate(&self, operator: &Operator, input: &GroupInput) -> Result<Output>;
    /// Evaluates one operator's groups for an epoch; outputs follow `inputs`.
    /// The default evaluates each group on its own.
    fn evaluate_groups(&self, operator: &Operator, inputs: &[GroupInput]) -> Result<Vec<Output>> {
        inputs
            .iter()
            .map(|input| self.evaluate(operator, input))
            .collect()
    }
}

#[derive(Default)]
pub struct NativeExecutor;

impl Executor for NativeExecutor {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        let (port, value) = match &op.function {
            Function::Mean { port, per_stream } => {
                let values: Vec<_> = if *per_stream {
                    let mut streams = BTreeMap::<&str, Vec<f64>>::new();
                    for row in &input.rows {
                        streams
                            .entry(&row.reading.key.stream)
                            .or_default()
                            .push(row.reading.data.value);
                    }
                    streams
                        .values()
                        .map(|rows| rows.iter().sum::<f64>() / rows.len() as f64)
                        .collect()
                } else {
                    input
                        .rows
                        .iter()
                        .map(|row| row.reading.data.value)
                        .collect()
                };
                let mean =
                    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64);
                (port, mean)
            }
            Function::Sum { port } => (
                port,
                (!input.rows.is_empty())
                    .then(|| input.rows.iter().map(|r| r.reading.data.value).sum()),
            ),
            Function::Threshold { port, above } => {
                if input.rows.len() > 1 {
                    return Err(invalid("threshold expects at most one row per group"));
                }
                (
                    port,
                    input
                        .rows
                        .first()
                        .map(|r| r.reading.data.value)
                        .filter(|v| v > above),
                )
            }
            Function::Python { .. } => {
                return Err(Error::Execution("Python executor not configured".into()));
            }
        };
        Ok(BTreeMap::from([(
            port.clone(),
            value
                .into_iter()
                .map(|value| OutputRow {
                    time: input.group,
                    sample: 0,
                    data: Value::new(value),
                })
                .collect(),
        )]))
    }
}

/// One isolated subprocess per operator per epoch: it imports the function
/// once and evaluates every group the epoch affects. Worker pooling can be
/// added without changing the complete-group result contract.
pub struct PythonExecutor {
    pub python: PathBuf,
    /// Allowance per group; a batch may take this times its group count.
    pub timeout: Duration,
    /// Limit for each file a worker writes, including its log.
    pub max_output_bytes: u64,
}

impl PythonExecutor {
    pub fn new(python: impl Into<PathBuf>) -> Self {
        Self {
            python: python.into(),
            timeout: Duration::from_secs(30),
            max_output_bytes: 16 * 1024 * 1024,
        }
    }
}

fn input_batch(rows: &[InputRow]) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("role", DataType::Utf8, false),
        Field::new("stream", DataType::Utf8, false),
        Field::new("event_time_ns", DataType::Int64, false),
        Field::new("sample_key", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
        Field::new("quality", DataType::UInt32, false),
        Field::new("context", DataType::Utf8, false),
    ]));
    let contexts: Vec<_> = rows
        .iter()
        .map(|r| serde_json::to_string(&r.context))
        .collect::<std::result::Result<_, _>>()?;
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.role.as_str()).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.reading.key.stream.as_str())
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.reading.key.time).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            rows.iter()
                .map(|r| r.reading.key.sample)
                .collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            rows.iter()
                .map(|r| r.reading.data.value)
                .collect::<Vec<_>>(),
        )),
        Arc::new(UInt32Array::from(
            rows.iter()
                .map(|r| r.reading.data.quality)
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(contexts)),
    ];
    Ok(RecordBatch::try_new(schema, arrays)?)
}

impl Executor for PythonExecutor {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        let mut outputs = self.evaluate_groups(op, std::slice::from_ref(input))?;
        Ok(outputs.pop().expect("one output per group"))
    }

    fn evaluate_groups(&self, op: &Operator, inputs: &[GroupInput]) -> Result<Vec<Output>> {
        let Function::Python {
            path,
            sha256,
            entrypoint,
        } = &op.function
        else {
            return NativeExecutor.evaluate_groups(op, inputs);
        };
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let code = fs::read(path)?;
        if crate::plan::digest(&code) != *sha256 {
            return Err(Error::Execution("Python artifact digest mismatch".into()));
        }
        let temp = tempfile::tempdir()?;
        fs::write(temp.path().join("function.py"), code)?;
        fs::write(
            temp.path().join("worker.py"),
            include_str!("../python/worker.py"),
        )?;
        let operator = serde_json::to_value(op)?;
        for (index, input) in inputs.iter().enumerate() {
            let batch = input_batch(&input.rows)?;
            let mut writer = FileWriter::try_new(
                File::create(temp.path().join(format!("input-{index}.arrow")))?,
                &batch.schema(),
            )?;
            writer.write(&batch)?;
            writer.finish()?;
            drop(writer);
            // Rows travel only over Arrow. The finite context includes inputs without rows.
            let mut context = serde_json::to_value(input)?;
            context
                .as_object_mut()
                .expect("group object")
                .remove("rows");
            context["operator"] = operator.clone();
            fs::write(
                temp.path().join(format!("context-{index}.json")),
                serde_json::to_vec(&context)?,
            )?;
        }
        let log_path = temp.path().join("worker.log");
        let log = File::create(&log_path)?;
        let mut child = Command::new(&self.python)
            .arg(temp.path().join("worker.py"))
            .arg(temp.path())
            .arg(entrypoint)
            .arg(inputs.len().to_string())
            .env("POLARS_MAX_THREADS", "1")
            .env("OMP_NUM_THREADS", "1")
            .env("OPENBLAS_NUM_THREADS", "1")
            .env("MKL_NUM_THREADS", "1")
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .spawn()?;
        let started = Instant::now();
        let timeout = self.timeout.saturating_mul(inputs.len() as u32);
        let oversized = || {
            fs::read_dir(temp.path()).is_ok_and(|entries| {
                entries.flatten().any(|entry| {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    (name.starts_with("output") || name == "ports.json" || name == "worker.log")
                        && entry
                            .metadata()
                            .is_ok_and(|m| m.len() > self.max_output_bytes)
                })
            })
        };
        let outcome = loop {
            let oversized = oversized();
            if oversized || started.elapsed() >= timeout {
                let _ = child.kill();
                let _ = child.wait();
                break Err(Error::Execution(
                    if oversized {
                        "worker output byte limit"
                    } else {
                        "worker timeout"
                    }
                    .into(),
                ));
            }
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) => thread::sleep(Duration::from_millis(5)),
                Err(error) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    break Err(error.into());
                }
            }
        }?;
        // Files can grow between the last poll and the worker's exit.
        if oversized() {
            return Err(Error::Capacity("worker output bytes".into()));
        }
        if !outcome.success() {
            let mut log = String::new();
            let _ = File::open(log_path)?.take(4000).read_to_string(&mut log);
            return Err(Error::Execution(log));
        }
        let ports: Vec<String> =
            serde_json::from_slice(&fs::read(temp.path().join("ports.json"))?)?;
        if ports != op.outputs.keys().cloned().collect::<Vec<_>>() {
            return Err(invalid("worker omitted or added output ports"));
        }
        let mut outputs = Vec::with_capacity(inputs.len());
        for index in 0..inputs.len() {
            let file = File::open(temp.path().join(format!("output-{index}.arrow")))?;
            outputs.push(read_output(FileReader::try_new(file, None)?, &ports)?);
        }
        Ok(outputs)
    }
}

/// Decodes one group's worker result, already checked for the right ports.
fn read_output(reader: FileReader<File>, ports: &[String]) -> Result<Output> {
    let expected = [
        ("port", DataType::Utf8),
        ("event_time_ns", DataType::Int64),
        ("sample_key", DataType::Int64),
        ("value", DataType::Float64),
        ("quality", DataType::UInt32),
    ];
    if reader.schema().fields().len() != expected.len()
        || reader
            .schema()
            .fields()
            .iter()
            .zip(&expected)
            .any(|(f, (name, ty))| f.name() != name || f.data_type() != ty)
    {
        return Err(invalid("worker result Arrow schema mismatch"));
    }
    let mut output: Output = ports
        .iter()
        .map(|port| (port.clone(), Vec::new()))
        .collect();
    for batch in reader {
        let batch = batch?;
        if batch.columns().iter().any(|array| array.null_count() != 0) {
            return Err(invalid("null worker output"));
        }
        // Types were checked against the schema above.
        let ports = batch.column(0).as_string::<i32>();
        let times = batch.column(1).as_primitive::<Int64Type>();
        let samples = batch.column(2).as_primitive::<Int64Type>();
        let values = batch.column(3).as_primitive::<Float64Type>();
        let qualities = batch.column(4).as_primitive::<UInt32Type>();
        for index in 0..batch.num_rows() {
            output
                .get_mut(ports.value(index))
                .ok_or_else(|| invalid("unknown output port"))?
                .push(OutputRow {
                    time: times.value(index),
                    sample: samples.value(index),
                    data: Value {
                        value: values.value(index),
                        quality: qualities.value(index),
                    },
                });
        }
    }
    Ok(output)
}
