use crate::python_pool::{self, PythonPool};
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
    path::Path,
    path::PathBuf,
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

pub trait Executor: Send + Sync {
    /// Discard execution-local caches after an unpublished epoch fails.
    fn reset(&self) {}
    fn python_worker_stats(&self) -> Option<PythonWorkerStats> {
        None
    }
    /// Dedicated executor for background refresh, when this executor owns workers.
    fn background(&self) -> Option<Box<dyn Executor>> {
        None
    }

    fn evaluate(&self, operator: &Operator, input: &GroupInput) -> Result<Output>;
    /// Evaluates one operator's groups for an epoch; outputs follow `inputs`.
    /// The default evaluates each group on its own.
    fn evaluate_groups(&self, operator: &Operator, inputs: &[GroupInput]) -> Result<Vec<Output>> {
        inputs
            .iter()
            .map(|input| self.evaluate(operator, input))
            .collect()
    }
    /// Whether `evaluate_run` evaluates more than a run's first group, so
    /// the scheduler hands it runs of many groups.
    fn batches_sequences(&self) -> bool {
        false
    }
    /// Evaluates a sequential operator's run of groups in order, each group
    /// building on the one before, and returns outputs for a nonempty prefix
    /// of the run. An executor may stop where `run` shows a result handing
    /// on unchanged state, as the scheduler does; the scheduler checks every
    /// returned output and decides where to go on. The default evaluates the
    /// first group.
    fn evaluate_run(&self, operator: &Operator, run: &SequenceRun) -> Result<Vec<Output>> {
        Ok(vec![self.evaluate(operator, &run.inputs[0])?])
    }
}

/// Consecutive groups of a sequential operator, as evaluation reaches them
/// while results keep changing.
pub struct SequenceRun<'a> {
    /// The groups in order. The first carries the run's starting state as
    /// `previous`; each later group's state is the latest earlier output.
    pub inputs: &'a [GroupInput],
    /// Each group's stored outputs, to tell whether its result changed.
    pub stored: &'a [Output],
    /// Whether each group's inputs changed, so it is evaluated whatever the
    /// state it receives.
    pub direct: &'a [bool],
    /// Whether the state handed to the first group differs from the stored one.
    pub dirty: bool,
}

impl SequenceRun<'_> {
    /// Whether evaluation goes on past a group, given its output and whether
    /// the state before it was dirty: while the state it hands on, its
    /// output if it has one and its own state otherwise, differs from the
    /// stored one.
    pub fn dirty_after(dirty: bool, direct: bool, carries: bool, wrote: bool) -> bool {
        if carries {
            direct || wrote
        } else {
            dirty || wrote
        }
    }
}

#[derive(Default)]
pub struct NativeExecutor;

impl Executor for NativeExecutor {
    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        // Native functions read numbers; text readings do not take part.
        let numbers = || {
            input
                .rows
                .iter()
                .filter_map(|r| r.reading.data.value.number())
        };
        let (port, value) = match &op.function {
            Function::Mean { port, per_stream } => {
                let values: Vec<_> = if *per_stream {
                    let mut streams = BTreeMap::<&str, Vec<f64>>::new();
                    for row in &input.rows {
                        if let Some(value) = row.reading.data.value.number() {
                            streams
                                .entry(&row.reading.key.stream)
                                .or_default()
                                .push(value);
                        }
                    }
                    streams
                        .values()
                        .map(|rows| rows.iter().sum::<f64>() / rows.len() as f64)
                        .collect()
                } else {
                    numbers().collect()
                };
                let mean =
                    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64);
                (port, mean)
            }
            Function::Sum { port } => (port, numbers().reduce(|sum, value| sum + value)),
            Function::Max { port } => (port, numbers().reduce(f64::max)),
            Function::Min { port } => (port, numbers().reduce(f64::min)),
            Function::Count { port } => {
                let count = numbers().count();
                (port, (count > 0).then_some(count as f64))
            }
            Function::Threshold { port, above } => {
                let mut values = numbers();
                let value = values.next();
                if values.next().is_some() {
                    return Err(invalid("threshold expects at most one number per group"));
                }
                (port, value.filter(|v| v > above))
            }
            Function::CumulativeSum { port, reset } => {
                let sum = numbers().reduce(|sum, value| sum + value);
                (
                    port,
                    sum.map(|sum| carried(input, port, *reset).unwrap_or(0.0) + sum),
                )
            }
            Function::Integral {
                port,
                per_ns,
                reset,
                max_gap_ns,
            } => (port, integral(input, port, *per_ns, *reset, *max_gap_ns)?),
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

/// The previous total on `port`, unless a `reset` boundary lies between the
/// previous window and this one.
fn carried(input: &GroupInput, port: &str, reset: Option<Reset>) -> Option<f64> {
    let previous = input.previous.as_ref()?;
    if reset.is_some_and(|reset| reset.period(previous.group) != reset.period(input.group)) {
        return None;
    }
    previous.outputs.get(port)?.last()?.data.value.number()
}

/// A window's one number and its time; None for a window without one.
fn single_number(rows: &[InputRow]) -> Result<Option<(i64, f64)>> {
    let mut numbers = rows
        .iter()
        .filter_map(|r| Some((r.reading.key.time, r.reading.data.value.number()?)));
    let first = numbers.next();
    if numbers.next().is_some() {
        return Err(invalid("integral expects at most one number per window"));
    }
    Ok(first)
}

fn integral(
    input: &GroupInput,
    port: &str,
    per_ns: i64,
    reset: Option<Reset>,
    max_gap_ns: Option<i64>,
) -> Result<Option<f64>> {
    let Some((time, value)) = single_number(&input.rows)? else {
        return Ok(None);
    };
    let Some(previous) = &input.previous else {
        return Ok(Some(0.0));
    };
    // The previous window wrote a total, so it held a number.
    let (before, start) = single_number(&previous.rows)?
        .ok_or_else(|| invalid("integral's previous window has no number"))?;
    // A step counts in the period it ends in, so period totals add up to
    // the whole integral.
    let total = carried(input, port, reset).unwrap_or(0.0);
    let elapsed = (i128::from(time) - i128::from(before)) as f64;
    if max_gap_ns.is_some_and(|max| elapsed > max as f64) {
        return Ok(Some(total));
    }
    Ok(Some(
        total + (start + value) / 2.0 * elapsed / per_ns as f64,
    ))
}

/// Pure Python functions in bounded, reusable subprocesses. Artifact bytes are
/// checked on every invocation; replicas share no mutable Python memory.
pub struct PythonExecutor {
    pub python: PathBuf,
    /// Allowance per group; a batch may take this times its group count.
    pub timeout: Duration,
    /// Limit for each file a worker writes, including its log.
    pub max_output_bytes: u64,
    /// Optional Linux virtual address-space ceiling for each Python process.
    pub max_worker_address_space: Option<u64>,
    /// Global resident process bound; zero selects isolated fresh execution.
    pub pool_size: usize,
    pub max_worker_jobs: u64,
    pub max_worker_age: Duration,
    pool: PythonPool,
}

impl PythonExecutor {
    pub fn new(python: impl Into<PathBuf>) -> Self {
        Self {
            python: python.into(),
            timeout: Duration::from_secs(30),
            max_output_bytes: 16 * 1024 * 1024,
            max_worker_address_space: None,
            pool_size: 4,
            max_worker_jobs: 10_000,
            max_worker_age: Duration::from_secs(1800),
            pool: PythonPool::default(),
        }
    }
}

/// Input rows as Arrow. `windows`, one per row, adds the `window_ns` column
/// that tells a batch function which window each row belongs to.
fn input_batch(rows: &[&InputRow], windows: Option<Vec<i64>>) -> Result<RecordBatch> {
    let mut fields = vec![
        Field::new("role", DataType::Utf8, false),
        Field::new("stream", DataType::Utf8, false),
        Field::new("event_time_ns", DataType::Int64, false),
        Field::new("sample_key", DataType::Int64, false),
        // Exactly one of value and text is set on each row.
        Field::new("value", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
        Field::new("quality", DataType::UInt32, false),
        Field::new("context", DataType::Utf8, false),
    ];
    if windows.is_some() {
        fields.push(Field::new("window_ns", DataType::Int64, false));
    }
    let schema = Arc::new(Schema::new(fields));
    let contexts: Vec<_> = rows
        .iter()
        .map(|r| serde_json::to_string(&r.context))
        .collect::<std::result::Result<_, _>>()?;
    let mut arrays: Vec<ArrayRef> = vec![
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
                .map(|r| r.reading.data.value.number())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.reading.data.value.text())
                .collect::<Vec<_>>(),
        )),
        Arc::new(UInt32Array::from(
            rows.iter()
                .map(|r| r.reading.data.quality)
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(contexts)),
    ];
    if let Some(windows) = windows {
        arrays.push(Arc::new(Int64Array::from(windows)));
    }
    Ok(RecordBatch::try_new(schema, arrays)?)
}

/// A window's finite context: everything but its rows, which travel over Arrow,
/// including inputs without rows. Functions see the window's timestamp as
/// `window_ns`, its extent as `window_start_ns`/`window_end_ns`, and each
/// input's span within it as `span_start_ns`/`span_end_ns`, all half-open. A
/// span that ends inside the window gives a partial window.
fn window_context<'a>(
    input: &'a GroupInput,
    window: &Window,
    mut declaration: impl FnMut(&'a Input) -> Result<serde_json::Value>,
) -> Result<serde_json::Value> {
    let (first, last) = window.span(input.group);
    let end = last.saturating_add(1);
    let mut inputs = Vec::with_capacity(input.inputs.len());
    for declared in &input.inputs {
        let mut json = declaration(declared)?;
        json["span_start_ns"] = first.max(declared.valid_from).into();
        json["span_end_ns"] = declared.valid_to.map_or(end, |to| end.min(to)).into();
        inputs.push(json);
    }
    let mut context = serde_json::json!({
        "epoch": input.epoch,
        "applied_through": input.applied_through,
        "plan_id": input.plan_id,
        "window_ns": input.group,
        "window_start_ns": first,
        "window_end_ns": end,
    });
    context["inputs"] = inputs.into();
    if let Some(previous) = &input.previous {
        context["previous"] = previous_context(previous);
    }
    Ok(context)
}

/// A sequential function's state, in the columns of its input and output
/// frames: the previous window's `window_ns`, its input `rows`, and the
/// `outputs` it wrote on each port.
fn previous_context(previous: &Previous) -> serde_json::Value {
    let rows: Vec<_> = previous
        .rows
        .iter()
        .map(|input| {
            let key = &input.reading.key;
            let mut json = row(key.time, key.sample, &input.reading.data);
            json["role"] = input.role.clone().into();
            json["stream"] = key.stream.clone().into();
            json
        })
        .collect();
    serde_json::json!({
        "window_ns": previous.group,
        "rows": rows,
        "outputs": outputs_context(&previous.outputs),
    })
}

/// One row in the columns of an output frame.
fn row(time: i64, sample: i64, data: &Value) -> serde_json::Value {
    serde_json::json!({
        "event_time_ns": time,
        "sample_key": sample,
        "value": data.value.number(),
        "text": data.value.text(),
        "quality": data.quality,
    })
}

/// Output rows by port, each in the columns of an output frame.
fn outputs_context(outputs: &Output) -> serde_json::Value {
    outputs
        .iter()
        .map(|(port, written)| {
            let written: Vec<_> = written
                .iter()
                .map(|output| row(output.time, output.sample, &output.data))
                .collect();
            (port.clone(), written.into())
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

/// One worker job for a sequential run: every window's rows, tagged by
/// `window_ns`, and under `sequence` each window's context, its stored
/// outputs, whether its inputs changed, and whether the starting state is
/// dirty. The first window's context carries the starting `previous`.
fn run_job(
    run: &SequenceRun,
    op: &Operator,
    operator: &serde_json::Value,
) -> Result<(RecordBatch, serde_json::Value)> {
    let (rows, mut context) = batch_job(run.inputs, op, operator)?;
    let windows = context
        .as_object_mut()
        .expect("job object")
        .remove("windows")
        .expect("windows");
    let stored: Vec<_> = run.stored.iter().map(outputs_context).collect();
    context["sequence"] = serde_json::json!({
        "windows": windows,
        "stored": stored,
        "direct": run.direct,
        "dirty": run.dirty,
    });
    Ok((rows, context))
}

/// One worker job per window: its rows, and its context with the operator
/// and its parameters.
fn window_job(
    input: &GroupInput,
    op: &Operator,
    operator: &serde_json::Value,
) -> Result<(RecordBatch, serde_json::Value)> {
    let rows: Vec<_> = input.rows.iter().collect();
    let mut context = window_context(input, &op.window, |decl| Ok(serde_json::to_value(decl)?))?;
    context["operator"] = operator.clone();
    context["parameters"] = serde_json::to_value(&op.parameters)?;
    Ok((input_batch(&rows, None)?, context))
}

/// One worker job for every window. A row read by several overlapping windows
/// appears once per window; `windows` lists each window's context in order.
fn batch_job(
    inputs: &[GroupInput],
    op: &Operator,
    operator: &serde_json::Value,
) -> Result<(RecordBatch, serde_json::Value)> {
    let rows: Vec<_> = inputs.iter().flat_map(|input| &input.rows).collect();
    let windows_ns = inputs
        .iter()
        .flat_map(|input| std::iter::repeat_n(input.group, input.rows.len()))
        .collect();
    let mut declarations = Vec::new();
    let mut indices = BTreeMap::new();
    let windows = inputs
        .iter()
        .map(|input| {
            window_context(input, &op.window, |decl| {
                let index = indices.entry(decl).or_insert_with(|| {
                    declarations.push(decl);
                    declarations.len() - 1
                });
                Ok(serde_json::json!({"declaration": *index}))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut context = serde_json::json!({
        "declarations": declarations,
        "epoch": inputs[0].epoch,
        "applied_through": inputs[0].applied_through,
        "plan_id": inputs[0].plan_id,
        "operator": operator,
        "parameters": op.parameters,
    });
    context["windows"] = serde_json::Value::Array(windows);
    Ok((input_batch(&rows, Some(windows_ns))?, context))
}

/// Assigns a batch job's output rows to their windows by timestamp; a window
/// with no rows retracts its outputs, as an empty per-window result does.
fn split_windows(output: Output, inputs: &[GroupInput]) -> Result<Vec<Output>> {
    let index: BTreeMap<i64, usize> = inputs
        .iter()
        .enumerate()
        .map(|(i, input)| (input.group, i))
        .collect();
    let mut outputs: Vec<Output> = inputs
        .iter()
        .map(|_| {
            output
                .keys()
                .map(|port| (port.clone(), Vec::new()))
                .collect()
        })
        .collect();
    for (port, rows) in output {
        for row in rows {
            let &window = index
                .get(&row.time)
                .ok_or_else(|| invalid("batch output row is not at an affected window"))?;
            outputs[window]
                .get_mut(&port)
                .expect("ports match")
                .push(row);
        }
    }
    Ok(outputs)
}

impl Executor for PythonExecutor {
    fn background(&self) -> Option<Box<dyn Executor>> {
        let mut executor = Self::new(self.python.clone());
        executor.timeout = self.timeout;
        executor.max_output_bytes = self.max_output_bytes;
        executor.max_worker_address_space = self.max_worker_address_space;
        executor.pool_size = self.pool_size.min(1);
        executor.max_worker_jobs = self.max_worker_jobs;
        executor.max_worker_age = self.max_worker_age;
        Some(Box::new(executor))
    }
    fn reset(&self) {
        self.pool.reset();
    }
    fn python_worker_stats(&self) -> Option<PythonWorkerStats> {
        Some(self.pool.stats())
    }

    fn evaluate(&self, op: &Operator, input: &GroupInput) -> Result<Output> {
        let mut outputs = self.evaluate_groups(op, std::slice::from_ref(input))?;
        Ok(outputs.pop().expect("one output per group"))
    }

    fn evaluate_groups(&self, op: &Operator, inputs: &[GroupInput]) -> Result<Vec<Output>> {
        let Function::Python { batch, .. } = &op.function else {
            return NativeExecutor.evaluate_groups(op, inputs);
        };
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let prepared = Instant::now();
        let operator = serde_json::to_value(op)?;
        let jobs = if *batch {
            vec![batch_job(inputs, op, &operator)?]
        } else {
            inputs
                .iter()
                .map(|input| window_job(input, op, &operator))
                .collect::<Result<Vec<_>>>()?
        };
        self.execute(op, inputs, prepared, &jobs, |mut outputs, _| {
            if *batch {
                outputs = split_windows(outputs.pop().expect("one batch job"), inputs)?;
            }
            Ok(outputs)
        })
    }

    fn batches_sequences(&self) -> bool {
        true
    }

    /// One worker call for the run: the worker evaluates its windows in
    /// order, handing each the previous output, and stops where a result
    /// hands on unchanged state.
    fn evaluate_run(&self, op: &Operator, run: &SequenceRun) -> Result<Vec<Output>> {
        if !matches!(op.function, Function::Python { .. }) {
            return NativeExecutor.evaluate_run(op, run);
        }
        let prepared = Instant::now();
        let operator = serde_json::to_value(op)?;
        let jobs = [run_job(run, op, &operator)?];
        self.execute(op, run.inputs, prepared, &jobs, |mut outputs, directory| {
            let evaluated: usize =
                serde_json::from_slice(&fs::read(directory.join("evaluated-0.json"))?)?;
            if evaluated == 0 || evaluated > run.inputs.len() {
                return Err(invalid("worker evaluated the wrong number of windows"));
            }
            split_windows(
                outputs.pop().expect("one run job"),
                &run.inputs[..evaluated],
            )
        })
    }
}

impl PythonExecutor {
    /// Runs `jobs` in a fresh process that exits afterwards, bounded by the
    /// timeout for `groups` groups and by the output limit.
    fn run_isolated(
        &self,
        directory: &Path,
        entrypoint: &str,
        jobs: usize,
        groups: usize,
    ) -> Result<()> {
        let log_path = directory.join("worker.log");
        let log = File::create(&log_path)?;
        let mut command = Command::new(&self.python);
        command
            .arg(directory.join("worker.py"))
            .arg(directory)
            .arg(entrypoint)
            .arg(jobs.to_string())
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        python_pool::limit_threads(&mut command);
        python_pool::limit_address_space(&mut command, self.max_worker_address_space)?;
        let mut child = command.spawn()?;
        let started = Instant::now();
        let timeout = self.timeout.saturating_mul(groups as u32);
        let oversized = || python_pool::oversized(directory, self.max_output_bytes);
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
        Ok(())
    }

    /// Runs `jobs` for `inputs` in a worker, and hands each job's output and
    /// the job directory to `finish`. A worker is returned to the pool only
    /// once `finish` succeeds.
    fn execute<T>(
        &self,
        op: &Operator,
        inputs: &[GroupInput],
        prepared: Instant,
        jobs: &[(RecordBatch, serde_json::Value)],
        finish: impl FnOnce(Vec<Output>, &Path) -> Result<T>,
    ) -> Result<T> {
        let Function::Python {
            path,
            sha256,
            entrypoint,
            ..
        } = &op.function
        else {
            return Err(invalid("not a Python function"));
        };
        let code = fs::read(path)?;
        if plan::digest(&code) != *sha256 {
            return Err(Error::Execution("Python artifact digest mismatch".into()));
        }
        let temp = tempfile::tempdir()?;
        if self.pool_size == 0 {
            fs::write(temp.path().join("function.py"), &code)?;
            fs::write(
                temp.path().join("worker.py"),
                include_str!("../python/worker.py"),
            )?;
        }
        for (index, (rows, context)) in jobs.iter().enumerate() {
            let mut writer = FileWriter::try_new(
                File::create(temp.path().join(format!("input-{index}.arrow")))?,
                &rows.schema(),
            )?;
            writer.write(rows)?;
            writer.finish()?;
            drop(writer);
            fs::write(
                temp.path().join(format!("context-{index}.json")),
                serde_json::to_vec(context)?,
            )?;
        }
        let mut lease = if self.pool_size > 0 {
            let timeout = self
                .timeout
                .saturating_mul(u32::try_from(inputs.len()).unwrap_or(u32::MAX));
            let deadline = Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| invalid("worker timeout overflow"))?;
            let mut lease = self.pool.acquire(
                python_pool::Key {
                    python: self.python.clone(),
                    digest: sha256.clone(),
                    max_address_space: self.max_worker_address_space,
                },
                &code,
                python_pool::Settings {
                    capacity: self.pool_size,
                    max_jobs: self.max_worker_jobs,
                    max_age: self.max_worker_age,
                    max_output_bytes: self.max_output_bytes,
                },
                deadline,
                PythonJobTiming {
                    operator: op.id.clone(),
                    epoch: inputs[0].epoch,
                    groups: inputs.len(),
                    prepare_ms: prepared.elapsed().as_secs_f64() * 1000.0,
                    ..PythonJobTiming::default()
                },
            )?;
            lease.run(temp.path(), entrypoint, jobs.len(), deadline)?;
            Some(lease)
        } else {
            self.run_isolated(temp.path(), entrypoint, jobs.len(), inputs.len())?;
            None
        };
        let ports: Vec<String> =
            serde_json::from_slice(&fs::read(temp.path().join("ports.json"))?)?;
        if ports != op.outputs.keys().cloned().collect::<Vec<_>>() {
            return Err(invalid("worker omitted or added output ports"));
        }
        let mut outputs = Vec::with_capacity(jobs.len());
        for index in 0..jobs.len() {
            let file = File::open(temp.path().join(format!("output-{index}.arrow")))?;
            outputs.push(read_output(FileReader::try_new(file, None)?, &ports)?);
        }
        let result = finish(outputs, temp.path())?;
        if let Some(lease) = &mut lease {
            lease.keep();
        }
        Ok(result)
    }
}

/// Decodes one group's worker result, already checked for the right ports.
fn read_output(reader: FileReader<File>, ports: &[String]) -> Result<Output> {
    let expected = [
        ("port", DataType::Utf8),
        ("event_time_ns", DataType::Int64),
        ("sample_key", DataType::Int64),
        ("value", DataType::Float64),
        ("text", DataType::Utf8),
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
        // Types were checked against the schema above.
        let ports = batch.column(0).as_string::<i32>();
        let times = batch.column(1).as_primitive::<Int64Type>();
        let samples = batch.column(2).as_primitive::<Int64Type>();
        let values = batch.column(3).as_primitive::<Float64Type>();
        let texts = batch.column(4).as_string::<i32>();
        let qualities = batch.column(5).as_primitive::<UInt32Type>();
        if [0, 1, 2, 5]
            .iter()
            .any(|&column| batch.column(column).null_count() != 0)
        {
            return Err(invalid("null worker output"));
        }
        for index in 0..batch.num_rows() {
            let value = match (values.is_valid(index), texts.is_valid(index)) {
                (true, false) => Scalar::Number(values.value(index)),
                (false, true) => Scalar::Text(texts.value(index).into()),
                _ => {
                    return Err(invalid(
                        "worker output rows need exactly one of value and text",
                    ));
                }
            };
            output
                .get_mut(ports.value(index))
                .ok_or_else(|| invalid("unknown output port"))?
                .push(OutputRow {
                    time: times.value(index),
                    sample: samples.value(index),
                    data: Value {
                        value,
                        quality: qualities.value(index),
                    },
                });
        }
    }
    Ok(output)
}

#[cfg(test)]
mod context_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn window_context_preserves_silent_inputs_and_previous_state() {
        let mut group: GroupInput = serde_json::from_value(json!({
            "epoch": 8, "applied_through": 12, "plan_id": "test", "group": 10,
            "rows": [],
            "inputs": [{"stream": "a", "role": "x", "valid_from": 11, "valid_to": 14,
                        "context": {"unit": "K"}}],
        }))
        .unwrap();
        let window = Window::Fixed {
            width_ns: 5,
            origin_ns: 0,
        };
        let expected = json!({
            "epoch": 8, "applied_through": 12, "plan_id": "test", "window_ns": 10,
            "window_start_ns": 10, "window_end_ns": 15,
            "inputs": [{"stream": "a", "role": "x", "valid_from": 11, "valid_to": 14,
                        "context": {"unit": "K"}, "span_start_ns": 11, "span_end_ns": 14}],
        });
        assert_eq!(
            window_context(&group, &window, |decl| Ok(serde_json::to_value(decl)?)).unwrap(),
            expected
        );

        group.previous = Some(
            serde_json::from_value(json!({
                "group": 5,
                "rows": [{"role": "x", "context": {}, "reading": {
                    "key": {"stream": "a", "time": 7}, "data": {"value": "fault"}, "revision": 1
                }}],
                "outputs": {"out": [{"time": 5, "sample": 1, "data": {"value": 3.0}}]}
            }))
            .unwrap(),
        );
        let mut expected = expected;
        expected["previous"] = json!({
            "window_ns": 5, "rows": [{"role": "x", "stream": "a", "event_time_ns": 7,
                "sample_key": 0, "text": "fault", "value": null, "quality": 0}],
            "outputs": {"out": [{"event_time_ns": 5, "sample_key": 1, "text": null,
                                 "value": 3.0, "quality": 0}]},
        });
        assert_eq!(
            window_context(&group, &window, |decl| Ok(serde_json::to_value(decl)?)).unwrap(),
            expected
        );
    }

    #[test]
    fn pointwise_context_saturates_the_end_of_an_open_input() {
        let group: GroupInput = serde_json::from_value(json!({
            "epoch": 1, "applied_through": 2, "plan_id": "test", "group": i64::MAX,
            "rows": [{"role": "x", "context": {}, "reading": {
                "key": {"stream": "a", "time": i64::MAX}, "data": {"value": 1.0}, "revision": 1
            }}],
            "inputs": [{"stream": "a", "role": "x"}],
        }))
        .unwrap();
        let context = window_context(&group, &Window::Pointwise, |decl| {
            Ok(serde_json::to_value(decl)?)
        })
        .unwrap();
        assert!(context.get("rows").is_none());
        assert_eq!(context["window_end_ns"], i64::MAX);
        assert_eq!(context["inputs"][0]["span_end_ns"], i64::MAX);
        assert_eq!(context["inputs"][0]["valid_to"], serde_json::Value::Null);
    }
}
