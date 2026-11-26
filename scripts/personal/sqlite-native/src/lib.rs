use std::collections::HashMap;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use napi::bindgen_prelude::{AsyncTask, BigInt, Either5, Function, Null, Uint8Array};
use napi::threadsafe_function::{
    ThreadsafeCallContext, ThreadsafeFunction, ThreadsafeFunctionCallMode,
};
use napi::{Env, Error, Result, Status, Task};
use napi_derive::napi;
use rusqlite::config::DbConfig;
use rusqlite::types::{Value, ValueRef};
use rusqlite::{Connection, OpenFlags, Statement, ffi};

type SqlValue = Either5<Null, f64, BigInt, String, Uint8Array>;
type ConnectionHandle = Arc<Mutex<Option<Connection>>>;
type RowSink = ThreadsafeFunction<RowBatch, bool, JsRowBatch, Status, false, false, 1>;

const ROW_BATCH_LIMIT: usize = 2048;
const ROW_BATCH_BYTES: usize = 1024 * 1024;

struct RowBatch {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

#[napi(object, object_from_js = false)]
pub struct JsRowBatch {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlValue>>,
}

#[napi(object)]
pub struct SqliteFailure {
    pub message: String,
    pub errcode: Option<i32>,
    pub code: Option<String>,
}

impl From<rusqlite::Error> for SqliteFailure {
    fn from(error: rusqlite::Error) -> Self {
        let errcode = match &error {
            rusqlite::Error::SqliteFailure(details, _) => Some(details.extended_code),
            _ => None,
        };
        Self {
            message: error.to_string(),
            errcode,
            code: errcode.map(|_| String::from("ERR_SQLITE_ERROR")),
        }
    }
}

#[napi(object, object_from_js = false)]
pub struct OpenResult {
    pub database: Option<Database>,
    pub failure: Option<SqliteFailure>,
}

#[napi(object, object_from_js = false)]
pub struct QueryResult {
    pub columns: Option<Vec<String>>,
    pub rows: Option<Vec<Vec<SqlValue>>>,
    pub changes: Option<BigInt>,
    pub last_insert_rowid: Option<BigInt>,
    pub failure: Option<SqliteFailure>,
}

#[napi]
pub struct Database {
    connection: ConnectionHandle,
}

#[napi]
impl Database {
    #[napi]
    pub fn query(
        &self,
        sql: String,
        params: Vec<SqlValue>,
        cached: bool,
        named: Option<Vec<NamedBinding>>,
        on_batch: Option<Function<'_, JsRowBatch, bool>>,
    ) -> Result<AsyncTask<Query>> {
        // Copy any JS buffers before scheduling work. SQLite never reads mutable JS storage.
        let bind = params
            .into_iter()
            .map(to_sqlite)
            .collect::<Result<Vec<_>>>()?;
        let named = named
            .map(|bindings| {
                bindings
                    .into_iter()
                    .map(|binding| Ok((binding.name, to_sqlite(binding.value)?)))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        let sink = on_batch
            .map(|handler| {
                handler
                    .build_threadsafe_function::<RowBatch>()
                    .callee_handled::<false>()
                    .max_queue_size::<1>()
                    .build_callback(|ctx: ThreadsafeCallContext<RowBatch>| {
                        Ok(JsRowBatch {
                            columns: ctx.value.columns,
                            rows: convert_rows(ctx.value.rows),
                        })
                    })
            })
            .transpose()?;
        Ok(AsyncTask::new(Query {
            connection: self.connection.clone(),
            sql,
            bind,
            named,
            cached,
            sink,
        }))
    }

    #[napi]
    pub fn close(&self) -> AsyncTask<Close> {
        AsyncTask::new(Close(self.connection.clone()))
    }
}

#[napi(object)]
pub struct NamedBinding {
    pub name: String,
    pub value: SqlValue,
}

#[napi]
pub fn open(filename: String, read_only: bool) -> AsyncTask<Open> {
    AsyncTask::new(Open {
        filename,
        read_only,
    })
}

pub struct Open {
    filename: String,
    read_only: bool,
}

impl Task for Open {
    type Output = rusqlite::Result<Connection>;
    type JsValue = OpenResult;

    fn compute(&mut self) -> Result<Self::Output> {
        Ok((|| {
            let flags = if self.read_only {
                OpenFlags::SQLITE_OPEN_READ_ONLY
            } else {
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
            };
            let connection = Connection::open_with_flags(&self.filename, flags)?;
            connection.busy_timeout(Duration::from_secs(5))?;
            connection.pragma_update(None, "foreign_keys", true)?;
            connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DDL, false)?;
            connection.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DML, false)?;
            connection.set_prepared_statement_cache_capacity(200);
            Ok(connection)
        })())
    }

    fn resolve(&mut self, _: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(match output {
            Ok(connection) => OpenResult {
                database: Some(Database {
                    connection: Arc::new(Mutex::new(Some(connection))),
                }),
                failure: None,
            },
            Err(error) => OpenResult {
                database: None,
                failure: Some(error.into()),
            },
        })
    }
}

fn to_sqlite(value: SqlValue) -> Result<Value> {
    Ok(match value {
        Either5::A(_) => Value::Null,
        Either5::B(value) => Value::Real(value),
        Either5::C(value) => {
            let (integer, lossless) = value.get_i64();
            if !lossless {
                return Err(Error::new(
                    Status::InvalidArg,
                    "SQLite integer exceeds signed 64-bit range",
                ));
            }
            Value::Integer(integer)
        }
        Either5::D(value) => Value::Text(value),
        Either5::E(value) => Value::Blob(value.to_vec()),
    })
}

fn from_sqlite(value: Value) -> SqlValue {
    match value {
        Value::Null => Either5::A(Null),
        Value::Integer(value) => Either5::C(BigInt::from(value)),
        Value::Real(value) => Either5::B(value),
        Value::Text(value) => Either5::D(value),
        Value::Blob(value) => Either5::E(value.into()),
    }
}

pub struct Query {
    connection: ConnectionHandle,
    sql: String,
    bind: Vec<Value>,
    named: Option<Vec<(String, Value)>>,
    cached: bool,
    sink: Option<RowSink>,
}

fn invalid_named_binding(message: String) -> SqliteFailure {
    SqliteFailure {
        message,
        errcode: None,
        code: Some(String::from("ERR_INVALID_STATE")),
    }
}

fn bind_parameters(
    statement: &mut Statement<'_>,
    positional: &[Value],
    named: Option<&[(String, Value)]>,
) -> std::result::Result<(), SqliteFailure> {
    let count = statement.parameter_count();
    if let Some(named) = named {
        let mut bare = HashMap::new();
        for index in 1..=count {
            if let Some(prefixed) = statement.parameter_name(index) {
                let key = &prefixed[1..];
                if let Some((previous, _)) = bare.insert(key, (prefixed, index)) {
                    return Err(invalid_named_binding(format!(
                        "Cannot create bare named parameter '{key}' because of conflicting names '{previous}' and '{prefixed}'.",
                    )));
                }
            }
        }
        // Resolve names before mutably borrowing the statement to bind.
        let indices = named
            .iter()
            .map(|(name, _)| {
                if matches!(name.as_bytes().first(), Some(b':' | b'@' | b'$' | b'?')) {
                    Ok(statement.parameter_index(name)?)
                } else {
                    Ok(bare.get(name.as_str()).map(|(_, index)| *index))
                }
                .and_then(|index| {
                    index.ok_or_else(|| {
                        invalid_named_binding(format!("Unknown named parameter '{name}'"))
                    })
                })
            })
            .collect::<std::result::Result<Vec<_>, SqliteFailure>>()?;
        for ((_, value), index) in named.iter().zip(indices) {
            statement.raw_bind_parameter(index, value)?;
        }
    }

    let mut next = 1;
    for value in positional {
        while next <= count
            && statement
                .parameter_name(next)
                .is_some_and(|name| !name.starts_with('?'))
        {
            next += 1;
        }
        if next > count {
            return Err(
                rusqlite::Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_RANGE), None).into(),
            );
        }
        statement.raw_bind_parameter(next, value)?;
        next += 1;
    }
    Ok(())
}

pub enum StatementResult {
    Rows(Vec<String>, Vec<Vec<Value>>),
    Run(u64, i64),
}

fn convert_rows(rows: Vec<Vec<Value>>) -> Vec<Vec<SqlValue>> {
    rows.into_iter()
        .map(|row| row.into_iter().map(from_sqlite).collect())
        .collect()
}

fn send_batch(sink: &RowSink, batch: RowBatch) -> std::result::Result<(), SqliteFailure> {
    let (ack, ready) = mpsc::sync_channel(1);
    let queued = sink.call_with_return_value(
        batch,
        ThreadsafeFunctionCallMode::NonBlocking,
        move |accepted, _| {
            let _ = ack.send(accepted.unwrap_or(false));
            Ok(())
        },
    );
    if queued == Status::Ok && ready.recv_timeout(Duration::from_secs(30)) == Ok(true) {
        return Ok(());
    }
    Err(SqliteFailure {
        message: String::from("SQLite row batch was not accepted"),
        errcode: None,
        code: None,
    })
}

fn run_statement(
    connection: &Connection,
    statement: &mut Statement<'_>,
    bind: &[Value],
    named: Option<&[(String, Value)]>,
    sink: Option<&RowSink>,
) -> std::result::Result<StatementResult, SqliteFailure> {
    bind_parameters(statement, bind, named)?;
    let count = statement.column_count();
    if count == 0 {
        statement.raw_execute()?;
        return Ok(StatementResult::Run(
            connection.changes(),
            connection.last_insert_rowid(),
        ));
    }
    let columns: Vec<_> = statement
        .column_names()
        .into_iter()
        .map(String::from)
        .collect();
    let mut cursor = statement.raw_query();
    let mut rows = Vec::new();
    let mut bytes = 0;
    while let Some(row) = cursor.next()? {
        let mut cells = Vec::with_capacity(count);
        for index in 0..count {
            let cell = row.get_ref(index)?;
            bytes += match cell {
                ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes.len(),
                _ => 8,
            };
            cells.push(match cell {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(value) => Value::Integer(value),
                ValueRef::Real(value) => Value::Real(value),
                ValueRef::Text(bytes) => Value::Text(String::from_utf8_lossy(bytes).into_owned()),
                ValueRef::Blob(bytes) => Value::Blob(bytes.to_vec()),
            });
        }
        rows.push(cells);
        if let Some(sink) = sink
            && (rows.len() >= ROW_BATCH_LIMIT || bytes >= ROW_BATCH_BYTES)
        {
            send_batch(
                sink,
                RowBatch {
                    columns: columns.clone(),
                    rows: std::mem::take(&mut rows),
                },
            )?;
            bytes = 0;
        }
    }
    Ok(StatementResult::Rows(columns, rows))
}

impl Task for Query {
    type Output = std::result::Result<StatementResult, SqliteFailure>;
    type JsValue = QueryResult;

    fn compute(&mut self) -> Result<Self::Output> {
        let lock = self
            .connection
            .lock()
            .map_err(|_| connection_unavailable())?;
        let connection = lock.as_ref().ok_or_else(connection_unavailable)?;
        Ok(if self.cached {
            connection
                .prepare_cached(&self.sql)
                .map_err(SqliteFailure::from)
                .and_then(|mut statement| {
                    run_statement(
                        connection,
                        &mut statement,
                        &self.bind,
                        self.named.as_deref(),
                        self.sink.as_ref(),
                    )
                })
        } else {
            connection
                .prepare(&self.sql)
                .map_err(SqliteFailure::from)
                .and_then(|mut statement| {
                    run_statement(
                        connection,
                        &mut statement,
                        &self.bind,
                        self.named.as_deref(),
                        self.sink.as_ref(),
                    )
                })
        })
    }

    fn resolve(&mut self, _: Env, output: Self::Output) -> Result<Self::JsValue> {
        let mut result = QueryResult {
            columns: None,
            rows: None,
            changes: None,
            last_insert_rowid: None,
            failure: None,
        };
        match output {
            Ok(StatementResult::Rows(columns, rows)) => {
                result.columns = Some(columns);
                result.rows = Some(convert_rows(rows));
            }
            Ok(StatementResult::Run(changes, last_insert_rowid)) => {
                result.changes = Some(BigInt::from(changes));
                result.last_insert_rowid = Some(BigInt::from(last_insert_rowid));
            }
            Err(error) => result.failure = Some(error),
        }
        Ok(result)
    }
}

fn connection_unavailable() -> Error {
    Error::new(Status::GenericFailure, "SQLite connection is unavailable")
}

pub struct Close(ConnectionHandle);

impl Task for Close {
    type Output = ();
    type JsValue = ();

    fn compute(&mut self) -> Result<()> {
        let connection = self.0.lock().map_err(|_| connection_unavailable())?.take();
        if let Some(connection) = connection {
            connection
                .close()
                .map_err(|(_, error)| Error::new(Status::GenericFailure, error.to_string()))?;
        }
        Ok(())
    }

    fn resolve(&mut self, _: Env, (): ()) -> Result<()> {
        Ok(())
    }
}
