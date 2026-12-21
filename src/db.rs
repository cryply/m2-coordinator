//! The SQL surface the models need: one trait, so the same statements run in the
//! Durable Object and in host tests.

use serde::de::{DeserializeOwned, IgnoredAny};
use worker::{Result, SqlStorage, SqlStorageValue};

pub type Arg = SqlStorageValue;

pub trait Db {
    fn rows<T: DeserializeOwned>(&self, sql: &str, args: Vec<Arg>) -> Result<Vec<T>>;

    fn run(&self, sql: &str, args: Vec<Arg>) -> Result<()> {
        self.rows::<IgnoredAny>(sql, args).map(|_| ())
    }

    fn first<T: DeserializeOwned>(&self, sql: &str, args: Vec<Arg>) -> Result<Option<T>> {
        Ok(self.rows(sql, args)?.into_iter().next())
    }
}

impl Db for SqlStorage {
    fn rows<T: DeserializeOwned>(&self, sql: &str, args: Vec<Arg>) -> Result<Vec<T>> {
        self.exec(sql, args)?.to_array()
    }
}

#[cfg(test)]
pub mod memory {
    use super::*;
    use rusqlite::types::{Value as Sql, ValueRef};
    use serde_json::{Map, Value};
    use worker::Error;

    /// In-memory SQLite with the coordinator schema.
    pub struct Memory(rusqlite::Connection);

    impl Memory {
        pub fn new() -> Self {
            let db = Self::bare();
            crate::schema::migrate(&db).unwrap();
            db
        }

        /// No tables at all.
        pub fn bare() -> Self {
            Self(rusqlite::Connection::open_in_memory().unwrap())
        }
    }

    fn err(e: impl ToString) -> Error {
        Error::RustError(e.to_string())
    }

    fn param(arg: Arg) -> Sql {
        match arg {
            Arg::Null => Sql::Null,
            Arg::Boolean(b) => Sql::Integer(b.into()),
            Arg::Integer(i) => Sql::Integer(i),
            Arg::Float(f) => Sql::Real(f),
            Arg::String(s) => Sql::Text(s),
            Arg::Blob(b) => Sql::Blob(b),
        }
    }

    fn json(value: ValueRef) -> Value {
        match value {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(i) => i.into(),
            ValueRef::Real(f) => f.into(),
            ValueRef::Text(t) => String::from_utf8_lossy(t).into(),
            ValueRef::Blob(b) => b.to_vec().into(),
        }
    }

    impl Db for Memory {
        fn rows<T: DeserializeOwned>(&self, sql: &str, args: Vec<Arg>) -> Result<Vec<T>> {
            let mut stmt = self.0.prepare(sql).map_err(err)?;
            let names: Vec<String> = stmt.column_names().map(str::to_string).collect();
            let params = rusqlite::params_from_iter(args.into_iter().map(param));
            if names.is_empty() {
                stmt.execute(params).map_err(err)?;
                return Ok(Vec::new());
            }
            let mut rows = stmt.query(params).map_err(err)?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(err)? {
                let mut map = Map::new();
                for (i, name) in names.iter().enumerate() {
                    map.insert(name.clone(), json(row.get_ref(i).map_err(err)?));
                }
                out.push(serde_json::from_value(Value::Object(map)).map_err(err)?);
            }
            Ok(out)
        }
    }
}
