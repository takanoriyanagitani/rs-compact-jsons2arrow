//! Converts the "compact" jsons to a record batch.
//!
//! ## Example input
//! - schema(not json)
//!   - timestamp: Timestamp, us
//!   - severity: Utf8
//!   - body: Utf8
//! - columns: ``["timestamp", "severity", "body"]``
//! - rows:
//!   - ``["2025-09-17T23:24:16.012345Z", "INFO", "apt update done"]``
//!   - ``["2025-08-17T23:24:16.012345Z", "WARN", "apt update failure"]``
//!   - ...

pub use arrow;

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use io::BufRead;

use serde_json::Number;
use serde_json::Value;

use arrow::record_batch::RecordBatch;

use arrow::datatypes::ArrowPrimitiveType;
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use arrow::datatypes::Schema;

use arrow::array::TimestampMicrosecondBuilder;
use arrow::compute::kernels::cast_utils::Parser;
use arrow::datatypes::TimeUnit;
use arrow::datatypes::TimestampMicrosecondType;

use arrow::array::Array;
use arrow::array::PrimitiveBuilder;

use arrow::array::BooleanBuilder;
use arrow::array::StringBuilder;

use arrow::array::Int8Builder;
use arrow::array::Int16Builder;
use arrow::array::Int32Builder;
use arrow::array::Int64Builder;

use arrow::array::Float32Builder;
use arrow::array::Float64Builder;

pub trait ValueToBuilder {
    fn finish(&mut self) -> Arc<dyn Array>;
    fn add_value(&mut self, v: Value) -> Result<(), io::Error>;
}

impl ValueToBuilder for BooleanBuilder {
    fn finish(&mut self) -> Arc<dyn Array> {
        let mb2: &mut BooleanBuilder = self;
        Arc::new(mb2.finish())
    }

    fn add_value(&mut self, v: Value) -> Result<(), io::Error> {
        let ob: Option<bool> = match v {
            Value::Bool(b) => Some(b),
            Value::Null => {
                self.append_null();
                return Ok(());
            }
            _ => None,
        };
        let b: bool = ob.ok_or(io::Error::other("not a bool"))?;
        self.append_value(b);
        Ok(())
    }
}

impl ValueToBuilder for StringBuilder {
    fn finish(&mut self) -> Arc<dyn Array> {
        let sb: &mut StringBuilder = self;
        Arc::new(sb.finish())
    }

    fn add_value(&mut self, v: Value) -> Result<(), io::Error> {
        let so: Option<String> = match v {
            Value::String(s) => Some(s),
            Value::Null => {
                self.append_null();
                return Ok(());
            }
            _ => None,
        };
        let s: String = so.ok_or(io::Error::other("not a string"))?;
        self.append_value(s);
        Ok(())
    }
}

impl ValueToBuilder for TimestampMicrosecondBuilder {
    fn finish(&mut self) -> Arc<dyn Array> {
        let tmb: &mut TimestampMicrosecondBuilder = self;
        Arc::new(tmb.finish())
    }

    fn add_value(&mut self, v: Value) -> Result<(), io::Error> {
        if v == Value::Null {
            self.append_null();
            return Ok(());
        }
        let oi: Option<i64> = val2timestamp_us(v);
        let i: i64 = oi.ok_or(io::Error::other("not a timestamp in us"))?;
        self.append_value(i);
        Ok(())
    }
}

pub struct NumberToPrimitive<T, F>
where
    T: ArrowPrimitiveType,
{
    pub builder: PrimitiveBuilder<T>,
    pub num2val: F,
}

impl<T, F> ValueToBuilder for NumberToPrimitive<T, F>
where
    T: ArrowPrimitiveType,
    F: Fn(Number) -> Option<T::Native>,
{
    fn finish(&mut self) -> Arc<dyn Array> {
        Arc::new(self.builder.finish())
    }

    fn add_value(&mut self, v: Value) -> Result<(), io::Error> {
        let no: Option<Number> = match v {
            Value::Number(n) => Some(n),
            Value::Null => {
                self.builder.append_null();
                return Ok(());
            }
            _ => None,
        };
        let to: Option<T::Native> = no.and_then(&self.num2val);
        let t: T::Native = to.ok_or(io::Error::other("unexpected value"))?;
        self.builder.append_value(t);
        Ok(())
    }
}

pub fn num2i64(n: Number) -> Option<i64> {
    n.as_i64()
}

pub fn num2i32(n: Number) -> Option<i32> {
    n.as_i64().and_then(|i| i.try_into().ok())
}

pub fn num2i16(n: Number) -> Option<i16> {
    n.as_i64().and_then(|i| i.try_into().ok())
}

pub fn num2i8(n: Number) -> Option<i8> {
    n.as_i64().and_then(|i| i.try_into().ok())
}

pub fn num2f64(n: Number) -> Option<f64> {
    n.as_f64()
}

pub fn num2f32(n: Number) -> Option<f32> {
    n.as_f64().map(|f| f as f32)
}

pub fn val2timestamp_us(v: Value) -> Option<i64> {
    match v {
        Value::String(s) => <TimestampMicrosecondType as Parser>::parse(&s),
        Value::Number(n) => n.as_i64(),
        _ => None,
    }
}

pub fn dtyp2builder(dtyp: &DataType) -> Result<Box<dyn ValueToBuilder>, io::Error> {
    match dtyp {
        DataType::Int64 => Ok(Box::new(NumberToPrimitive {
            builder: Int64Builder::new(),
            num2val: num2i64,
        })),

        DataType::Int32 => Ok(Box::new(NumberToPrimitive {
            builder: Int32Builder::new(),
            num2val: num2i32,
        })),

        DataType::Int16 => Ok(Box::new(NumberToPrimitive {
            builder: Int16Builder::new(),
            num2val: num2i16,
        })),

        DataType::Int8 => Ok(Box::new(NumberToPrimitive {
            builder: Int8Builder::new(),
            num2val: num2i8,
        })),

        DataType::Float64 => Ok(Box::new(NumberToPrimitive {
            builder: Float64Builder::new(),
            num2val: num2f64,
        })),

        DataType::Float32 => Ok(Box::new(NumberToPrimitive {
            builder: Float32Builder::new(),
            num2val: num2f32,
        })),

        DataType::Boolean => Ok(Box::new(BooleanBuilder::new())),
        DataType::Utf8 => Ok(Box::new(StringBuilder::new())),

        DataType::Timestamp(tu, _) => match tu {
            TimeUnit::Microsecond => Ok(Box::new(TimestampMicrosecondBuilder::new())),
            _ => Err(io::Error::other("unsupported timestamp type")),
        },

        _ => Err(io::Error::other("invalid data type")),
    }
}

pub fn jsons2batch<I>(fields: Vec<Field>, jsons: I) -> Result<RecordBatch, io::Error>
where
    I: Iterator<Item = Result<Vec<Value>, io::Error>>,
{
    let fsz: usize = fields.len();

    let mut bmap: BTreeMap<String, Box<dyn ValueToBuilder>> = BTreeMap::new();
    for fld in fields.iter() {
        let dtyp: &DataType = fld.data_type();
        let name: &str = fld.name();
        let bldr: Box<dyn ValueToBuilder> = dtyp2builder(dtyp)?;
        bmap.insert(name.into(), bldr);
    }

    for rrow in jsons {
        let row: Vec<Value> = rrow?;
        let colsz: usize = row.len();
        if colsz != fsz {
            return Err(io::Error::other("invalid row"));
        }

        let fr: &[Field] = &fields;
        let fi = fr.iter();
        let fc = fi.zip(row.into_iter());
        for pair in fc {
            let (fld, col) = pair;
            let name: &str = fld.name();
            let bldr: &mut Box<dyn ValueToBuilder> = bmap
                .get_mut(name)
                .ok_or(io::Error::other("unknown field"))?;
            let v2b: &mut dyn ValueToBuilder = bldr.as_mut();
            v2b.add_value(col)?;
        }
    }

    let rv: Result<Vec<Arc<dyn Array>>, io::Error> = fields
        .iter()
        .map(|f| {
            let name: &str = f.name();
            let mut bdv: Box<dyn ValueToBuilder> = bmap
                .remove(name)
                .ok_or(io::Error::other("builder missing"))?;
            let dv: &mut dyn ValueToBuilder = bdv.as_mut();
            let a: Arc<dyn Array> = dv.finish();
            Ok(a)
        })
        .collect();
    let v: Vec<Arc<dyn Array>> = rv?;

    let sch = Schema::new(fields);

    RecordBatch::try_new(sch.into(), v).map_err(io::Error::other)
}

/// Converts the arrays(json lines) to a batch.
pub fn json_arrays2batch<I>(fields: Vec<Field>, arrays: I) -> Result<RecordBatch, io::Error>
where
    I: Iterator<Item = Result<String, io::Error>>,
{
    let mapd = arrays.map(|rjson| {
        rjson.and_then(|json: String| serde_json::from_str(&json).map_err(io::Error::other))
    });
    jsons2batch(fields, mapd)
}

pub struct SimpleField {
    pub name: String,
    pub dtyp: String,
    pub null: bool,
}

impl TryFrom<SimpleField> for Field {
    type Error = io::Error;
    fn try_from(s: SimpleField) -> Result<Self, Self::Error> {
        let dtyp: DataType = str::parse(&s.dtyp).map_err(io::Error::other)?;
        Ok(Field::new(s.name, dtyp, s.null))
    }
}

pub fn str2field(s: &str, delim: char) -> Result<SimpleField, io::Error> {
    let mut splited = s.splitn(3, delim);
    let sname: &str = splited.next().ok_or(io::Error::other("name missing"))?;
    let sdtyp: &str = splited.next().ok_or(io::Error::other("dtyp missing"))?;
    let snull: &str = splited.next().unwrap_or_default();

    let null: bool = str::parse(snull).unwrap_or_default();

    Ok(SimpleField {
        name: sname.into(),
        dtyp: sdtyp.into(),
        null,
    })
}

impl core::str::FromStr for SimpleField {
    type Err = io::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        str2field(s, ':')
    }
}

/// Converts the str to Fields.
///
/// # Arguments
/// - s: The input string. e.g., ``severity:String:true,value:Int64:false, ...``
/// - delimp: The primary delimiter. e.g., ``','``.
/// - delims: The secondary delimiter. e.g., ``':'``.
pub fn str2fields(s: &str, delimp: char, delims: char) -> Result<Vec<Field>, io::Error> {
    let splited = s.split(delimp);
    let mapd = splited.map(|ndn| str2field(ndn, delims).and_then(|s| s.try_into()));
    mapd.collect()
}

pub const DELIMP_DEFAULT: char = '\t';
pub const DELIMS_DEFAULT: char = ':';

pub fn str2fields_default(s: &str) -> Result<Vec<Field>, io::Error> {
    str2fields(s, DELIMP_DEFAULT, DELIMS_DEFAULT)
}

pub fn stdin2batch_default(field_def: &str) -> Result<RecordBatch, io::Error> {
    let fields: Vec<Field> = str2fields_default(field_def)?;
    let i = io::stdin();
    let il = i.lock();
    let lines = il.lines();

    json_arrays2batch(fields, lines)
}
