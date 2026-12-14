// TODO: Rewrite the row! and/or values! macro to not use recursion (and thus not need
// the line below). See https://oneuptime.com/blog/post/2026-01-25-rust-recursion-limit/view
#![recursion_limit = "2000"]

use indexmap::{IndexMap, indexmap};
use rust_decimal::{Decimal, dec};
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_unit_struct::{Deserialize_unit_struct, Serialize_unit_struct};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    str::FromStr,
};

use rltbl_db::{
    AnyPool, AnyTransaction, Column, Error, JsonValue, Pool, Query, Row, Rows, StringRow, Value,
    ValueType,
    cache::{CachingStrategy, QUERY_CACHE_TABLE, TABLE_CACHE_TABLE},
    row,
    serde::{from_row, from_value, to_row, to_value},
    sql_parse::{get_accessed_tables, get_affected_tables, get_view_tables, validate_table_name},
    values,
};

#[cfg(any(feature = "rusqlite", feature = "libsql"))]
use rltbl_db::sqlite::MAX_PARAMS_SQLITE;

#[cfg(feature = "tokio-postgres")]
use rltbl_db::postgres::MAX_PARAMS_POSTGRES;

#[cfg(feature = "duckdb")]
use rltbl_db::duckdb_syntax::MAX_PARAMS_DUCKDB;

#[cfg(feature = "tokio-postgres")]
use rltbl_db::tokio_postgres::PostgresPool;

#[cfg(feature = "rusqlite")]
use rltbl_db::rusqlite::RusqlitePool;

#[cfg(feature = "libsql")]
use rltbl_db::libsql::LibSQLPool;

#[cfg(feature = "duckdb")]
use rltbl_db::duckdb::DuckdbPool;

// Type definitions used for serde tests:
#[derive(Deserialize, Serialize, PartialEq, Debug, Clone)]
struct BasicStruct {
    foo: u64,
}

#[derive(Deserialize_unit_struct, Serialize_unit_struct, PartialEq, Debug, Clone)]
struct UnitStruct;

#[derive(Deserialize, Serialize, PartialEq, Debug, Clone)]
struct NormalStruct {
    foo: String,
    bar: u64,
    list: Vec<i16>,
    tuple: (u64, String),
    json: JsonValue,
}

#[derive(Deserialize, Serialize, PartialEq, Debug, Clone)]
struct NewTypeStruct(i64);

#[derive(Deserialize, Serialize, PartialEq, Debug, Clone)]
struct TupleStruct(i64, i64);

#[derive(Deserialize, Serialize, PartialEq, Debug, Clone)]
enum Enumeration {
    UnitVariant,
    NewTypeVariant(f32),
    StructVariant(BasicStruct),
    TupleVariant(i64, i64),
}

#[derive(Deserialize, Serialize, PartialEq, Debug, Clone)]
struct NestedStruct {
    foo: Enumeration,
    bar: NormalStruct,
    foo_list: Vec<Enumeration>,
    bar_list: Vec<NormalStruct>,
    bar_tuple: (u32, i32, String),
}

#[derive(Deserialize, Serialize, PartialEq, Debug, Clone)]
struct ComplicatedStruct {
    // json
    json_simple_1: JsonValue,
    json_simple_2: JsonValue,
    json_simple_3: JsonValue,
    json_simple_4: JsonValue,
    json_complex: JsonValue,
    json_opt_none: Option<JsonValue>,
    json_opt_some: Option<JsonValue>,

    // bool
    boolean: bool,
    boolean_opt_none: Option<bool>,
    boolean_opt_some: Option<bool>,

    // i8
    tinyint: i8,
    tinyint_opt_none: Option<i8>,
    tinyint_opt_some: Option<i8>,

    // i16
    smallint: i16,
    smallint_opt_none: Option<i16>,
    smallint_opt_some: Option<i16>,

    // i32
    mediumint: i32,
    mediumint_opt_none: Option<i32>,
    mediumint_opt_some: Option<i32>,

    // i64
    bigint: i64,
    bigint_opt_none: Option<i64>,
    bigint_opt_some: Option<i64>,

    // u8
    tiny_unsigned: u8,
    tiny_unsigned_opt_none: Option<u8>,
    tiny_unsigned_opt_some: Option<u8>,

    // u16
    small_unsigned: u16,
    small_unsigned_opt_none: Option<u16>,
    small_unsigned_opt_some: Option<u16>,

    // u32
    medium_unsigned: u32,
    medium_unsigned_opt_none: Option<u32>,
    medium_unsigned_opt_some: Option<u32>,

    // u64
    big_unsigned: u64,
    big_unsigned_opt_none: Option<u64>,
    big_unsigned_opt_some: Option<u64>,

    // f32
    smallfloat: f32,
    smallfloat_opt_none: Option<f32>,
    smallfloat_opt_some: Option<f32>,

    // f64
    bigfloat: f64,
    bigfloat_opt_none: Option<f64>,
    bigfloat_opt_some: Option<f64>,

    // String
    text: String,
    text_opt_none: Option<String>,
    text_opt_some: Option<String>,

    // Note that rust's serializer serializes Decimal values to text (see also below).
    biggerfloat: Decimal,
    biggerfloat_opt_none: Option<Decimal>,
    biggerfloat_opt_some: Option<Decimal>,

    // A vector of u8 (bytes)
    sequence: Vec<u8>,
    sequence_opt_none: Option<Vec<u8>>,
    sequence_opt_some: Option<Vec<u8>>,

    // Enum
    enumeration: Enumeration,
    enumeration_opt_none: Option<Enumeration>,
    enumeration_opt_some: Option<Enumeration>,

    // Struct variant
    struct_variant: Enumeration,
    struct_variant_opt_none: Option<Enumeration>,
    struct_variant_opt_some: Option<Enumeration>,

    // Tuple variant
    tuple_variant: Enumeration,
    tuple_variant_opt_none: Option<Enumeration>,
    tuple_variant_opt_some: Option<Enumeration>,

    // Unit struct
    unit_struct: UnitStruct,
    unit_struct_opt_none: Option<UnitStruct>,
    unit_struct_opt_some: Option<UnitStruct>,

    // Struct
    structure: NormalStruct,
    structure_opt_none: Option<NormalStruct>,
    structure_opt_some: Option<NormalStruct>,

    // Newtype struct
    newtype_struct: NewTypeStruct,
    newtype_struct_opt_none: Option<NewTypeStruct>,
    newtype_struct_opt_some: Option<NewTypeStruct>,

    // Tuple
    tuple: (u32, String),
    tuple_opt_none: Option<(u32, String)>,
    tuple_opt_some: Option<(u32, String)>,

    // Tuple struct
    tuple_struct: TupleStruct,
    tuple_struct_opt_none: Option<TupleStruct>,
    tuple_struct_opt_some: Option<TupleStruct>,

    // Nested struct
    nested_struct: NestedStruct,
    nested_struct_opt_none: Option<NestedStruct>,
    nested_struct_opt_some: Option<NestedStruct>,
}

#[test]
fn test_serde() {
    // Primitives:
    let expected_deserialized = ();
    let expected_serialized = Value::Null;
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: () = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = true;
    let expected_serialized = Value::Boolean(true);
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: bool = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = i8::MAX;
    let expected_serialized = Value::SmallInteger(i8::MAX.into());
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: i8 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = i16::MAX;
    let expected_serialized = Value::SmallInteger(i16::MAX.into());
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: i16 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = i32::MAX;
    let expected_serialized = Value::Integer(i32::MAX.into());
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: i32 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = i64::MAX;
    let expected_serialized = Value::BigInteger(i64::MAX.into());
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: i64 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    // TODO
    // let expected_deserialized = 1_i128;
    // let expected_serialized = Value::SmallInteger(1);
    // let value = to_value(&expected_deserialized).unwrap();
    // assert_eq!(value, expected_serialized);
    // let value: i128 = from_value(&value).unwrap();
    // assert_eq!(value, expected_deserialized);

    let expected_deserialized = u8::MAX;
    let expected_serialized = Value::SmallInteger(u8::MAX.into());
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: u8 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = u16::MAX;
    let expected_serialized = Value::Integer(u16::MAX.into());
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: u16 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = u32::MAX;
    let expected_serialized = Value::BigInteger(u32::MAX.into());
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: u32 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = 1_u64;
    let expected_serialized = Value::BigInteger(1);
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: u64 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    // TODO
    // let expected_deserialized = 1_u128;
    // let expected_serialized = Value::SmallInteger(1);
    // let value = to_value(&expected_deserialized).unwrap();
    // assert_eq!(value, expected_serialized);
    // let value: u128 = from_value(&value).unwrap();
    // assert_eq!(value, expected_deserialized);

    let expected_deserialized = f32::MAX;
    let expected_serialized = Value::Real(f32::MAX);
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: f32 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = f32::MAX as f64 * 2.0;
    let expected_serialized = Value::BigReal(f32::MAX as f64 * 2.0);
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: f64 = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    // Options, tuples, seqs, and maps:
    let expected_deserialized = None::<String>;
    let expected_serialized = Value::Null;
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: Option<String> = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = (1_i16, 3_u32);
    let expected_serialized = Value::Json(json!([1_i16, 3_u32]));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: (i16, u32) = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = [-11_i32, 20_i32];
    let expected_serialized = Value::Json(json!([-11_i32, 20_i32]));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: [i32; 2] = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = vec![1_f32, 3_f32];
    let expected_serialized = Value::Json(json!([1_f32, 3_f32]));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: Vec<f32> = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized: Vec<u64> = vec![];
    let expected_serialized = Value::Json(json!([]));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: Vec<u64> = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized: HashSet<u64> = HashSet::new();
    let expected_serialized = Value::Json(json!([]));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: HashSet<u64> = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = [("foo".to_string(), true)]
        .into_iter()
        .collect::<HashMap<_, _>>();
    let expected_serialized = Value::Json(json!({"foo": true}));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: HashMap<String, bool> = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = HashMap::<String, u64>::new();
    let expected_serialized = Value::Json(json!({}));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: HashMap<String, u64> = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    // More complex types:
    let expected_deserialized = BasicStruct { foo: 1 };
    let expected_serialized = Value::Json(json!({"foo": 1}));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: BasicStruct = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_deserialized = ComplicatedStruct {
        json_simple_1: json!(1724),
        json_simple_2: JsonValue::Null,
        json_simple_3: JsonValue::Bool(true),
        json_simple_4: JsonValue::String("foo".into()),
        json_complex: json!({"alpha": 10}),
        json_opt_none: None,
        json_opt_some: Some(json!({})),

        boolean: true,
        boolean_opt_none: None,
        boolean_opt_some: Some(true),

        tinyint: 1,
        tinyint_opt_none: None,
        tinyint_opt_some: Some(1),

        smallint: 1,
        smallint_opt_none: None,
        smallint_opt_some: Some(1),

        mediumint: 1,
        mediumint_opt_none: None,
        mediumint_opt_some: Some(1),

        bigint: 1,
        bigint_opt_none: None,
        bigint_opt_some: Some(1),

        tiny_unsigned: 1,
        tiny_unsigned_opt_none: None,
        tiny_unsigned_opt_some: Some(1),

        small_unsigned: 1,
        small_unsigned_opt_none: None,
        small_unsigned_opt_some: Some(1),

        medium_unsigned: 1,
        medium_unsigned_opt_none: None,
        medium_unsigned_opt_some: Some(1),

        big_unsigned: 1,
        big_unsigned_opt_none: None,
        big_unsigned_opt_some: Some(1),

        smallfloat: 1_f32,
        smallfloat_opt_none: None,
        smallfloat_opt_some: Some(1_f32),

        bigfloat: 1_f64,
        bigfloat_opt_none: None,
        bigfloat_opt_some: Some(1_f64),

        text: 1.to_string(),
        text_opt_none: None,
        text_opt_some: Some(1.to_string()),

        biggerfloat: dec!(1),
        biggerfloat_opt_none: None,
        biggerfloat_opt_some: Some(dec!(1)),

        // Compound types:
        sequence: vec![0, 1, 2],
        sequence_opt_none: None,
        sequence_opt_some: Some(vec![0, 1, 2]),

        enumeration: Enumeration::NewTypeVariant(1.0),
        enumeration_opt_none: None,
        enumeration_opt_some: Some(Enumeration::UnitVariant),

        struct_variant: Enumeration::StructVariant(BasicStruct { foo: 1 }),
        struct_variant_opt_none: None,
        struct_variant_opt_some: Some(Enumeration::StructVariant(BasicStruct { foo: 1 })),

        tuple_variant: Enumeration::TupleVariant(1, 1),
        tuple_variant_opt_none: None,
        tuple_variant_opt_some: Some(Enumeration::TupleVariant(1, 1)),

        unit_struct: UnitStruct,
        unit_struct_opt_none: None,
        unit_struct_opt_some: Some(UnitStruct),

        structure: NormalStruct {
            foo: String::from("bar"),
            bar: 1,
            list: vec![1, 2, 3],
            tuple: (1, String::from("bar")),
            json: json!([13, 14.0]),
        },
        structure_opt_none: None,
        structure_opt_some: Some(NormalStruct {
            foo: String::from("bar"),
            bar: 1,
            list: vec![1, 2, 3],
            tuple: (1, String::from("bar")),
            json: json!({"foo": 13.2, "bar": "yes"}),
        }),

        newtype_struct: NewTypeStruct(1),
        newtype_struct_opt_none: None,
        newtype_struct_opt_some: Some(NewTypeStruct(1)),

        tuple: (1, String::from("bar")),
        tuple_opt_none: None,
        tuple_opt_some: Some((1, String::from("bar"))),

        tuple_struct: TupleStruct(111, 111),
        tuple_struct_opt_none: None,
        tuple_struct_opt_some: Some(TupleStruct(111, 111)),

        nested_struct: NestedStruct {
            foo: Enumeration::NewTypeVariant(1.0),
            bar: NormalStruct {
                foo: String::from("bar"),
                bar: 1,
                list: vec![1, 2, 3],
                tuple: (1, String::from("bar")),
                json: json!([]),
            },
            foo_list: vec![Enumeration::NewTypeVariant(1.0)],
            bar_list: vec![NormalStruct {
                foo: String::from("bar"),
                bar: 1,
                list: vec![1, 2, 3],
                tuple: (1, String::from("bar")),
                json: json!([JsonValue::Null, json!({})]),
            }],
            bar_tuple: (1, 1, String::from("bar")),
        },
        nested_struct_opt_none: None,
        nested_struct_opt_some: Some(NestedStruct {
            foo: Enumeration::NewTypeVariant(1.0),
            bar: NormalStruct {
                foo: String::from("bar"),
                bar: 1,
                list: vec![1, 2, 3],
                tuple: (1, String::from("bar")),
                json: JsonValue::Null,
            },
            foo_list: vec![Enumeration::NewTypeVariant(1.0)],
            bar_list: vec![NormalStruct {
                foo: String::from("bar"),
                bar: 1,
                list: vec![1, 2, 3],
                tuple: (1, String::from("bar")),
                json: json!("Semmelweis"),
            }],
            bar_tuple: (1, 1, String::from("bar")),
        }),
    };
    let expected_serialized = Value::Json(json!({
        "json_simple_1": 1724,
        "json_simple_2": JsonValue::Null,
        "json_simple_3": true,
        "json_simple_4": "foo",
        "json_complex": {"alpha": 10},
        "json_opt_none": JsonValue::Null,
        "json_opt_some": {},

        "boolean": true,
        "boolean_opt_none": JsonValue::Null,
        "boolean_opt_some": true,

        "tinyint": 1,
        "tinyint_opt_none": JsonValue::Null,
        "tinyint_opt_some": 1,

        "smallint": 1,
        "smallint_opt_none": JsonValue::Null,
        "smallint_opt_some": 1,

        "mediumint": 1,
        "mediumint_opt_none": JsonValue::Null,
        "mediumint_opt_some": 1,

        "bigint": 1,
        "bigint_opt_none": JsonValue::Null,
        "bigint_opt_some": 1,

        "tiny_unsigned": 1,
        "tiny_unsigned_opt_none": JsonValue::Null,
        "tiny_unsigned_opt_some": 1,

        "small_unsigned": 1,
        "small_unsigned_opt_none": JsonValue::Null,
        "small_unsigned_opt_some": 1,

        "medium_unsigned": 1,
        "medium_unsigned_opt_none": JsonValue::Null,
        "medium_unsigned_opt_some": 1,

        "big_unsigned": 1,
        "big_unsigned_opt_none": JsonValue::Null,
        "big_unsigned_opt_some": 1,

        "smallfloat": 1_f32,
        "smallfloat_opt_none": JsonValue::Null,
        "smallfloat_opt_some": 1_f32,

        "bigfloat": 1_f64,
        "bigfloat_opt_none": JsonValue::Null,
        "bigfloat_opt_some": 1_f64,

        "text": 1.to_string(),
        "text_opt_none": JsonValue::Null,
        "text_opt_some": 1.to_string(),

        "biggerfloat": "1",
        "biggerfloat_opt_none": JsonValue::Null,
        "biggerfloat_opt_some": "1",

        "sequence": [0, 1, 2],
        "sequence_opt_none": JsonValue::Null,
        "sequence_opt_some": [0, 1, 2],

        "enumeration": {"NewTypeVariant": 1.0},
        "enumeration_opt_none": JsonValue::Null,
        "enumeration_opt_some": "UnitVariant",

        "struct_variant": {"StructVariant":{"foo": 1}},
        "struct_variant_opt_none": JsonValue::Null,
        "struct_variant_opt_some": {"StructVariant":{"foo": 1}},

        "tuple_variant": {"TupleVariant":[1,1]},
        "tuple_variant_opt_none": JsonValue::Null,
        "tuple_variant_opt_some": {"TupleVariant":[1, 1]},

        "unit_struct": "UnitStruct",
        "unit_struct_opt_none": JsonValue::Null,
        "unit_struct_opt_some": "UnitStruct",

        "structure": {
            "foo": "bar",
            "bar": 1,
            "list": [1, 2, 3],
            "tuple": [1, "bar"],
            "json": [13, 14.0]
        },
        "structure_opt_none": JsonValue::Null,
        "structure_opt_some": {
            "foo": "bar",
            "bar": 1,
            "list": [1, 2, 3],
            "tuple": [1, "bar"],
            "json": {"foo": 13.2, "bar": "yes"}
        },

        "newtype_struct": 1_i64,
        "newtype_struct_opt_none": JsonValue::Null,
        "newtype_struct_opt_some": 1_i64,

        "tuple": [1, "bar"],
        "tuple_opt_none": JsonValue::Null,
        "tuple_opt_some": [1,"bar"],

        "tuple_struct": [111,111],
        "tuple_struct_opt_none": JsonValue::Null,
        "tuple_struct_opt_some": [111,111],

        "nested_struct": {
            "foo": {"NewTypeVariant":1.0},
            "bar": {
                "foo": "bar",
                "bar": 1,
                "list": [1, 2, 3],
                "tuple": [1, "bar"],
                "json": []
            },
            "foo_list":[{"NewTypeVariant": 1.0}],
            "bar_list":[{
                "foo": "bar",
                "bar": 1,
                "list": [1, 2, 3],
                "tuple": [1, "bar"],
                "json": [JsonValue::Null, {}]
            }],
            "bar_tuple": [1, 1, "bar"]
        },
        "nested_struct_opt_none": JsonValue::Null,
        "nested_struct_opt_some": {
            "foo": {"NewTypeVariant": 1.0},
            "bar": {
                "foo": "bar",
                "bar": 1,
                "list": [1, 2, 3],
                "tuple": [1, "bar"],
                "json": JsonValue::Null
            },
            "foo_list":[{"NewTypeVariant": 1.0}],
            "bar_list":[{
                "foo": "bar",
                "bar": 1,
                "list": [1, 2, 3],
                "tuple": [1, "bar"],
                "json": "Semmelweis"
            }],
            "bar_tuple": [1, 1, "bar"]
        }
    }));
    let value = to_value(&expected_deserialized).unwrap();
    assert_eq!(value, expected_serialized);
    let value: ComplicatedStruct = from_value(&value).unwrap();
    assert_eq!(value, expected_deserialized);

    let expected_serialized_row = Row {
        map: indexmap! {
            "json_simple_1".to_string() => Value::BigInteger(1724),
            "json_simple_2".to_string() => Value::Null,
            "json_simple_3".to_string() => Value::Boolean(true),
            "json_simple_4".to_string() => Value::Text("foo".to_string()),
            "json_complex".to_string() => Value::Json(json!({"alpha": 10})),
            "json_opt_none".to_string() => Value::Null,
            "json_opt_some".to_string() => Value::Json(json!({})),

            "boolean".to_string() => Value::Boolean(true),
            "boolean_opt_none".to_string() => Value::Null,
            "boolean_opt_some".to_string() => Value::Boolean(true),

            "tinyint".to_string() => Value::SmallInteger(1),
            "tinyint_opt_none".to_string() => Value::Null,
            "tinyint_opt_some".to_string() => Value::SmallInteger(1),

            "smallint".to_string() => Value::SmallInteger(1),
            "smallint_opt_none".to_string() => Value::Null,
            "smallint_opt_some".to_string() => Value::SmallInteger(1),

            "mediumint".to_string() => Value::Integer(1),
            "mediumint_opt_none".to_string() => Value::Null,
            "mediumint_opt_some".to_string() => Value::Integer(1),

            "bigint".to_string() => Value::BigInteger(1),
            "bigint_opt_none".to_string() => Value::Null,
            "bigint_opt_some".to_string() => Value::BigInteger(1),

            "tiny_unsigned".to_string() => Value::SmallInteger(1),
            "tiny_unsigned_opt_none".to_string() => Value::Null,
            "tiny_unsigned_opt_some".to_string() => Value::SmallInteger(1),

            "small_unsigned".to_string() => Value::SmallInteger(1),
            "small_unsigned_opt_none".to_string() => Value::Null,
            "small_unsigned_opt_some".to_string() => Value::SmallInteger(1),

            "medium_unsigned".to_string() => Value::Integer(1),
            "medium_unsigned_opt_none".to_string() => Value::Null,
            "medium_unsigned_opt_some".to_string() => Value::Integer(1),

            "big_unsigned".to_string() => Value::BigInteger(1),
            "big_unsigned_opt_none".to_string() => Value::Null,
            "big_unsigned_opt_some".to_string() => Value::BigInteger(1),

            "smallfloat".to_string() => Value::Real(1.0),
            "smallfloat_opt_none".to_string() => Value::Null,
            "smallfloat_opt_some".to_string() => Value::Real(1.0),

            "bigfloat".to_string() => Value::BigReal(1.0),
            "bigfloat_opt_none".to_string() => Value::Null,
            "bigfloat_opt_some".to_string() => Value::BigReal(1.0),

            "text".to_string() => Value::Text(1.to_string()),
            "text_opt_none".to_string() => Value::Null,
            "text_opt_some".to_string() => Value::Text(1.to_string()),

            "biggerfloat".to_string() => Value::Text("1".to_string()),
            "biggerfloat_opt_none".to_string() => Value::Null,
            "biggerfloat_opt_some".to_string() => Value::Text("1".to_string()),

            "sequence".to_string() => Value::Json(json!([0, 1, 2])),
            "sequence_opt_none".to_string() => Value::Null,
            "sequence_opt_some".to_string() => Value::Json(json!([0, 1, 2])),

            "enumeration".to_string() => Value::Json(json!({"NewTypeVariant": 1.0})),
            "enumeration_opt_none".to_string() => Value::Null,
            "enumeration_opt_some".to_string() => Value::Json(json!("UnitVariant")),

            "struct_variant".to_string() => Value::Json(json!({"StructVariant": {"foo": 1}})),
            "struct_variant_opt_none".to_string() => Value::Null,
            "struct_variant_opt_some".to_string() => Value::Json(json!({"StructVariant": {"foo": 1}})),

            "tuple_variant".to_string() => Value::Json(json!({"TupleVariant": [1,1]})),
            "tuple_variant_opt_none".to_string() => Value::Null,
            "tuple_variant_opt_some".to_string() => Value::Json(json!({"TupleVariant": [1, 1]})),

            "unit_struct".to_string() => Value::Text("UnitStruct".to_string()),
            "unit_struct_opt_none".to_string() => Value::Null,
            "unit_struct_opt_some".to_string() => Value::Text("UnitStruct".to_string()),

            "structure".to_string() => Value::Json(json!({
                "foo": "bar",
                "bar": 1,
                "list": [1, 2, 3],
                "tuple": [1, "bar"],
                "json": [13, 14.0]
            })),
            "structure_opt_none".to_string() => Value::Null,
            "structure_opt_some".to_string() => Value::Json(json!({
                "foo": "bar",
                "bar": 1,
                "list": [1, 2, 3],
                "tuple": [1, "bar"],
                "json": {"foo": 13.2, "bar": "yes"}
            })),

            "newtype_struct".to_string() => Value::BigInteger(1),
            "newtype_struct_opt_none".to_string() => Value::Null,
            "newtype_struct_opt_some".to_string() => Value::BigInteger(1),

            "tuple".to_string() => Value::Json(json!([1,"bar"])),
            "tuple_opt_none".to_string() => Value::Null,
            "tuple_opt_some".to_string() => Value::Json(json!([1,"bar"])),

            "tuple_struct".to_string() => Value::Json(json!([111,111])),
            "tuple_struct_opt_none".to_string() => Value::Null,
            "tuple_struct_opt_some".to_string() => Value::Json(json!([111,111])),

            "nested_struct".to_string() => Value::Json(json!({
                "foo": {"NewTypeVariant":1.0},
                "bar": {
                    "foo": "bar",
                    "bar": 1,
                    "list": [1, 2, 3],
                    "tuple": [1, "bar"],
                    "json": []
                },
                "foo_list":[{"NewTypeVariant": 1.0}],
                "bar_list":[{
                    "foo": "bar",
                    "bar": 1,
                    "list": [1, 2, 3],
                    "tuple": [1, "bar"],
                    "json": [JsonValue::Null, {}]
                }],
                "bar_tuple": [1, 1, "bar"]
            })),
            "nested_struct_opt_none".to_string() => Value::Null,
            "nested_struct_opt_some".to_string() => Value::Json(json!({
                "foo": {"NewTypeVariant": 1.0},
                "bar": {
                    "foo": "bar",
                    "bar": 1,
                    "list": [1, 2, 3],
                    "tuple": [1, "bar"],
                    "json": JsonValue::Null
                },
                "foo_list":[{"NewTypeVariant": 1.0}],
                "bar_list":[{
                    "foo": "bar",
                    "bar": 1,
                    "list": [1, 2, 3],
                    "tuple": [1, "bar"],
                    "json": "Semmelweis"
                }],
                "bar_tuple": [1, 1, "bar"]
            }))
        },
    };

    let row = to_row(&expected_deserialized).unwrap();
    assert_eq!(row, expected_serialized_row, "to_row");
    let row: ComplicatedStruct = from_row(&row).unwrap();
    assert_eq!(row, expected_deserialized, "from_row");
}

#[test]
fn test_serde_row() {
    let before = NormalStruct {
        foo: String::from("bar"),
        bar: 1,
        list: vec![1, 2, 3],
        tuple: (1, String::from("bar")),
        json: json!([13, 14.0]),
    };
    let row = to_row(&before).expect("to_row");
    let after: NormalStruct = from_row(&row).expect("from_row");
    assert_eq!(before, after, "normal struct as row");

    let before_struct = NestedStruct {
        foo: Enumeration::NewTypeVariant(1.0),
        bar: NormalStruct {
            foo: String::from("bar"),
            bar: 1,
            list: vec![1, 2, 3],
            tuple: (1, String::from("bar")),
            json: json!([]),
        },
        foo_list: vec![Enumeration::NewTypeVariant(1.0)],
        bar_list: vec![NormalStruct {
            foo: String::from("bar"),
            bar: 1,
            list: vec![1, 2, 3],
            tuple: (1, String::from("bar")),
            json: json!([JsonValue::Null, json!({})]),
        }],
        bar_tuple: (1, 1, String::from("bar")),
    };
    let before_row = row! {
        "foo" => json!(Enumeration::NewTypeVariant(1.0)),
        "bar" => json!(NormalStruct {
            foo: String::from("bar"),
            bar: 1,
            list: vec![1, 2, 3],
            tuple: (1, String::from("bar")),
            json: json!([]),
        }),
        "foo_list" => json!(vec![Enumeration::NewTypeVariant(1.0)]),
        "bar_list" => json!(vec![NormalStruct {
            foo: String::from("bar"),
            bar: 1,
            list: vec![1, 2, 3],
            tuple: (1, String::from("bar")),
            json: json!([JsonValue::Null, json!({})]),
        }]),
        "bar_tuple" => json!((1, 1, String::from("bar"))),
    };
    let row = to_row(&before_struct).expect("to_row");
    assert_eq!(before_row, row, "nested struct as row");
    let after: NestedStruct = from_row(&row).expect("from_row");
    assert_eq!(before_struct, after, "nested struct as row");
}

#[test]
fn test_macros() {
    let params = values![1_i32, "foo", 1.1_f64];
    assert_eq!(
        params,
        [
            Value::Integer(1),
            Value::Text("foo".to_string()),
            Value::BigReal(1.1_f64)
        ]
    );

    // Row with values:
    let mut expected_db_row = Row::new();
    expected_db_row
        .map
        .insert("foo".to_string(), Value::Boolean(true));
    expected_db_row
        .map
        .insert("bar".to_string(), Value::BigReal(1_f64));

    assert_eq!(expected_db_row, row! { "foo" => true, "bar" => 1_f64});

    // Empty row:
    assert_eq!(row! {}, Row::new());
}

#[test]
fn test_min_typing() {
    let column_values = vec![
        // Column A:
        vec![
            Value::from(true),
            Value::from(1),
            Value::from(u64::MAX),
            Value::from(2.1),
            Value::from(f64::MAX),
        ],
        // Column B:
        vec![
            Value::from(1),
            Value::from(true),
            Value::from(u64::MAX),
            Value::from(2.1),
            Value::from(f64::MAX),
        ],
        // Column C:
        vec![
            Value::from(f64::MAX),
            Value::from(1),
            Value::from(true),
            Value::from(u64::MAX),
            Value::from(2.1),
        ],
        // Column D:
        vec![
            Value::from("alphanum"),
            Value::from(f32::MAX),
            Value::from(true),
            Value::from(25),
            Value::from(i32::MAX),
        ],
        // Column E:
        vec![
            Value::from(true),
            Value::from(true),
            Value::from(true),
            Value::from(false),
            Value::from(0),
        ],
        // Column F:
        vec![
            Value::from(1),
            Value::from(2.1),
            Value::from(2.1),
            Value::from(i64::MAX),
            Value::Null,
        ],
        // Column G:
        vec![
            Value::Null,
            Value::from(i64::MAX),
            Value::from(2.1),
            Value::from(1),
            Value::from(2.1),
        ],
        // Column H:
        vec![
            Value::Null,
            Value::from(i32::MAX),
            Value::from(2),
            Value::from(1),
            Value::from(i32::MAX),
        ],
        // Column I:
        vec![
            Value::Null,
            Value::from(i16::MAX),
            Value::from(2),
            Value::from(1),
            Value::from(3),
        ],
        // Column J:
        vec![
            Value::Null,
            Value::from(u64::MAX),
            Value::from(2),
            Value::from(1),
            Value::from(3),
        ],
        // Column K:
        vec![
            Value::Null,
            Value::from(u32::MAX),
            Value::from(2),
            Value::from(1),
            Value::from(3),
        ],
    ];

    let columns = Column::min_columns_from_column_values(column_values.into_iter()).unwrap();
    assert_eq!(
        columns,
        [
            // Column A:
            Column {
                name: "".to_string(),
                sql_type: ValueType::BigReal("".to_string()),
                not_null: true,
                unique: true,
            },
            // Column B:
            Column {
                name: "".to_string(),
                sql_type: ValueType::BigReal("".to_string()),
                not_null: true,
                unique: true,
            },
            // Column C:
            Column {
                name: "".to_string(),
                sql_type: ValueType::BigReal("".to_string()),
                not_null: true,
                unique: true,
            },
            // Column D:
            Column {
                name: "".to_string(),
                sql_type: ValueType::Text("".to_string()),
                not_null: true,
                unique: true,
            },
            // Column E:
            Column {
                name: "".to_string(),
                sql_type: ValueType::Boolean("".to_string()),
                not_null: true,
                unique: false,
            },
            // Column F:
            Column {
                name: "".to_string(),
                sql_type: ValueType::Real("".to_string()),
                not_null: false,
                unique: false,
            },
            // Column G:
            Column {
                name: "".to_string(),
                sql_type: ValueType::Real("".to_string()),
                not_null: false,
                unique: false,
            },
            // Column H:
            Column {
                name: "".to_string(),
                sql_type: ValueType::Integer("".to_string()),
                not_null: false,
                unique: false,
            },
            // Column I:
            Column {
                name: "".to_string(),
                sql_type: ValueType::SmallInteger("".to_string()),
                not_null: false,
                unique: true,
            },
            // Column J:
            Column {
                name: "".to_string(),
                sql_type: ValueType::Real("".to_string()),
                not_null: false,
                unique: true,
            },
            // Column K:
            Column {
                name: "".to_string(),
                sql_type: ValueType::BigInteger("".to_string()),
                not_null: false,
                unique: true,
            },
        ]
    );

    let db_rows = vec![
        row! { "foo" => 1, "bar" => 2.0, "jar" => "alphanum", "har" => true },
        row! { "foo" => f32::MAX, "bar" => 2, "jar" => "alphanum", "har" => true },
        row! { "foo" => 3, "bar" => 2.0, "jar" => "alphanum", "har" => false },
        row! { "foo" => i64::MAX, "bar" => 2.0, "jar" => "alphanum", "har" => Value::Null },
    ];

    let column_map = Column::min_row_from_db_rows(db_rows.into_iter()).unwrap();
    assert_eq!(
        column_map,
        indexmap! {
            "foo".to_string() => Column {
                name: "foo".to_string(),
                sql_type: ValueType::Real("".to_string()),
                not_null: true,
                unique: true,
            },
            "bar".to_string() => Column {
                name: "bar".to_string(),
                sql_type: ValueType::SmallInteger("".to_string()),
                not_null: true,
                unique: false,
            },
            "jar".to_string() => Column {
                name: "jar".to_string(),
                sql_type: ValueType::Text("".to_string()),
                not_null: true,
                unique: false,
            },
            "har".to_string() => Column {
                name: "har".to_string(),
                sql_type: ValueType::Boolean("".to_string()),
                not_null: false,
                unique: false,
            }
        }
    );

    let anonymous_rows = vec![
        // Row 0
        vec![
            Value::from(1),
            Value::from(2.0),
            Value::from("a"),
            Value::from(true),
        ],
        // Row 1, etc.
        vec![
            Value::from(2),
            Value::from(2),
            Value::from("a"),
            Value::from(true),
        ],
        vec![
            Value::from(3),
            Value::from(2.0),
            Value::from("a"),
            Value::from(false),
        ],
        vec![
            Value::from(i64::MAX),
            Value::from(2.0),
            Value::from("a"),
            Value::Null,
        ],
    ];

    let columns = Column::min_columns_from_anonymous_rows(anonymous_rows.into_iter()).unwrap();
    assert_eq!(
        columns,
        vec![
            Column {
                name: "".to_string(),
                sql_type: ValueType::BigInteger("".to_string()),
                not_null: true,
                unique: true,
            },
            Column {
                name: "".to_string(),
                sql_type: ValueType::SmallInteger("".to_string()),
                not_null: true,
                unique: false,
            },
            Column {
                name: "".to_string(),
                sql_type: ValueType::Text("".to_string()),
                not_null: true,
                unique: false,
            },
            Column {
                name: "".to_string(),
                sql_type: ValueType::Boolean("".to_string()),
                not_null: false,
                unique: false,
            }
        ]
    );
}

#[test]
fn test_coerce() {
    let input_row_1 = row! {
        "foo" => Value::SmallInteger(1),
        "bar" => Value::SmallInteger(2),
        "jar" => Value::Text("3".to_string()),
        "har" => Value::Text("t".to_string())
    };
    let input_row_2 = row! {
        "foo" => Value::BigInteger(i64::MAX),
        "bar" => Value::Text("2".to_string()),
        "jar" => Value::SmallInteger(9),
        "har" => Value::Text("0".to_string())
    };
    let column_map = indexmap! {
        "foo".to_string() => Column {
            name: "foo".to_string(),
            sql_type: ValueType::Real("".to_string()),
            not_null: true,
            unique: true,
        },
        "bar".to_string() => Column {
            name: "bar".to_string(),
            sql_type: ValueType::SmallInteger("".to_string()),
            not_null: true,
            unique: true,
        },
        "jar".to_string() => Column {
            name: "jar".to_string(),
            sql_type: ValueType::BigInteger("".to_string()),
            not_null: true,
            unique: true,
        },
        "har".to_string() => Column {
            name: "har".to_string(),
            sql_type: ValueType::Boolean("".to_string()),
            not_null: true,
            unique: true,
        }
    };
    let expected_row_1 = row! {
        "foo" => Value::Real(1.0),
        "bar" => Value::SmallInteger(2),
        "jar" => Value::BigInteger(3),
        "har" => Value::Boolean(true),
    };
    let expected_row_2 = row! {
        "foo" => Value::Real(9.223372e18),
        "bar" => Value::SmallInteger(2),
        "jar" => Value::BigInteger(9),
        "har" => Value::Boolean(false),
    };

    let coerced_row = input_row_1.coerce(&column_map).unwrap();
    assert_eq!(coerced_row, expected_row_1);

    let mut coerced_rows = Rows::coerce([input_row_1, input_row_2].into_iter(), &column_map);
    assert_eq!(coerced_rows.next().unwrap().unwrap(), expected_row_1);
    assert_eq!(coerced_rows.next().unwrap().unwrap(), expected_row_2);
}

#[test]
fn test_from_str() {
    let foo = ValueType::minimum().min_type("True").unwrap();
    assert_eq!(foo, ValueType::Boolean("".to_string()));

    let foo = ValueType::minimum().min_type("2").unwrap();
    assert_eq!(foo, ValueType::SmallInteger("".to_string()));

    let foo = ValueType::minimum().min_type("2.0").unwrap();
    assert_eq!(foo, ValueType::Real("".to_string()));
}

#[test]
fn test_json() {
    // Test is_json(), as_json() methods:
    let db_val = Value::Json(json!([]));
    assert_eq!(db_val.is_json(), true);
    assert_eq!(db_val.as_json(), Some(json!([])));

    let db_val = Value::Text(json!([]).to_string());
    assert_eq!(db_val.is_json(), false);
    assert_eq!(db_val.as_json(), None);

    // Test into() method:
    let db_val = Value::Json(json!([]));
    let json_val: JsonValue = db_val.into();
    assert_eq!(json_val, json!([]));

    let db_val = Value::Text(json!([]).to_string());
    let json_val: JsonValue = db_val.into();
    assert_eq!(json_val, JsonValue::String("[]".into()));
}

#[test]
fn test_hashing() {
    let mut test_map = HashMap::new();
    for (i, value) in [
        Value::Null,
        Value::Text("NULL".to_string()),
        Value::Boolean(true),
        Value::SmallInteger(1),
        Value::BigInteger(1),
        Value::Real(0.0f32),
        Value::Real(0.456f32),
        Value::BigReal(0.123f64),
        Value::BigReal(0.0f64),
        Value::Numeric(dec!(1)),
        Value::Json(json!({"foo":1})),
        Value::Other("bpchar".to_string(), vec![97], Some("a".to_string())),
    ]
    .iter()
    .enumerate()
    {
        test_map.insert(value.clone(), i);
        assert_eq!(*test_map.get(&value).unwrap(), i);
    }
}

#[test]
fn test_table_names() {
    // Valid table names:
    assert_eq!(
        validate_table_name(r#"table"#).expect("Expected table name to be valid"),
        "table"
    );
    assert_eq!(
        validate_table_name(r#"my_table"#).expect("Expected table name to be valid"),
        "my_table"
    );
    assert_eq!(
        validate_table_name(r#"my_2nd_table"#).expect("Expected table name to be valid"),
        "my_2nd_table"
    );
    assert_eq!(
        validate_table_name(r#"my_table_2"#).expect("Expected table name to be valid"),
        "my_table_2"
    );
    assert_eq!(
        validate_table_name(r#"my_table2"#).expect("Expected table name to be valid"),
        "my_table2"
    );
    assert_eq!(
        validate_table_name(r#"My_Table_2"#).expect("Expected table name to be valid"),
        "My_Table_2"
    );

    // Valid table name surrounded by quotes:
    assert_eq!(
        validate_table_name(r#""table""#).expect("Expected table name to be valid"),
        "table"
    );

    // Invalid first character:
    if let Ok(_) = validate_table_name(r#"1table"#) {
        panic!("Expected an error");
    };
    if let Ok(_) = validate_table_name(r#""1table""#) {
        panic!("Expected an error");
    }

    // Beginning or trailing double-quote is missing:
    if let Ok(_) = validate_table_name(r#"table""#) {
        panic!("Expected an error");
    }
    if let Ok(_) = validate_table_name(r#""table"#) {
        panic!("Expected an error");
    }

    // Table name with spaces:
    if let Ok(_) = validate_table_name(r#"my table"#) {
        panic!("Expected an error");
    }
}

#[test]
fn test_sql_parsing() {
    let tables_read = get_accessed_tables(&format!(
        r#"SELECT t1.foo
               FROM alpha t1, beta t2
               WHERE t1.foo = t2.foo"#
    ))
    .unwrap();
    let tables_read: Vec<_> = tables_read.into_iter().collect();
    assert_eq!(tables_read, ["alpha", "beta"]);

    let tables_read = get_accessed_tables(&format!(
        r#"SELECT t1.foo
               FROM alpha t1
               INNER JOIN beta t2 ON (t1.foo = t2.foo)"#
    ))
    .unwrap();
    let tables_read: Vec<_> = tables_read.into_iter().collect();
    assert_eq!(tables_read, ["alpha", "beta"]);

    let tables_read = get_accessed_tables(&format!(
        r#"SELECT t1.foo
               FROM alpha t1
               INNER JOIN beta t2 ON t1.foo = t2.foo
               WHERE t2.foo in (
                 SELECT t3.foo
                 FROM gamma t3
               )
               AND NOT t1.foo"#
    ))
    .unwrap();
    let tables_read: Vec<_> = tables_read.into_iter().collect();
    assert_eq!(tables_read, ["alpha", "beta", "gamma"]);

    let tables_read = get_accessed_tables(&format!(
        r#"SELECT t1.foo
               FROM alpha t1
               INNER JOIN beta t2 ON (
                 t1.foo = t2.foo AND
                 t2.foo in (
                   SELECT t3.foo
                   FROM gamma t3
                 )
               )
               WHERE NOT t1.foo"#
    ))
    .unwrap();
    let tables_read: Vec<_> = tables_read.into_iter().collect();
    assert_eq!(tables_read, ["alpha", "beta", "gamma"]);

    let view_sql = r#"CREATE VIEW greek_letter_foo AS
                          SELECT alpha.foo
                          FROM alpha, beta"#;
    let view_tables = get_view_tables(&view_sql).unwrap();
    assert_eq!(view_tables, ["alpha", "beta"]);

    let tables_read = get_accessed_tables(&format!(
        r#"SELECT t1.foo
                 FROM alpha t1, beta t2
                 WHERE t1.foo = t2.foo
               UNION ALL
               SELECT t3.foo
                 FROM gamma t3"#
    ))
    .unwrap();
    let tables_read: Vec<_> = tables_read.into_iter().collect();
    assert_eq!(tables_read, ["alpha", "beta", "gamma"]);

    let tables_read = get_accessed_tables(&format!(
        r#"WITH goo as (
                 SELECT alpha.foo FROM alpha
                 LEFT JOIN gamma ON gamma.foo = alpha.foo
               ), hoo as (
                 SELECT foo FROM beta
               ), ioo as (
                 SELECT foo FROM gamma
               )
               SELECT t1.foo
               FROM goo t1, hoo t2
               WHERE t1.foo = t2.foo
                 AND t2.foo in (
                   SELECT t3.foo
                     FROM delta t3
                 )
               UNION ALL
               SELECT * from ioo"#
    ))
    .unwrap();
    let tables_read: Vec<_> = tables_read.into_iter().collect();
    assert_eq!(tables_read, ["alpha", "beta", "delta", "gamma"]);

    let view_sql = r#"CREATE VIEW greek_letter_foo AS
                          SELECT alpha.foo
                          FROM alpha, beta
                          WHERE alpha.foo = beta.foo
                          UNION ALL
                          SELECT gamma.foo
                          FROM gamma"#;
    let view_tables = get_view_tables(&view_sql).unwrap();
    assert_eq!(view_tables, ["alpha", "beta", "gamma"]);

    let (edited_tables, dropped_tables) =
        get_affected_tables(&format!(r#"INSERT INTO "alpha" VALUES ($1, $2, $3)"#)).unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["alpha"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) = get_affected_tables(
        r#"WITH bar AS (SELECT * FROM alpha),
                    mar AS (SELECT * FROM beta)
                 INSERT INTO gamma
                 SELECT alpha.*
                 FROM alpha, beta
                 WHERE alpha.value = beta.value"#,
    )
    .unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["gamma"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) =
        get_affected_tables(&format!(r#"UPDATE "delta" set bar = $1 WHERE bar = $2"#)).unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["delta"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) = get_affected_tables(&format!(
        r#"WITH bar AS (SELECT * FROM test),
                    mar AS (SELECT * FROM test)
                 UPDATE delta
                 SET value = bar.value
                 FROM bar, mar
                 WHERE bar.value = $1 AND bar.value = mar.value"#,
    ))
    .unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["delta"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) =
        get_affected_tables(&format!(r#"DELETE FROM "epsilon" WHERE bar >= $1"#)).unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["epsilon"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) = get_affected_tables(
        r#"WITH bar AS (SELECT * FROM test),
                    mar AS (SELECT * FROM test)
                 DELETE FROM lambda WHERE value IN (SELECT value FROM bar)"#,
    )
    .unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["lambda"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) = get_affected_tables(r#"DROP TABLE "rho""#).unwrap();
    let dropped_tables: Vec<_> = dropped_tables.into_iter().collect();
    assert_eq!(dropped_tables, ["rho"]);
    assert_eq!(edited_tables, [].into());

    let (edited_tables, dropped_tables) =
        get_affected_tables(r#"DROP TABLE IF EXISTS "phi" CASCADE"#).unwrap();
    let dropped_tables: Vec<_> = dropped_tables.into_iter().collect();
    assert_eq!(dropped_tables, ["phi"]);
    assert_eq!(edited_tables, [].into());

    let (edited_tables, dropped_tables) =
        get_affected_tables("TRUNCATE TABLE mu, nu CASCADE").unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["mu", "nu"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) =
        get_affected_tables("ALTER TABLE phi ADD COLUMN varphi INT").unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["phi"]);
    assert_eq!(dropped_tables, [].into());

    let (edited_tables, dropped_tables) = get_affected_tables("DROP VIEW theta").unwrap();
    let dropped_tables: Vec<_> = dropped_tables.into_iter().collect();
    assert_eq!(edited_tables, [].into());
    assert_eq!(dropped_tables, ["theta"]);

    let (edited_tables, dropped_tables) = get_affected_tables(
        r#"UPDATE epsilon
                 SET alpha = new_beta
                 FROM (
                   SELECT 9 AS new_alpha, 3 AS new_beta, 2 AS new_gamma, 1 AS new_delta
                   UNION ALL
                   SELECT 4 AS new_alpha, 3 as new_beta, 2 AS new_gamma, 1 AS new_delta
                 ) foo_alias
                 WHERE alpha = new_alpha"#,
    )
    .unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    assert_eq!(edited_tables, ["epsilon"]);
    assert_eq!(dropped_tables, [].into());

    // Multiple statements, no parameters:

    let sql = r#"BEGIN TRANSACTION;

                     INSERT INTO "alpha" VALUES (1, 2, 3), (4, 5, 6);

                     INSERT INTO gamma
                     SELECT alpha.*
                     FROM alpha, beta
                     WHERE alpha.value = beta.value;

                     WITH t AS (
                       SELECT * from delta_base ORDER BY quality LIMIT 1
                     )
                     UPDATE delta SET price = t.price * 1.05;

                     WITH t AS (
                       SELECT * FROM phi_base
                       WHERE
                         "date" >= '2010-10-01' AND
                         "date" < '2010-11-01'
                     )
                     INSERT INTO phi
                     SELECT * FROM t;

                     DELETE FROM "psi" WHERE bar >= 10;

                     WITH RECURSIVE included_lambda(sub_lambda, lambda) AS (
                         SELECT sub_lambda, lambda FROM lambda WHERE lambda = 'our_product'
                       UNION ALL
                         SELECT p.sub_lambda, p.lambda
                         FROM included_lambda pr, lambda p
                         WHERE p.lambda = pr.sub_lambda
                     )
                     DELETE FROM lambda
                       WHERE lambda IN (SELECT lambda FROM included_lambda);

                     DROP TABLE "rho";

                     DROP TABLE "sigma" CASCADE;

                     COMMIT"#;

    let (edited_tables, dropped_tables) = get_affected_tables(&sql).unwrap();
    let edited_tables: Vec<_> = edited_tables.into_iter().collect();
    let dropped_tables: Vec<_> = dropped_tables.into_iter().collect();
    assert_eq!(
        edited_tables,
        ["alpha", "delta", "gamma", "lambda", "phi", "psi",]
    );
    assert_eq!(dropped_tables, ["rho", "sigma",]);
}

// AnyPool tests:

#[tokio::test]
async fn test_primary_keys() {
    #[cfg(feature = "rusqlite")]
    primary_keys(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    primary_keys("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    primary_keys(":memory:").await;
    #[cfg(feature = "duckdb")]
    primary_keys(":memory:").await;
}

async fn primary_keys(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_primary_keys1{cascade};\
         DROP TABLE IF EXISTS test_primary_keys2{cascade};\
         CREATE TABLE test_primary_keys1 (\
             foo TEXT PRIMARY KEY\
         );\
         CREATE TABLE test_primary_keys2 (\
             foo TEXT,\
             bar TEXT,\
             car TEXT,
             PRIMARY KEY (foo, bar)\
         )",
    ))
    .await
    .unwrap();

    assert_eq!(
        pool.primary_keys("test_primary_keys1").await.unwrap(),
        ["foo"]
    );
    assert_eq!(
        pool.primary_keys("test_primary_keys2").await.unwrap(),
        ["foo", "bar"]
    );

    // Clean up:
    pool.drop_table("test_primary_keys1").await.unwrap();
    pool.drop_table("test_primary_keys2").await.unwrap();
}

#[tokio::test]
async fn test_text_column_query() {
    #[cfg(feature = "rusqlite")]
    text_column_query(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    text_column_query("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    text_column_query(":memory:").await;
    #[cfg(feature = "duckdb")]
    text_column_query(":memory:").await;
}

async fn text_column_query(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let pp = syntax.param_prefix();

    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_table_text{cascade};\
         CREATE TABLE test_table_text ( value TEXT )",
        cascade = match syntax.name() {
            "postgres" | "duckdb_syntax" => " CASCADE",
            "sqlite" => "",
            _ => panic!("Invalid syntax '{}'", syntax.name()),
        }
    ))
    .await
    .unwrap();

    pool.execute(
        &format!("INSERT INTO test_table_text VALUES ({pp}1)"),
        ["foo"],
    )
    .await
    .unwrap();

    let select_sql = format!("SELECT value FROM test_table_text WHERE value = {pp}1");
    let value: String = pool
        .query(&select_sql, &["foo"])
        .await
        .unwrap()
        .try_into_value::<String>()
        .unwrap();
    assert_eq!("foo", value);

    let string: String = pool
        .query(&select_sql, &["foo"])
        .await
        .unwrap()
        .try_into_value::<String>()
        .unwrap();
    assert_eq!("foo", string);

    let strings = pool
        .query(&select_sql, &["foo"])
        .await
        .unwrap()
        .to_strings()
        .unwrap();
    assert_eq!(vec!["foo".to_owned()], strings);

    let string_row: StringRow = pool
        .query(&select_sql, &["foo"])
        .await
        .unwrap()
        .row()
        .unwrap()
        .into();
    assert_eq!(
        StringRow::from([("value".to_owned(), "foo".to_owned())]),
        string_row
    );

    let string_rows: Vec<StringRow> = pool.query(&select_sql, &["foo"]).await.unwrap().into();
    assert_eq!(
        vec![StringRow::from([("value".to_owned(), "foo".to_owned())])],
        string_rows
    );

    let rows = pool.query(&select_sql, &["foo"]).await.unwrap();
    let row = rows.row().unwrap();
    assert_eq!(row, row! {"value" => "foo",});

    let rows = pool.query(&select_sql, &["foo"]).await.unwrap();
    assert_eq!(rows.rows, [row! {"value" => "foo",}]);

    // Clean up:
    pool.drop_table("test_table_text").await.unwrap();
}

#[tokio::test]
async fn test_integer_column_query() {
    #[cfg(feature = "rusqlite")]
    integer_column_query(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    integer_column_query("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    integer_column_query(":memory:").await;
    #[cfg(feature = "duckdb")]
    integer_column_query(":memory:").await;
}

async fn integer_column_query(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let pp = syntax.param_prefix();

    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_table_int{cascade};\
         CREATE TABLE test_table_int ( value_2 INT2, value_4 INT4, value_8 INT8 )",
        cascade = match syntax.name() {
            "postgres" | "duckdb_syntax" => " CASCADE",
            "sqlite" => "",
            _ => panic!("Invalid syntax '{}'", syntax.name()),
        }
    ))
    .await
    .unwrap();

    pool.execute(
        &format!("INSERT INTO test_table_int VALUES ({pp}1, {pp}2, {pp}3)"),
        &values![1_i16, 1_i32, 1_i64],
    )
    .await
    .unwrap();

    for column in ["value_2", "value_4", "value_8"] {
        let params = match column {
            "value_2" => values![1_i16],
            "value_4" => values![1_i32],
            "value_8" => values![1_i64],
            _ => unreachable!(),
        };
        let select_sql = format!("SELECT {column} FROM test_table_int WHERE {column} = {pp}1");
        let rows = pool.query(&select_sql, &params.clone()).await.unwrap();
        let value: i64 = rows.try_into_value::<i64>().unwrap();
        assert_eq!(1, value);

        let rows = pool.query(&select_sql, &params.clone()).await.unwrap();
        let unsigned: u64 = rows.try_into_value::<u64>().unwrap();
        assert_eq!(1, unsigned);

        let rows = pool.query(&select_sql, &params.clone()).await.unwrap();
        let signed: i64 = rows.try_into_value::<i64>().unwrap();
        assert_eq!(1, signed);

        let string: String = pool
            .query(&select_sql, &params.clone())
            .await
            .unwrap()
            .try_into_value::<String>()
            .unwrap();
        assert_eq!("1", string);

        let strings = pool
            .query(&select_sql, &params.clone())
            .await
            .unwrap()
            .to_strings()
            .unwrap();
        assert_eq!(vec!["1".to_owned()], strings);
    }

    // Clean up:
    pool.drop_table("test_table_int").await.unwrap();
}

#[tokio::test]
async fn test_float_column_query() {
    #[cfg(feature = "rusqlite")]
    float_column_query(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    float_column_query("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    float_column_query(":memory:").await;
    #[cfg(feature = "duckdb")]
    float_column_query(":memory:").await;
}

async fn float_column_query(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let pp = syntax.param_prefix().to_string();

    // FLOAT8
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_table_float{cascade};\
         CREATE TABLE test_table_float ( value FLOAT8 )",
        cascade = match syntax.name() {
            "postgres" | "duckdb_syntax" => " CASCADE",
            "sqlite" => "",
            _ => panic!("Invalid syntax '{}'", syntax.name()),
        }
    ))
    .await
    .unwrap();

    pool.execute(
        &format!("INSERT INTO test_table_float VALUES ({pp}1)"),
        &[1.05_f64],
    )
    .await
    .unwrap();

    let select_sql = format!("SELECT value FROM test_table_float WHERE value > {pp}1");
    let rows = pool.query(&select_sql, &[1.0_f64]).await.unwrap();
    let float = rows.try_into_value::<f64>().unwrap();
    assert_eq!("1.05", format!("{float:.2}"));

    let rows = pool.query(&select_sql, &[1.0_f64]).await.unwrap();
    let float = rows.try_into_value::<f64>().unwrap();
    assert_eq!(1.05, float);

    let string: String = pool
        .query(&select_sql, &[1.0_f64])
        .await
        .unwrap()
        .try_into_value::<String>()
        .unwrap();
    assert_eq!("1.05", string);

    let strings = pool
        .query(&select_sql, &[1.0_f64])
        .await
        .unwrap()
        .to_strings()
        .unwrap();
    assert_eq!(vec!["1.05".to_owned()], strings);

    let rows = pool.query(&select_sql, &[1.0_f64]).await.unwrap();
    let row = rows.row().unwrap();
    assert_eq!(row, row! {"value" => 1.05,});

    let rows = pool.query(&select_sql, &[1.0_f64]).await.unwrap();
    assert_eq!(rows.rows, [row! {"value" => 1.05,}]);

    // FLOAT4
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_table_float{cascade};\
         CREATE TABLE test_table_float ( value FLOAT4 )",
        cascade = match syntax.name() {
            "postgres" | "duckdb_syntax" => " CASCADE",
            "sqlite" => "",
            _ => panic!("Invalid syntax '{}'", syntax.name()),
        }
    ))
    .await
    .unwrap();

    pool.execute(
        &format!("INSERT INTO test_table_float VALUES ({pp}1)"),
        &[1.05_f32],
    )
    .await
    .unwrap();

    let select_sql = format!("SELECT value FROM test_table_float WHERE value > {pp}1");
    let rows = pool.query(&select_sql, &[1.0_f32]).await.unwrap();
    let float = rows.try_into_value::<f32>().unwrap();
    assert_eq!("1.05", format!("{float:.2}"));

    // Clean up:
    pool.drop_table("test_table_float").await.unwrap();
}

#[tokio::test]
async fn test_mixed_column_query() {
    #[cfg(feature = "rusqlite")]
    mixed_column_query(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    mixed_column_query("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    mixed_column_query(":memory:").await;
    #[cfg(feature = "duckdb")]
    mixed_column_query(":memory:").await;
}

async fn mixed_column_query(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let pp = syntax.param_prefix().to_string();

    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_table_mixed{cascade};\
         CREATE TABLE test_table_mixed (\
         text_value TEXT,\
         alt_text_value TEXT,\
         float_value FLOAT8,\
         alt_float_value FLOAT8,\
         int_value INT8,\
         alt_int_value INT8,\
         bool_value BOOL,\
         alt_bool_value BOOL,\
         numeric_value NUMERIC,\
         alt_numeric_value NUMERIC\
         )",
        cascade = match syntax.name() {
            "postgres" | "duckdb_syntax" => " CASCADE",
            "sqlite" => "",
            _ => panic!("Invalid syntax '{}'", syntax.name()),
        }
    ))
    .await
    .unwrap();

    pool.execute(
        &format!(
            r#"INSERT INTO test_table_mixed
                   (
                     text_value,
                     alt_text_value,
                     float_value,
                     alt_float_value,
                     int_value,
                     alt_int_value,
                     bool_value,
                     alt_bool_value,
                     numeric_value,
                     alt_numeric_value
                   )
                   VALUES ({pp}1, {pp}2, {pp}3, {pp}4, {pp}5, {pp}6, {pp}7, {pp}8, {pp}9, {pp}10)"#,
        ),
        &values!["foo", (), 1.05_f64, (), 1_i64, (), true, (), dec!(1), ()],
    )
    .await
    .unwrap();

    let select_sql = format!("SELECT text_value FROM test_table_mixed WHERE text_value = {pp}1");
    let value: String = pool
        .query(&select_sql, &["foo"])
        .await
        .unwrap()
        .try_into_value::<String>()
        .unwrap();
    assert_eq!("foo", value);

    let select_sql = format!(
        r#"SELECT
                 text_value,
                 alt_text_value,
                 float_value,
                 alt_float_value,
                 int_value,
                 alt_int_value,
                 bool_value,
                 alt_bool_value,
                 numeric_value,
                 alt_numeric_value
               FROM test_table_mixed
               WHERE text_value = {pp}1
                 AND alt_text_value IS NOT DISTINCT FROM {pp}2
                 AND float_value > {pp}3
                 AND int_value > {pp}4
                 AND bool_value = {pp}5
                 AND numeric_value > {pp}6"#
    );
    let params = values!["foo", Value::Null, 1.0_f64, 0_i64, true, dec!(0.999)];

    let rows = pool.query(&select_sql, &params.clone()).await.unwrap();
    let row = rows.row().unwrap();
    assert_eq!(
        row,
        row! {
            "text_value" => "foo",
            "alt_text_value" => Value::Null,
            "float_value" => 1.05,
            "alt_float_value" => Value::Null,
            "int_value" => 1_i64,
            "alt_int_value" => Value::Null,
            "bool_value" => match syntax.name() {
                "sqlite" => Value::from(1_i64),
                "postgres" | "duckdb_syntax" => Value::from(true),
                _ => panic!("Invalid syntax '{}'", syntax.name()),
            },
            "alt_bool_value" => Value::Null,
            "numeric_value" => 1_i64,
            "alt_numeric_value" => Value::Null,
        }
    );

    let rows = pool.query(&select_sql, &params.clone()).await.unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "text_value" => "foo",
            "alt_text_value" => Value::Null,
            "float_value" => 1.05,
            "alt_float_value" => Value::Null,
            "int_value" => 1_i64,
            "alt_int_value" => Value::Null,
            "bool_value" => match syntax.name() {
                "sqlite" => Value::from(1_i64),
                "postgres" | "duckdb_syntax" => Value::from(true),
                _ => panic!("Invalid syntax '{}'", syntax.name()),
            },
            "alt_bool_value" => Value::Null,
            "numeric_value" => 1_i64,
            "alt_numeric_value" => Value::Null,
        }]
    );

    // Clean up:
    pool.drop_table("test_table_mixed").await.unwrap();
}

#[tokio::test]
async fn test_input_params() {
    #[cfg(feature = "rusqlite")]
    input_params(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    input_params("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    input_params(":memory:").await;
    #[cfg(feature = "duckdb")]
    input_params(":memory:").await;
}

async fn input_params(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let pp = syntax.param_prefix().to_string();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute(
        &format!("DROP TABLE IF EXISTS test_any_table_input_params{cascade}"),
        (),
    )
    .await
    .unwrap();
    pool.execute(
        "CREATE TABLE test_any_table_input_params (\
         bar TEXT,\
         car INT2,\
         dar INT4,\
         far INT8,\
         gar FLOAT4,\
         har FLOAT8,\
         jar NUMERIC,\
         kar BOOL
             )",
        (),
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (bar) VALUES ({pp}1)"),
        &["one"],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (far) VALUES ({pp}1)"),
        &[1_i64],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (bar) VALUES ({pp}1)"),
        &["two"],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (far) VALUES ({pp}1)"),
        &[2_i64],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (bar) VALUES ({pp}1)"),
        &vec!["three"],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (far) VALUES ({pp}1)"),
        &vec![3_i64],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (gar) VALUES ({pp}1)"),
        &vec![3_f32],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (har) VALUES ({pp}1)"),
        &vec![3_f64],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (jar) VALUES ({pp}1)"),
        &vec![dec!(3)],
    )
    .await
    .unwrap();
    pool.execute(
        &format!("INSERT INTO test_any_table_input_params (kar) VALUES ({pp}1)"),
        &vec![true],
    )
    .await
    .unwrap();
    pool.execute(
        &format!(
            "INSERT INTO test_any_table_input_params \
             (bar, car, dar, far, gar, har, jar, kar) \
             VALUES ({pp}1, {pp}2, {pp}3, {pp}4, {pp}5 ,{pp}6, {pp}7, {pp}8)"
        ),
        &values![
            "four",
            123_i16,
            123_i32,
            123_i64,
            123_f32,
            123_f64,
            dec!(123),
            true,
        ],
    )
    .await
    .unwrap();

    // Clean up:
    pool.drop_table("test_any_table_input_params")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_drop_with_cascade() {
    #[cfg(feature = "rusqlite")]
    drop_with_cascade(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    drop_with_cascade("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    drop_with_cascade(":memory:").await;
    #[cfg(feature = "duckdb")]
    drop_with_cascade(":memory:").await;
}

async fn drop_with_cascade(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "duckdb_syntax" => {
            println!(
                "Warning: drop_with_cascade() not supported for {}",
                syntax.name()
            );
            return;
        }
        "postgres" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    let table1 = "test_drop1";
    let table2 = "test_drop2";
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS {table1}{cascade};\
         DROP TABLE IF EXISTS {table2}{cascade};\
         CREATE TABLE {table1} (\
             foo TEXT PRIMARY KEY\
         );\
         CREATE TABLE {table2} (\
             foo TEXT REFERENCES {table1}(foo)\
         );",
    ))
    .await
    .unwrap();

    let columns = pool.columns(table1).await.unwrap();
    #[cfg(not(feature = "duckdb"))]
    assert_eq!(
        columns,
        IndexMap::from([("foo".to_owned(), "text".to_owned())])
    );
    #[cfg(feature = "duckdb")]
    assert_eq!(
        columns,
        IndexMap::from([("foo".to_owned(), "varchar".to_owned())])
    );

    pool.drop_table(table1).await.unwrap();

    match pool.columns(table1).await {
        Ok(columns) => panic!("No columns expected for '{table1}' but got {columns:?}"),
        Err(_) => (),
    };

    // Clean up.
    pool.drop_table(table2).await.unwrap();
}

#[tokio::test]
async fn test_insert() {
    #[cfg(feature = "rusqlite")]
    insert(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    insert("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    insert(":memory:").await;
    #[cfg(feature = "duckdb")]
    insert(":memory:").await;
}

async fn insert(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_insert{cascade};\
         CREATE TABLE test_insert (\
         text_value TEXT,\
         alt_text_value TEXT,\
         float_value FLOAT8,\
         int_value INT8,\
         bool_value BOOL\
         )"
    ))
    .await
    .unwrap();

    // Insert rows:
    pool.insert(
        "test_insert",
        &["text_value", "int_value", "bool_value"],
        &[
            row! {"text_value" => "TEXT",},
            row! {
                "int_value" => 1_i64,
                "bool_value" => match syntax.name() {
                    "sqlite" => Value::from(1_i64),
                    "postgres" | "duckdb_syntax" => Value::from(true),
                    _ => panic!("Invalid syntax '{}'", syntax.name()),
                },
            },
        ],
    )
    .await
    .unwrap();

    // Validate the inserted data:
    let rows = pool
        .query(r#"SELECT * FROM test_insert"#, ())
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [
            row! {
                "text_value" => "TEXT",
                "alt_text_value" => Value::Null,
                "float_value" => Value::Null,
                "int_value" => Value::Null,
                "bool_value" => Value::Null,
            },
            row! {
                "text_value" => Value::Null,
                "alt_text_value" => Value::Null,
                "float_value" => Value::Null,
                "int_value" => 1_i64,
                "bool_value" => match syntax.name() {
                    "sqlite" => Value::from(1_i64),
                    "postgres" | "duckdb_syntax" => Value::from(true),
                    _ => panic!("Invalid syntax '{}'", syntax.name()),
                },
            }
        ]
    );

    // Clean up.
    pool.drop_table("test_insert").await.unwrap();
}

#[tokio::test]
async fn test_insert_returning() {
    #[cfg(feature = "rusqlite")]
    insert_returning(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    insert_returning("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    insert_returning(":memory:").await;
    #[cfg(feature = "duckdb")]
    insert_returning(":memory:").await;
}

async fn insert_returning(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_insert_returning{cascade};\
         CREATE TABLE test_insert_returning (\
         text_value TEXT,\
         alt_text_value TEXT,\
         float_value FLOAT8,\
         int_value INT8,\
         bool_value BOOL\
         )",
    ))
    .await
    .unwrap();

    // Without specific returning columns:
    let rows = pool
        .insert_returning(
            "test_insert_returning",
            &["text_value", "int_value", "bool_value"],
            &[
                row! {"text_value" => "TEXT",},
                row! {
                    "int_value" => 1_i64,
                    "bool_value" => true,
                },
            ],
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [
            row! {
                "text_value" => "TEXT",
                "alt_text_value" => Value::Null,
                "float_value" => Value::Null,
                "int_value" => Value::Null,
                "bool_value" => Value::Null,
            },
            row! {
                "text_value" => Value::Null,
                "alt_text_value" => Value::Null,
                "float_value" => Value::Null,
                "int_value" => 1_i64,
                "bool_value" => match syntax.name() {
                    "sqlite" => Value::from(1_i64),
                    "postgres" | "duckdb_syntax" => Value::from(true),
                    _ => panic!("Invalid syntax '{}'", syntax.name()),
                },
            }
        ]
    );

    // With specific returning columns:
    let rows = pool
        .insert_returning(
            "test_insert_returning",
            &["text_value", "int_value", "bool_value"],
            &[
                row! {
                    "text_value" => "TEXT",
                },
                row! {
                    "int_value" => 1_i64,
                    "bool_value" => true,
                },
            ],
            &["int_value", "float_value"],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [
            row! {
                "float_value" => Value::Null,
                "int_value" => Value::Null,
            },
            row! {
                "float_value" => Value::Null,
                "int_value" => 1_i64,
            }
        ]
    );

    // Clean up.
    pool.drop_table("test_insert_returning").await.unwrap();
}

#[tokio::test]
async fn test_update() {
    #[cfg(feature = "rusqlite")]
    update(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    update("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    update(":memory:").await;
    #[cfg(feature = "duckdb")]
    update(":memory:").await;
}

async fn update(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_update{cascade};\
         CREATE TABLE test_update (\
         foo BIGINT PRIMARY KEY,\
         bar BIGINT,\
         car BIGINT,\
         dar BIGINT,\
         ear BIGINT\
         )",
    ))
    .await
    .unwrap();

    pool.insert(
        "test_update",
        &["foo"],
        &[
            row! {"foo" => 1_i64,},
            row! {"foo" => 2_i64,},
            row! {"foo" => 3_i64,},
        ],
    )
    .await
    .unwrap();

    pool.update(
        "test_update",
        &["foo", "bar", "car", "dar", "ear"],
        &[
            row! {
                "foo" => 1_i64,
                "bar" => 10_i64,
                "car" => 11_i64,
                "dar" => 12_i64,
                "ear" => 13_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 14_i64,
                "car" => 15_i64,
                "dar" => 16_i64,
                "ear" => 17_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 18_i64,
                "car" => 19_i64,
                "dar" => 20_i64,
                "ear" => 21_i64,
            },
        ],
    )
    .await
    .unwrap();

    let rows = pool.query("SELECT * from test_update", ()).await.unwrap();
    assert_eq!(
        rows.rows,
        [
            row! {
                "foo" => 1_i64,
                "bar" => 10_i64,
                "car" => 11_i64,
                "dar" => 12_i64,
                "ear" => 13_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 14_i64,
                "car" => 15_i64,
                "dar" => 16_i64,
                "ear" => 17_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 18_i64,
                "car" => 19_i64,
                "dar" => 20_i64,
                "ear" => 21_i64,
            },
        ]
    );

    // Clean up:
    pool.drop_table("test_update").await.unwrap();
}

#[tokio::test]
async fn test_update_returning() {
    #[cfg(feature = "rusqlite")]
    update_returning(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    update_returning("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    update_returning(":memory:").await;
    #[cfg(feature = "duckdb")]
    update_returning(":memory:").await;
}

async fn update_returning(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_update_returning{cascade};\
         CREATE TABLE test_update_returning (\
         foo BIGINT,\
         bar BIGINT,\
         car BIGINT,\
         dar BIGINT,\
         ear BIGINT,\
         PRIMARY KEY (foo, bar)\
         )",
    ))
    .await
    .unwrap();

    pool.insert(
        "test_update_returning",
        &["foo", "bar", "car", "dar", "ear"],
        &[
            row! {
                "foo" => 1_i64,
                "bar" => 1_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 2_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 3_i64,
            },
        ],
    )
    .await
    .unwrap();

    let check_returning_rows = |rows: &Vec<Row>| {
        assert!(rows.iter().all(|row| {
            [
                row! {
                    "car" => 10_i64,
                    "dar" => 11_i64,
                    "ear" => 12_i64,
                },
                row! {
                    "car" => 13_i64,
                    "dar" => 14_i64,
                    "ear" => 15_i64,
                },
                row! {
                    "car" => 16_i64,
                    "dar" => 17_i64,
                    "ear" => 18_i64,
                },
            ]
            .contains(&row)
        }));
    };

    check_returning_rows(
        &pool
            .update_returning(
                "test_update_returning",
                &["foo", "bar", "car", "dar", "ear"],
                &[
                    row! {
                        "foo" => 1_i64,
                        "bar" => 1_i64,
                        "car" => 10_i64,
                        "dar" => 11_i64,
                        "ear" => 12_i64,
                    },
                    row! {
                        "foo" => 2_i64,
                        "bar" => 2_i64,
                        "car" => 13_i64,
                        "dar" => 14_i64,
                        "ear" => 15_i64,
                    },
                    row! {
                        "foo" => 3_i64,
                        "bar" => 3_i64,
                        "car" => 16_i64,
                        "dar" => 17_i64,
                        "ear" => 18_i64,
                    },
                ],
                &["car", "dar", "ear"],
            )
            .await
            .unwrap(),
    );

    // This is the same update as the first one above, just with the columns of the input
    // rows to the update, as well as the rows themselves, specified in a different order.
    pool.execute("DELETE FROM test_update_returning", ())
        .await
        .unwrap();

    pool.insert(
        "test_update_returning",
        &["foo", "bar"],
        &[
            row! {
                "foo" => 1_i64,
                "bar" => 1_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 2_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 3_i64,
            },
        ],
    )
    .await
    .unwrap();

    check_returning_rows(
        &pool
            .update_returning(
                "test_update_returning",
                &["foo", "bar", "car", "dar", "ear"],
                &[
                    row! {
                        "ear" => 15_i64,
                        "bar" => 2_i64,
                        "car" => 13_i64,
                        "dar" => 14_i64,
                        "foo" => 2_i64,
                    },
                    row! {
                        "foo" => 1_i64,
                        "car" => 10_i64,
                        "bar" => 1_i64,
                        "ear" => 12_i64,
                        "dar" => 11_i64,
                    },
                    row! {
                        "car" => 16_i64,
                        "dar" => 17_i64,
                        "ear" => 18_i64,
                        "bar" => 3_i64,
                        "foo" => 3_i64,
                    },
                ],
                &["car", "dar", "ear"],
            )
            .await
            .unwrap(),
    );

    // Final sanity check on the values of all columns:
    let rows = pool
        .query("SELECT * from test_update_returning", ())
        .await
        .unwrap();
    assert!(rows.iter().all(|row| {
        [
            row! {
                "foo" => 1_i64,
                "bar" => 1_i64,
                "car" => 10_i64,
                "dar" => 11_i64,
                "ear" => 12_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 2_i64,
                "car" => 13_i64,
                "dar" => 14_i64,
                "ear" => 15_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 3_i64,
                "car" => 16_i64,
                "dar" => 17_i64,
                "ear" => 18_i64,
            },
        ]
        .contains(&row)
    }));

    // Clean up:
    pool.drop_table("test_update_returning").await.unwrap();
}

#[tokio::test]
async fn test_upsert() {
    #[cfg(feature = "rusqlite")]
    upsert(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    upsert("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    upsert(":memory:").await;
    #[cfg(feature = "duckdb")]
    upsert(":memory:").await;
}

async fn upsert(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_upsert{cascade};\
         CREATE TABLE test_upsert (\
         foo BIGINT PRIMARY KEY,\
         bar BIGINT,\
         car BIGINT,\
         dar BIGINT,\
         ear BIGINT\
         )",
    ))
    .await
    .unwrap();

    pool.insert(
        "test_upsert",
        &["foo"],
        &[
            row! {
                "foo" => 1_i64,
            },
            row! {
                "foo" => 2_i64,
            },
            row! {
                "foo" => 3_i64,
            },
        ],
    )
    .await
    .unwrap();

    pool.upsert(
        "test_upsert",
        &["foo", "bar", "car", "dar", "ear"],
        &[
            row! {
                "foo" => 1_i64,
                "bar" => 10_i64,
                "car" => 11_i64,
                "dar" => 12_i64,
                "ear" => 13_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 14_i64,
                "car" => 15_i64,
                "dar" => 16_i64,
                "ear" => 17_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 18_i64,
                "car" => 19_i64,
                "dar" => 20_i64,
                "ear" => 21_i64,
            },
        ],
    )
    .await
    .unwrap();

    let rows = pool.query("SELECT * from test_upsert", ()).await.unwrap();
    assert_eq!(
        rows.rows,
        [
            row! {
                "foo" => 1_i64,
                "bar" => 10_i64,
                "car" => 11_i64,
                "dar" => 12_i64,
                "ear" => 13_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 14_i64,
                "car" => 15_i64,
                "dar" => 16_i64,
                "ear" => 17_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 18_i64,
                "car" => 19_i64,
                "dar" => 20_i64,
                "ear" => 21_i64,
            },
        ]
    );

    // Clean up:
    pool.drop_table("test_upsert").await.unwrap();
}

#[tokio::test]
async fn test_upsert_returning() {
    #[cfg(feature = "rusqlite")]
    upsert_returning(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    upsert_returning("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    upsert_returning(":memory:").await;
    #[cfg(feature = "duckdb")]
    upsert_returning(":memory:").await;
}

async fn upsert_returning(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let cascade = match syntax.name() {
        "postgres" | "duckdb_syntax" => " CASCADE",
        "sqlite" => "",
        _ => panic!("Invalid syntax '{}'", syntax.name()),
    };
    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS test_upsert_returning{cascade};\
         CREATE TABLE test_upsert_returning (\
         foo BIGINT,\
         bar BIGINT,\
         car BIGINT,\
         dar BIGINT,\
         ear BIGINT,\
         PRIMARY KEY (foo, bar)\
         )",
    ))
    .await
    .unwrap();

    pool.insert(
        "test_upsert_returning",
        &["foo", "bar", "car", "dar", "ear"],
        &[
            row! {
                "foo" => 1_i64,
                "bar" => 1_i64,
            },
            row! {
                "foo" => 2_i64,
                "bar" => 2_i64,
            },
            row! {
                "foo" => 3_i64,
                "bar" => 3_i64,
            },
        ],
    )
    .await
    .unwrap();

    let rows = pool
        .upsert_returning(
            "test_upsert_returning",
            &["foo", "bar", "car", "dar", "ear"],
            &[
                row! {
                    "foo" => 1_i64,
                    "bar" => 1_i64,
                    "car" => 10_i64,
                    "dar" => 11_i64,
                    "ear" => 12_i64,
                },
                row! {
                    "foo" => 2_i64,
                    "bar" => 2_i64,
                    "car" => 13_i64,
                    "dar" => 14_i64,
                    "ear" => 15_i64,
                },
                row! {
                    "foo" => 3_i64,
                    "bar" => 3_i64,
                    "car" => 16_i64,
                    "dar" => 17_i64,
                    "ear" => 18_i64,
                },
            ],
            &["car", "dar", "ear"],
        )
        .await
        .unwrap();
    assert!(rows.iter().all(|row| {
        [
            row! {
                "car" => 10_i64,
                "dar" => 11_i64,
                "ear" => 12_i64,
            },
            row! {
                "car" => 13_i64,
                "dar" => 14_i64,
                "ear" => 15_i64,
            },
            row! {
                "car" => 16_i64,
                "dar" => 17_i64,
                "ear" => 18_i64,
            },
        ]
        .contains(&row)
    }));

    // Clean up:
    pool.drop_table("test_upsert_returning").await.unwrap();
}

#[tokio::test]
async fn test_import_small() {
    #[cfg(feature = "rusqlite")]
    import_small(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    import_small("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    import_small(":memory:").await;
    #[cfg(feature = "duckdb")]
    import_small(":memory:").await;
}

async fn import_small(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    if pool.syntax().name() == "sqlite" {
        pool.import_table("tests/data/table1.csv").await.unwrap();
        let rows = pool.query("SELECT * FROM table1", ()).await.unwrap();
        assert_eq!(
            rows.rows,
            vec![
                row! {
                    "alpha" => Value::BigInteger(1),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::BigReal(9.0),
                    "delta" => Value::BigReal(i64::MAX as f64),
                },
                row! {
                    // TODO: This first value is wrong. It should be Value::Null,
                    // but we need a way to import NULL values from TSV. One possibility
                    // is to create a trigger on tables with nullable columns to insert NULL
                    // whenever we are given some special string such as '\N', 'null', etc.
                    "alpha" => Value::Text("".to_string()),
                    "beta" => Value::Text("long".to_string()),
                    "gamma" => Value::BigReal(i32::MAX as f64),
                    "delta" => Value::BigReal(4.0),
                },
                row! {
                    "alpha" => Value::BigInteger(19),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::BigReal(5.2),
                    "delta" => Value::BigReal(4.1),
                },
                row! {
                    "alpha" => Value::BigInteger(100),
                    "beta" => Value::Text("long".to_string()),
                    "gamma" => Value::BigReal(7.0),
                    "delta" => Value::BigReal(19.0),
                },
                row! {
                    "alpha" => Value::BigInteger(115),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::BigReal(10.0),
                    "delta" => Value::BigReal(12.0),
                },
                row! {
                    "alpha" => Value::BigInteger(30),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::BigReal(4.0),
                    "delta" => Value::BigReal(19.0),
                },
                row! {
                    "alpha" => Value::BigInteger(39),
                    "beta" => Value::Text("midway".to_string()),
                    "gamma" => Value::BigReal(19.99),
                    "delta" => Value::BigReal(75.0),
                },
            ]
        );
    } else if pool.syntax().name() == "postgres" || pool.syntax().name() == "duckdb_syntax" {
        pool.import_table("tests/data/table1.tsv").await.unwrap();
        let rows = pool.query("SELECT * FROM table1", ()).await.unwrap();
        assert_eq!(
            rows.rows,
            vec![
                row! {
                    "alpha" => Value::SmallInteger(1),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::Real(9.0),
                    "delta" => Value::Real(i64::MAX as f32),
                },
                row! {
                    "alpha" => Value::Null,
                    "beta" => Value::Text("long".to_string()),
                    "gamma" => Value::Real(i32::MAX as f32),
                    "delta" => Value::Real(4.0),
                },
                row! {
                    "alpha" => Value::SmallInteger(19),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::Real(5.2),
                    "delta" => Value::Real(4.1),
                },
                row! {
                    "alpha" => Value::SmallInteger(100),
                    "beta" => Value::Text("long".to_string()),
                    "gamma" => Value::Real(7.0),
                    "delta" => Value::Real(19.0),
                },
                row! {
                    "alpha" => Value::SmallInteger(115),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::Real(10.0),
                    "delta" => Value::Real(12.0),
                },
                row! {
                    "alpha" => Value::SmallInteger(30),
                    "beta" => Value::Text("short".to_string()),
                    "gamma" => Value::Real(4.0),
                    "delta" => Value::Real(19.0),
                },
                row! {
                    "alpha" => Value::SmallInteger(39),
                    "beta" => Value::Text("midway".to_string()),
                    "gamma" => Value::Real(19.99),
                    "delta" => Value::Real(75.0),
                },
            ]
        );
    }
}

#[tokio::test]
async fn test_save() {
    #[cfg(feature = "rusqlite")]
    save(":memory:").await.unwrap();
    #[cfg(feature = "tokio-postgres")]
    save("postgresql:///rltbl_db").await.unwrap();
    #[cfg(feature = "libsql")]
    save(":memory:").await.unwrap();
    #[cfg(feature = "duckdb")]
    save(":memory:").await.unwrap();
}

async fn save(url: &str) -> Result<(), Error> {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    let pp = syntax.param_prefix().to_string();
    let table = format!("test_save_{}", pool.syntax().name());

    let dir = Path::new("tests/output/");
    if !dir.exists() {
        std::fs::create_dir_all(&dir)?;
    }

    // Remove any previous test files:
    std::fs::remove_file(&format!("tests/output/{table}.tsv")).unwrap_or(());
    std::fs::remove_file(&format!("tests/output/{table}.csv")).unwrap_or(());

    pool.execute_batch(&format!(
        "DROP TABLE IF EXISTS {table}{cascade};\
         CREATE TABLE {table} (\
           text_value TEXT,\
           alt_text_value TEXT,\
           float_value FLOAT8,\
           alt_float_value FLOAT8,\
           int_value INT8,\
           alt_int_value INT8,\
           bool_value BOOL,\
           alt_bool_value BOOL,\
           numeric_value NUMERIC,\
           alt_numeric_value NUMERIC\
         )",
        cascade = match syntax.name() {
            "postgres" | "duckdb_syntax" => " CASCADE",
            "sqlite" => "",
            _ => panic!("Invalid syntax '{}'", syntax.name()),
        }
    ))
    .await
    .unwrap();

    pool.execute(
        &format!(
            r#"INSERT INTO {table}
               (
                 text_value,
                 alt_text_value,
                 float_value,
                 alt_float_value,
                 int_value,
                 alt_int_value,
                 bool_value,
                 alt_bool_value,
                 numeric_value,
                 alt_numeric_value
               )
               VALUES
                 ({pp}1, {pp}2, {pp}3, {pp}4, {pp}5, {pp}6, {pp}7, {pp}8, {pp}9, {pp}10),
                 ({pp}11, {pp}12, {pp}13, {pp}14, {pp}15, {pp}16, {pp}17, {pp}18, {pp}19, {pp}20)"#,
        ),
        &values![
            "foo",
            (),
            1.05_f64,
            (),
            1_i64,
            (),
            true,
            (),
            dec!(1),
            (),
            "goo",
            (),
            2.05_f64,
            (),
            2_i64,
            (),
            false,
            (),
            dec!(2),
            (),
        ],
    )
    .await
    .unwrap();

    let tsv_path = format!("tests/output/{table}.tsv");
    pool.save_table(&table, &tsv_path).await.unwrap();
    let saved = std::fs::read_to_string(&tsv_path).unwrap();
    assert_eq!(
        saved,
        match syntax.name() {
            "sqlite" =>
                "text_value\talt_text_value\tfloat_value\talt_float_value\tint_value\
                 \talt_int_value\tbool_value\talt_bool_value\tnumeric_value\
                 \talt_numeric_value\nfoo\t\t1.05\t\t1\t\t1\t\t1\t\ngoo\t\t2.05\t\
                 \t2\t\t0\t\t2\t\n",
            "postgres" =>
                "text_value\talt_text_value\tfloat_value\talt_float_value\tint_value\t\
                 alt_int_value\tbool_value\talt_bool_value\tnumeric_value\t\
                 alt_numeric_valuefoo\t\\N\t1.05\t\\N\t1\t\\N\tt\t\\N\t1\t\\N\ngoo\t\\N\
                 \t2.05\t\\N\t2\t\\N\tf\t\\N\t2\t\\N\n",
            "duckdb_syntax" =>
                "text_value\talt_text_value\tfloat_value\talt_float_value\tint_value\t\
                 alt_int_value\tbool_value\talt_bool_value\tnumeric_value\talt_numeric_value\
                 \nfoo\t\t1.05\t\t1\t\ttrue\t\t1\t\ngoo\t\t2.05\t\t2\t\tfalse\t\t2\t\n",
            _ => panic!("Invalid syntax: {}", syntax.name()),
        }
    );

    let csv_path = format!("tests/output/{table}.csv");
    pool.save_table(&table, &csv_path).await.unwrap();
    let saved = std::fs::read_to_string(&csv_path).unwrap();
    assert_eq!(
        saved,
        match syntax.name() {
            "sqlite" =>
                "text_value,alt_text_value,float_value,alt_float_value,int_value\
                 ,alt_int_value,bool_value,alt_bool_value,numeric_value\
                 ,alt_numeric_value\nfoo,,1.05,,1,,1,,1,\ngoo,,2.05,\
                 ,2,,0,,2,\n",
            "postgres" =>
                "text_value,alt_text_value,float_value,alt_float_value,int_value,\
                 alt_int_value,bool_value,alt_bool_value,numeric_value,\
                 alt_numeric_valuefoo,\\N,1.05,\\N,1,\\N,t,\\N,1,\\N\ngoo,\\N\
                 ,2.05,\\N,2,\\N,f,\\N,2,\\N\n",
            "duckdb_syntax" =>
                "text_value,alt_text_value,float_value,alt_float_value,int_value,alt_int_value,\
                 bool_value,alt_bool_value,numeric_value,alt_numeric_value\nfoo,,1.05,,1,,true,\
                 ,1,\ngoo,,2.05,,2,,false,,2,\n",
            _ => panic!("Invalid syntax: {}", syntax.name()),
        }
    );

    // Clean up:
    pool.drop_table(&table).await.unwrap();
    Ok(())
}

#[tokio::test]
async fn test_transaction() {
    #[cfg(feature = "rusqlite")]
    transaction(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    transaction("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    transaction(":memory:").await;
    #[cfg(feature = "duckdb")]
    transaction(":memory:").await;
}

async fn transaction(url: &str) {
    async fn foo(tx: &AnyTransaction) {
        tx.query("SELECT 'baz'", &[]).await.unwrap();
    }

    let pool = AnyPool::connect(url).await.unwrap();
    let table = format!("test_transaction_{}", pool.syntax().name());
    pool.query(&format!("DROP TABLE IF EXISTS {table}"), ())
        .await
        .expect("Error creating table");
    pool.query(&format!("CREATE TABLE {table} ( bar TEXT )"), ())
        .await
        .expect("Error creating table");
    pool.query(&format!("INSERT INTO {table} VALUES ('A')"), ())
        .await
        .expect("Error inserting values");
    let rows = pool
        .query(&format!("SELECT bar FROM {table}"), ())
        .await
        .expect("Error counting rows");
    assert_eq!(rows.rows.len(), 1, "count rows before");

    let conn = pool.connection().await.unwrap();
    let mut tx = conn.transaction().await.unwrap();

    tx.query(&format!("INSERT INTO {table} VALUES (456)"), &[])
        .await
        .expect("Error in transaction insert");

    foo(&tx).await;

    let rows = tx
        .query(&format!("SELECT bar FROM {table}"), &[])
        .await
        .expect("Error counting rows");
    assert_eq!(rows.rows.len(), 2, "count rows inside transaction");

    // WARN: Don't do this for :memory:!
    // Because we set max_size = 1
    // and the transaction holds one connection,
    // asking for another connection will await forever.
    if url != ":memory:" {
        let rows = pool
            .query(&format!("SELECT bar FROM {table}"), ())
            .await
            .expect("Error counting rows");
        assert_eq!(rows.rows.len(), 1, "count rows during");
    }

    tx.commit().await.unwrap();

    // If the url is :memory: make sure to drop the connection first
    // (see the comment right above).
    if url == ":memory:" {
        drop(tx);
    }

    let rows = pool
        .query(&format!("SELECT bar FROM {table}"), ())
        .await
        .expect("Error counting rows");

    assert_eq!(rows.rows.len(), 2, "count rows after");

    // TODO: Figure out why the rest of the test below does not work for duckdb. It doesn't
    // seem like it's about falling out of scope per se, since the same problem seems to occur
    // when we try rolling back the transaction explicitly.
    if pool.syntax().name() != "duckdb_syntax" {
        // Create a new transaction, let it go out of scope without committing it, and then
        // verify that it was not committed.
        {
            let conn = pool.connection().await.unwrap();
            let tx = conn.transaction().await.unwrap();
            tx.query(&format!("INSERT INTO {table} VALUES (789)"), &[])
                .await
                .expect("Error in transaction insert");

            let rows = tx
                .query(&format!("SELECT bar FROM {table}"), &[])
                .await
                .expect("Error counting rows");
            assert_eq!(rows.rows.len(), 3, "count rows inside transaction");
        }

        let rows = pool
            .query(&format!("SELECT bar FROM {table}"), ())
            .await
            .expect("Error counting rows");
        println!("QUERY WAS RUNNED 11!!!");

        assert_eq!(rows.rows.len(), 2, "count rows after");
    }
}

#[tokio::test]
async fn test_caching() {
    let all_strategies = ["truncate_all", "truncate", "trigger", "memory:5"]
        .iter()
        .map(|strategy| CachingStrategy::from_str(strategy).unwrap())
        .collect::<Vec<_>>();
    #[cfg(feature = "rusqlite")]
    {
        let mut pool = AnyPool::connect(":memory:").await.unwrap();
        for caching_strategy in &all_strategies {
            table_caching(&mut pool, &caching_strategy).await;
        }
        for strategy in &all_strategies {
            view_caching(&mut pool, strategy).await;
        }
    }
    #[cfg(feature = "tokio-postgres")]
    {
        let mut pool = AnyPool::connect("postgresql:///rltbl_db").await.unwrap();
        for caching_strategy in &all_strategies {
            table_caching(&mut pool, &caching_strategy).await;
        }
        for strategy in &all_strategies {
            view_caching(&mut pool, strategy).await;
        }
    }
    #[cfg(feature = "libsql")]
    {
        let mut pool = AnyPool::connect(":memory:").await.unwrap();
        for caching_strategy in &all_strategies {
            table_caching(&mut pool, &caching_strategy).await;
        }
        for strategy in &all_strategies {
            view_caching(&mut pool, strategy).await;
        }
    }
    #[cfg(feature = "duckdb")]
    {
        let mut pool = AnyPool::connect(":memory:").await.unwrap();

        // TODO: Remove this shadow variable once trigger is fixed.
        let all_strategies = [
            "truncate_all",
            "truncate",
            // TODO: Get this to work.
            // "trigger",
            "memory:5",
        ]
        .iter()
        .map(|strategy| CachingStrategy::from_str(strategy).unwrap())
        .collect::<Vec<_>>();

        for caching_strategy in &all_strategies {
            table_caching(&mut pool, &caching_strategy).await;
        }
        for strategy in &all_strategies {
            view_caching(&mut pool, strategy).await;
        }
    }
}

async fn table_caching(pool: &mut AnyPool, strategy: &CachingStrategy) {
    pool.clear_meta_cache().unwrap();
    pool.clear_memory_table_cache().unwrap();
    pool.clear_memory_query_cache().unwrap();
    pool.drop_table(&format!("{QUERY_CACHE_TABLE}"))
        .await
        .unwrap();
    pool.drop_table(&format!("{TABLE_CACHE_TABLE}"))
        .await
        .unwrap();
    pool.drop_table("test_table_caching_1").await.unwrap();
    pool.drop_table("test_table_caching_2").await.unwrap();
    pool.execute_batch(
        "CREATE TABLE test_table_caching_1 (\
         value TEXT \
         );\
         CREATE TABLE test_table_caching_2 (\
         value TEXT \
         )",
    )
    .await
    .unwrap();

    pool.set_caching_strategy(strategy);
    pool.set_cache_aware_query(true);

    pool.insert(
        "test_table_caching_1",
        &["value"],
        &[
            row! {
                "value" => "alpha",
            },
            row! {
                "value" => "beta",
            },
        ],
    )
    .await
    .unwrap();

    let rows = pool
        .cache("SELECT * from test_table_caching_1", ())
        .await
        .unwrap();

    assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1);
    assert_eq!(
        rows.rows,
        vec![
            row! {
                "value" => "alpha",
            },
            row! {
                "value" => "beta",
            },
        ]
    );

    let rows = pool
        .cache("SELECT * from test_table_caching_1", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1),
    };
    assert_eq!(
        rows.rows,
        vec![
            row! {
                "value" => "alpha",
            },
            row! {
                "value" => "beta",
            },
        ]
    );

    pool.insert(
        "test_table_caching_1",
        &["value"],
        &[
            row! {
                "value" => "gamma",
            },
            row! {
                "value" => "delta",
            },
        ],
    )
    .await
    .unwrap();

    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 0)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 0),
    };

    let rows = pool
        .cache("SELECT * from test_table_caching_1", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1),
    };
    assert_eq!(
        rows.rows,
        vec![
            row! {
                "value" => "alpha",
            },
            row! {
                "value" => "beta",
            },
            row! {
                "value" => "gamma",
            },
            row! {
                "value" => "delta",
            },
        ]
    );

    let rows = pool
        .cache("SELECT * from test_table_caching_1", ())
        .await
        .unwrap();

    assert_eq!(
        rows.rows,
        vec![
            row! {
                "value" => "alpha",
            },
            row! {
                "value" => "beta",
            },
            row! {
                "value" => "gamma",
            },
            row! {
                "value" => "delta",
            },
        ]
    );

    pool.cache("SELECT COUNT(1) FROM test_table_caching_1", ())
        .await
        .unwrap();

    pool.cache("SELECT COUNT(1) FROM test_table_caching_2", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3),
    };

    pool.execute(
        r#"INSERT INTO test_table_caching_1 VALUES ('rho'), ('sigma')"#,
        (),
    )
    .await
    .unwrap();

    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
        CachingStrategy::Truncate | CachingStrategy::Trigger => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
        CachingStrategy::TruncateAll => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 0)
        }
    };

    let rows = pool
        .cache("SELECT * from test_table_caching_1", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2)
        }
        CachingStrategy::Truncate | CachingStrategy::Trigger => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2)
        }
        CachingStrategy::TruncateAll => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
    };
    assert_eq!(
        rows.rows,
        vec![
            row! {
                "value" => "alpha",
            },
            row! {
                "value" => "beta",
            },
            row! {
                "value" => "gamma",
            },
            row! {
                "value" => "delta",
            },
            row! {
                "value" => "rho",
            },
            row! {
                "value" => "sigma",
            },
        ]
    );

    let rows = pool
        .cache(
            "SELECT * FROM test_table_caching_1 t1, test_table_caching_2 t2 \
             WHERE t1.value = t2.value",
            (),
        )
        .await
        .unwrap();
    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3)
        }
        CachingStrategy::Truncate | CachingStrategy::Trigger => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3)
        }
        CachingStrategy::TruncateAll => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2)
        }
    };
    assert_eq!(rows.len(), 0);

    let rows = pool
        .cache(
            "SELECT * FROM test_table_caching_1 t1, test_table_caching_2 t2 \
             WHERE t1.value = t2.value",
            (),
        )
        .await
        .unwrap();
    match strategy {
        CachingStrategy::None => (),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3)
        }
        CachingStrategy::Truncate | CachingStrategy::Trigger => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3)
        }
        CachingStrategy::TruncateAll => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2)
        }
    };
    assert_eq!(rows.len(), 0);

    // Cleanup:
    pool.drop_table("test_table_caching_1").await.unwrap();
    pool.drop_table("test_table_caching_2").await.unwrap();
}

async fn view_caching(pool: &mut AnyPool, strategy: &CachingStrategy) {
    pool.clear_meta_cache().unwrap();
    pool.clear_memory_table_cache().unwrap();
    pool.clear_memory_query_cache().unwrap();
    pool.drop_table(&format!("{QUERY_CACHE_TABLE}"))
        .await
        .unwrap();
    pool.drop_table(&format!("{TABLE_CACHE_TABLE}"))
        .await
        .unwrap();
    pool.drop_table(&format!("test_vcaching_table"))
        .await
        .unwrap();
    pool.drop_view(&format!("test_vcaching_view_1"))
        .await
        .unwrap();
    pool.drop_view(&format!("test_vcaching_view_2"))
        .await
        .unwrap();

    pool.pool
        .execute(
            "CREATE TABLE test_vcaching_table ( \
             foo BIGINT, \
             bar BIGINT, \
             PRIMARY KEY (foo) \
             )",
            &[],
        )
        .await
        .unwrap();
    pool.pool
        .execute("INSERT INTO test_vcaching_table VALUES (1, 1000)", &[])
        .await
        .unwrap();
    pool.pool
        .execute(
            "CREATE VIEW test_vcaching_view_1 AS \
             SELECT bar \
             FROM test_vcaching_table",
            &[],
        )
        .await
        .unwrap();

    pool.pool
        .execute(
            "CREATE VIEW test_vcaching_view_2 AS \
             SELECT bar \
             FROM test_vcaching_table",
            &[],
        )
        .await
        .unwrap();

    pool.set_caching_strategy(strategy);
    pool.set_cache_aware_query(true);

    pool.cache("SELECT * FROM test_vcaching_view_1", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => unimplemented!(),
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1),
    };
    match strategy {
        CachingStrategy::None => unimplemented!(),
        _ => assert_eq!(pool.count_table_cache_rows().await.unwrap(), 0),
    };

    pool.insert(
        "test_vcaching_table",
        &["foo", "bar"],
        &[row! {
            "foo" => 2_u64,
            "bar" => 2_u64,
        }],
    )
    .await
    .unwrap();

    // TODO: The trigger strategy for duckdb fails at this step. Why?
    match strategy {
        CachingStrategy::None => unimplemented!(),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
        // Truncate and trigger give different answers here because the query cache is cleaned
        // for views at different times according to each strategy. The query cache is cleaned
        // immediately after an edit in the case of the trigger option, while when using the
        // truncate option, the cache is only cleaned at the next view access.
        CachingStrategy::Truncate => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 0),
    };

    match strategy {
        CachingStrategy::None => unimplemented!(),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_table_cache_rows().await.unwrap(), 1)
        }
        _ => assert_eq!(pool.count_table_cache_rows().await.unwrap(), 1),
    };

    pool.cache("SELECT * FROM test_vcaching_view_1", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => unimplemented!(),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 1),
    };

    pool.cache("SELECT * FROM test_vcaching_view_2", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => unimplemented!(),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2),
    };

    pool.cache("SELECT * FROM test_vcaching_table", ())
        .await
        .unwrap();

    match strategy {
        CachingStrategy::None => unimplemented!(),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 3),
    };

    // TODO: When we force the failing assert above to succeed, trigger caching for duckdb
    // next fails right here.
    pool.insert(
        "test_vcaching_table",
        &["foo", "bar"],
        &[row! {
            "foo" => 27_u64,
            "bar" => 27_u64,
        }],
    )
    .await
    .unwrap();

    match strategy {
        CachingStrategy::None => unimplemented!(),
        CachingStrategy::Memory(_) => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2)
        }
        // Truncate and trigger give different answers here because the query cache is cleaned
        // for views at different times according to each strategy. The query cache is cleaned
        // immediately after an edit in the case of the trigger option, while when using the
        // truncate option, the cache is only cleaned at the next view access. The reason
        // there are two rows and not three below is because an edit of a table (as opposed
        // to a view) triggers a cleaning of cache entries for itself in the query cache
        // automatically.
        CachingStrategy::Truncate => {
            assert_eq!(pool.count_query_cache_rows().await.unwrap(), 2)
        }
        _ => assert_eq!(pool.count_query_cache_rows().await.unwrap(), 0),
    };

    // Cleanup:
    pool.drop_table(&format!("test_vcaching_table"))
        .await
        .unwrap();
    pool.drop_view(&format!("test_vcaching_view_1"))
        .await
        .unwrap();
    pool.drop_view(&format!("test_vcaching_view_2"))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_json_values() {
    #[cfg(feature = "rusqlite")]
    json_values(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    json_values("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    json_values(":memory:").await;
    #[cfg(feature = "duckdb")]
    json_values(":memory:").await;
}

async fn json_values(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();

    pool.drop_table("test_json_values").await.unwrap();
    // We only test the JSON type here and not JSONB since the latter is used only in
    // PostgreSQL, and there is a separate test for that.
    pool.execute(
        r#"CREATE TABLE test_json_values (bar JSON, foo BIGINT DEFAULT 0)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(
        r#"INSERT INTO test_json_values (bar) VALUES ('{"alpha":1}')"#,
        (),
    )
    .await
    .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_json_values"#, ())
        .await
        .unwrap()
        .rows;
    let db_row = db_rows.pop().unwrap();
    // Because SQLite doesn't actually have a JSON datatye (other than as an alias for TEXT),
    // the Value corresponding to "bar" will be Value::Text, while it will be Value::Json
    // for PostgreSQL. Either way, it should parse as valid json, so we call
    // serde_json::from_str() here to do so and test that the result is what we expect. It
    // should be the same either way.
    let bar: JsonValue = serde_json::from_str(&db_row.get("bar").unwrap().to_string()).unwrap();
    assert_eq!(bar, json!({"alpha":1}));
    let foo = db_row.get("foo").unwrap();
    assert_eq!(*foo, Value::BigInteger(0));

    // Retrieve the Value from the query results, then send it back as a parameter to a
    // further UPDATE statement:
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_json_values SET foo = 1, bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();

    // Query the column again and make sure that the value is what we expect:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_json_values"#, ())
        .await
        .unwrap()
        .rows;
    let db_row = db_rows.pop().unwrap();
    let bar: JsonValue = serde_json::from_str(&db_row.get("bar").unwrap().to_string()).unwrap();
    assert_eq!(bar, json!({"alpha":1}));
    let foo = db_row.get("foo").unwrap();
    assert_eq!(*foo, Value::BigInteger(1));
}

#[tokio::test]
async fn test_sql_type() {
    #[cfg(feature = "rusqlite")]
    sql_type(":memory:").await;
    #[cfg(feature = "tokio-postgres")]
    sql_type("postgresql:///rltbl_db").await;
    #[cfg(feature = "libsql")]
    sql_type(":memory:").await;
    #[cfg(feature = "duckdb")]
    sql_type(":memory:").await;
}

async fn sql_type(url: &str) {
    let pool = AnyPool::connect(url).await.unwrap();
    let syntax = pool.syntax();
    pool.drop_table("test_sql_type").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_sql_type (
                   alpha TEXT,
                   beta BIGINT,
                   gamma SMALLINT,
                   delta DOUBLE PRECISION
               )"#,
        (),
    )
    .await
    .unwrap();

    let columns = pool.columns("test_sql_type").await.unwrap();

    let alpha_type = {
        let alpha_type = columns.get("alpha").unwrap();
        syntax.sql_type(alpha_type).unwrap()
    };
    assert_eq!(alpha_type, ValueType::Text("text".to_string()));

    let beta_type = {
        let beta_type = columns.get("beta").unwrap();
        syntax.sql_type(beta_type).unwrap()
    };
    assert_eq!(beta_type, ValueType::BigInteger("bigint".to_string()));

    let gamma_type = {
        let gamma_type = columns.get("gamma").unwrap();
        syntax.sql_type(gamma_type).unwrap()
    };

    match syntax.name() {
        "postgres" | "duckdb_syntax" => {
            assert_eq!(gamma_type, ValueType::SmallInteger("smallint".to_string()))
        }
        "sqlite" => assert_eq!(gamma_type, ValueType::BigInteger("smallint".to_string())),
        _ => panic!("Invalid syntax: '{}'", syntax.name()),
    };

    let delta_type = {
        let delta_type = columns.get("delta").unwrap();
        syntax.sql_type(delta_type).unwrap()
    };
    assert_eq!(
        delta_type,
        ValueType::BigReal("double precision".to_string())
    );

    let db_row = row! {
        "alpha" => alpha_type.parse("foo").unwrap(),
        "beta" => beta_type.parse(json!(11)).unwrap(),
        "gamma" => gamma_type.convert(&Value::Integer(12)).unwrap(),
        "delta" => delta_type.parse_str("1.32").unwrap(),
    };

    pool.insert(
        "test_sql_type",
        &["alpha", "beta", "gamma", "delta"],
        &vec![db_row.clone()],
    )
    .await
    .unwrap();

    let row = pool
        .query("SELECT * FROM test_sql_type", ())
        .await
        .unwrap()
        .row()
        .unwrap()
        .clone();
    assert_eq!(row, db_row);

    // Clean up:
    pool.drop_table("test_sql_type").await.unwrap();
}

// Built-in driver-specific pool tests:

// Tokiop-postgres:

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn test_jsonb() {
    let pool = AnyPool::connect("postgresql:///rltbl_db").await.unwrap();

    pool.drop_table("test_jsonb").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_jsonb (bar JSONB, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_jsonb VALUES ('["foo", 1]')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool.query(r#"SELECT * FROM test_jsonb"#, ()).await.unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Json(Array [String(\"foo\"), Number(1)]), \
         \"foo\": Boolean(false)} \
         }"
    );

    let db_value = db_row.get("bar").unwrap();

    pool.execute(
        r#"UPDATE test_jsonb SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();

    let mut db_rows = pool.query(r#"SELECT * FROM test_jsonb"#, ()).await.unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Json(Array [String(\"foo\"), Number(1)]), \
         \"foo\": Boolean(true)} \
         }"
    );
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn test_postgres_aliases_and_builtin_functions() {
    let pool = AnyPool::connect("postgresql:///rltbl_db").await.unwrap();
    pool.execute_batch(
        "DROP TABLE IF EXISTS test_table_indirect CASCADE;\
         CREATE TABLE test_table_indirect (\
         text_value TEXT,\
         alt_text_value TEXT,\
         float_value FLOAT8,\
         int_value INT8,\
         bool_value BOOL\
         )",
    )
    .await
    .unwrap();
    pool.execute(
        r#"INSERT INTO test_table_indirect
               (text_value, alt_text_value, float_value, int_value, bool_value)
               VALUES ($1, $2, $3, $4, $5)"#,
        values!["foo", Value::Null, 1.05_f64, 1_i64, true],
    )
    .await
    .unwrap();

    // Test aggregate:
    let rows = pool
        .query("SELECT MAX(int_value) FROM test_table_indirect", ())
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "max" => 1_i64,
        }]
    );

    // Test alias:
    let rows = pool
        .query(
            "SELECT bool_value AS bool_value_alias FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "bool_value_alias" => true,
        }]
    );

    // Test aggregate with alias:
    let rows = pool
        .query(
            "SELECT MAX(int_value) AS max_int_value FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "max_int_value" => 1_i64,
        }]
    );

    // Test non-aggregate function:
    let rows = pool
        .query(
            "SELECT CAST(int_value AS TEXT) FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "int_value" => "1",
        }]
    );

    // Test non-aggregate function with alias:
    let rows = pool
        .query(
            "SELECT CAST(int_value AS TEXT) AS int_value_cast FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "int_value_cast" => "1",
        }]
    );

    // Clean up.
    pool.drop_table("test_table_indirect").await.unwrap();
}

/// This test verifies that
/// using [MAX_PARAMS_POSTGRES] parameters in a query is indeed supported.
#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn test_postgres_max_params() {
    let pool = AnyPool::connect("postgresql:///rltbl_db").await.unwrap();

    pool.execute_batch(
        "DROP TABLE IF EXISTS test_max_params CASCADE;\
         CREATE TABLE test_max_params (\
         column1 INT,\
         column2 INT,\
         column3 INT,\
         column4 INT,\
         column5 INT\
         )",
    )
    .await
    .unwrap();

    let mut sql = "INSERT INTO test_max_params VALUES ".to_string();
    let mut values = vec![];
    let mut params = vec![];
    let mut n = 1;
    while n <= MAX_PARAMS_POSTGRES {
        values.push(format!(
            "(${}, ${}, ${}, ${}, ${})",
            n,
            n + 1,
            n + 2,
            n + 3,
            n + 4
        ));
        params.push(1);
        params.push(1);
        params.push(1);
        params.push(1);
        params.push(1);
        n += 5;
    }
    sql.push_str(&values.join(", "));
    pool.execute(&sql, params).await.unwrap();
    pool.drop_table("text_max_params").await.unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn test_postgres_special_floats() {
    let pool = AnyPool::connect("postgresql:///rltbl_db").await.unwrap();
    pool.drop_table("test_special_floats").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_special_floats (bar FLOAT, pseudo_bar TEXT)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"insert into test_special_floats values (+0, '+0')"#, ())
        .await
        .unwrap();
    pool.execute(r#"insert into test_special_floats values (-0, '-0')"#, ())
        .await
        .unwrap();
    for value in ["Infinity", "-Infinity", "NaN"] {
        // Without params:
        let quoted_value = format!("'{value}'");
        pool.execute(
            &format!(r#"insert into test_special_floats values ({quoted_value}, {quoted_value})"#),
            (),
        )
        .await
        .unwrap();

        // With params:
        let float_param = f64::from_str(value).unwrap();
        pool.execute(
            r#"insert into test_special_floats values ($1, $2)"#,
            values![float_param, value],
        )
        .await
        .unwrap();
    }

    let value = pool
        .query("select max(bar) from test_special_floats", ())
        .await
        .unwrap();
    let value = value.try_into_value().unwrap();
    match value {
        Value::BigReal(num) if num.is_nan() => (),
        _ => panic!(),
    };

    let value = pool
        .query("select max(pseudo_bar) from test_special_floats", ())
        .await
        .unwrap();
    let value = value.try_into_value().unwrap();
    match value {
        Value::Text(txt) if txt == "NaN" => (),
        _ => panic!(),
    };

    let rows = pool
        .query(
            r#"select bar from test_special_floats where bar = $1"#,
            values![Value::BigReal(f64::NEG_INFINITY)],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    let value = rows[0].get("bar").unwrap();
    match value {
        Value::BigReal(num) => {
            assert!(num.is_sign_negative());
            assert!(num.is_infinite());
        }
        _ => panic!(),
    };

    let rows = pool
        .query(
            r#"select pseudo_bar from test_special_floats where pseudo_bar = $1"#,
            &["-Infinity"],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    let value = rows[0].get("pseudo_bar").unwrap();
    match value {
        Value::Text(txt) => assert_eq!(txt, "-Infinity"),
        _ => panic!(),
    };

    pool.drop_table("test_special_floats").await.unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn test_other_types() {
    let pool = AnyPool::connect("postgresql:///rltbl_db").await.unwrap();

    // CHAR
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar CHAR, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('a')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\"bpchar\", [97], Some(\"a\")), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\"bpchar\", [97], Some(\"a\")), \
         \"foo\": Boolean(true)} \
         }"
    );

    // BYTEA
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar BYTEA, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('\xDEADBEEF')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\"bytea\", [222, 173, 190, 239], None), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\"bytea\", [222, 173, 190, 239], None), \
         \"foo\": Boolean(true)} \
         }"
    );

    // TIMESTAMP
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar TIMESTAMP, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(
        r#"INSERT INTO test_other_types VALUES ('2004-10-19 10:23:54')"#,
        (),
    )
    .await
    .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\"bar\": Other(\"timestamp\", [0, 0, 137, 201, 15, 13, 226, 128], None), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\"timestamp\", [0, 0, 137, 201, 15, 13, 226, 128], None), \
         \"foo\": Boolean(true)} \
         }"
    );

    // DATE
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar DATE, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('1724-04-22')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"date\", [255, 254, 118, 169], None), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"date\", [255, 254, 118, 169], None), \
         \"foo\": Boolean(true)} \
         }"
    );

    // TIME
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar TIME, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('23:59')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"time\", [0, 0, 0, 20, 26, 67, 217, 0], None), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"time\", [0, 0, 0, 20, 26, 67, 217, 0], None), \
         \"foo\": Boolean(true)} \
         }"
    );

    // TEXT[]
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar TEXT[], foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(
        r#"INSERT INTO test_other_types VALUES ('{"meeting", "lunch"}')"#,
        (),
    )
    .await
    .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_text\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 25, 0, 0, \
         0, 2, 0, 0, 0, 1, 0, 0, 0, 7, 109, 101, 101, 116, 105, 110, 103, 0, 0, 0, 5, 108, \
         117, 110, 99, 104], \
         Some(\"\\0\\0\\0\\u{1}\\0\\0\\0\\0\\0\\0\\0\\u{19}\\0\\0\\0\\u{2}\\0\\0\\0\
         \\u{1}\\0\\0\\0\\u{7}meeting\\0\\0\\0\\u{5}lunch\")), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_text\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 25, 0, 0, \
         0, 2, 0, 0, 0, 1, 0, 0, 0, 7, 109, 101, 101, 116, 105, 110, 103, 0, 0, 0, 5, 108, \
         117, 110, 99, 104], \
         Some(\"\\0\\0\\0\\u{1}\\0\\0\\0\\0\\0\\0\\0\\u{19}\\0\\0\\0\\u{2}\\0\\0\\0\
         \\u{1}\\0\\0\\0\\u{7}meeting\\0\\0\\0\\u{5}lunch\")), \
         \"foo\": Boolean(true)} \
         }"
    );

    // INT8[]
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar INT8[], foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('{1, 2}')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_int8\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 20, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 8, 0, 0, \
         0, 0, 0, 0, 0, 1, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 2], \
         Some(\"\\0\\0\\0\\u{1}\\0\\0\\0\\0\\0\\0\\0\\u{14}\\0\\0\\0\\u{2}\\0\\0\\0\
         \\u{1}\\0\\0\\0\\u{8}\\0\\0\\0\\0\\0\\0\\0\\u{1}\\0\\0\\0\\u{8}\\0\\0\\0\\0\
         \\0\\0\\0\\u{2}\")), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_int8\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 20, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 8, 0, 0, \
         0, 0, 0, 0, 0, 1, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 2], \
         Some(\"\\0\\0\\0\\u{1}\\0\\0\\0\\0\\0\\0\\0\\u{14}\\0\\0\\0\\u{2}\\0\\0\\0\
         \\u{1}\\0\\0\\0\\u{8}\\0\\0\\0\\0\\0\\0\\0\\u{1}\\0\\0\\0\\u{8}\\0\\0\\0\\0\
         \\0\\0\\0\\u{2}\")), \
         \"foo\": Boolean(true)} \
         }"
    );

    // FLOAT8[]
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar FLOAT8[], foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('{1, 2}')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_float8\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 2, 189, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 8, 63, \
         240, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 64, 0, 0, 0, 0, 0, 0, 0], None), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_float8\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 2, 189, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 8, 63, \
         240, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 64, 0, 0, 0, 0, 0, 0, 0], None), \
         \"foo\": Boolean(true)} \
         }"
    );

    // NUMERIC[]
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar NUMERIC[], foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('{1, 2}')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_numeric\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 6, 164, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 10, 0, 1, \
         0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 10, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2], None), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"_numeric\", \
         [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 6, 164, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 10, 0, 1, \
         0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 10, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2], None), \
         \"foo\": Boolean(true)} \
         }"
    );

    // CIRCLE
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar CIRCLE, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();
    pool.execute(r#"INSERT INTO test_other_types VALUES ('<(0,0),1>')"#, ())
        .await
        .unwrap();

    // Get the value that was just inserted and use it to edit the table and verify the result:
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"circle\", \
         [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 63, 240, 0, 0, 0, 0, 0, 0], None), \
         \"foo\": Boolean(false)} \
         }"
    );
    let db_value = db_row.get("bar").unwrap();
    pool.execute(
        r#"UPDATE test_other_types SET foo = TRUE WHERE bar = $1"#,
        values![db_value],
    )
    .await
    .unwrap();
    let mut db_rows = pool
        .query(r#"SELECT * FROM test_other_types"#, ())
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        "Row { \
         map: {\
         \"bar\": Other(\
         \"circle\", \
         [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 63, 240, 0, 0, 0, 0, 0, 0], None), \
         \"foo\": Boolean(true)} \
         }"
    );

    // Other types that are NULLs
    pool.drop_table("test_other_types").await.unwrap();
    pool.execute(
        r#"CREATE TABLE test_other_types (bar TIMESTAMP, foo BOOL DEFAULT FALSE)"#,
        (),
    )
    .await
    .unwrap();

    let db_rows = pool
        .query(
            r#"SELECT * FROM test_other_types WHERE bar = $1"#,
            values![Value::Null],
        )
        .await
        .unwrap();
    assert_eq!(db_rows.len(), 0);

    pool.execute(
        r#"INSERT INTO test_other_types VALUES ('2004-10-19 10:23:54')"#,
        (),
    )
    .await
    .unwrap();

    pool.execute(
        r#"UPDATE test_other_types SET bar = $1"#,
        values![Value::Null],
    )
    .await
    .unwrap();

    let mut db_rows = pool
        .query(
            r#"SELECT * FROM test_other_types WHERE bar IS NOT DISTINCT FROM $1"#,
            values![Value::Null],
        )
        .await
        .unwrap();
    let db_row = db_rows.rows.pop().unwrap();
    assert_eq!(
        format!("{db_row:?}"),
        r#"Row { map: {"bar": Null, "foo": Boolean(false)} }"#
    );

    // Clean up.
    pool.drop_table("test_other_types").await.unwrap();
}

#[cfg(feature = "tokio-postgres")]
#[tokio::test]
async fn test_postgres_anypool() -> Result<(), Error> {
    let url = "postgresql:///rltbl_db";
    let pool = PostgresPool::connect(url).await?;
    let pool: Box<dyn Pool> = Box::new(pool);
    let pool = AnyPool::from(pool);

    let _rows = pool.query("DROP TABLE IF EXISTS foo CASCADE", ()).await?;
    let _rows = pool
        .query("CREATE TABLE foo (bar BIGINT, gar TEXT)", ())
        .await?;
    let sql = "INSERT INTO foo VALUES ($1, $2)";
    let values = vec![Value::from(1_i64), Value::from("foo")];
    let _values = values![1_i64, "foo"];
    let _rows = pool.query(sql, &values).await?;
    let _rows = pool.query("DROP TABLE foo CASCADE", ()).await?;

    Ok(())
}

// Rusqlite:

#[cfg(feature = "rusqlite")]
#[tokio::test]
async fn test_rusqlite_aliases_and_builtin_functions() {
    let pool = AnyPool::connect(":memory:").await.unwrap();
    pool.execute_batch(
        "DROP TABLE IF EXISTS test_table_indirect;\
         CREATE TABLE test_table_indirect (\
         text_value TEXT,\
         alt_text_value TEXT,\
         float_value FLOAT8,\
         int_value INT8,\
         bool_value BOOL\
         )",
    )
    .await
    .unwrap();
    pool.execute(
        r#"INSERT INTO test_table_indirect
               (text_value, alt_text_value, float_value, int_value, bool_value)
               VALUES (?1, ?2, ?3, ?4, ?5)"#,
        values!["foo", Value::Null, 1.05_f64, 1_i64, true],
    )
    .await
    .unwrap();

    // Test aggregate:
    let rows = pool
        .query("SELECT MAX(int_value) FROM test_table_indirect", ())
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "MAX(int_value)" => 1_i64,
        }]
    );

    // Test alias:
    let rows = pool
        .query(
            "SELECT bool_value AS bool_value_alias FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    assert_eq!(rows.rows, [row! {"bool_value_alias" => 1_i64,}]);

    // Test aggregate with alias:
    let rows = pool
        .query(
            "SELECT MAX(int_value) AS max_int_value FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    // Note that the alias is not shown in the results:
    assert_eq!(rows.rows, [row! {"max_int_value" => 1_i64,}]);

    // Test non-aggregate function:
    let rows = pool
        .query(
            "SELECT CAST(int_value AS TEXT) FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "CAST(int_value AS TEXT)" => "1",
        }]
    );

    // Test non-aggregate function with alias:
    let rows = pool
        .query(
            "SELECT CAST(int_value AS TEXT) AS int_value_cast FROM test_table_indirect",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "int_value_cast" => "1",
        }]
    );

    // Test functions over booleans:
    let rows = pool
        .query("SELECT MAX(bool_value) FROM test_table_indirect", ())
        .await
        .unwrap();
    // It is not possible to represent the boolean result of an aggregate function as a
    // boolean, since internally to sqlite it is stored as an integer, and we can't query
    // the metadata to get the datatype of an expression. If we want to represent it as a
    // boolean, we will need to parse the expression. Note that PostgreSQL does not support
    // MAX(bool_value) - it gives the error:
    //   ERROR: function max(boolean) does not exist\nHINT: No function matches the given
    //          name and argument types. You might need to add explicit type casts.
    // So, perhaps, this is tu quoque an argument that the behaviour below is acceptable for
    // sqlite.
    assert_eq!(
        rows.rows,
        [row! {
            "MAX(bool_value)" => 1_i64,
        }]
    );
}

/// This verifies that
/// using [MAX_PARAMS_SQLITE] parameters in a query is indeed supported.
#[cfg(feature = "rusqlite")]
#[tokio::test]
async fn test_rusqlite_max_params() {
    let pool = AnyPool::connect(":memory:").await.unwrap();
    pool.execute_batch(
        "DROP TABLE IF EXISTS test_max_params;\
         CREATE TABLE test_max_params (\
         column1 INT,\
         column2 INT,\
         column3 INT,\
         column4 INT,\
         column5 INT,\
         column6 INT\
         )",
    )
    .await
    .unwrap();

    let mut sql = "INSERT INTO test_max_params VALUES ".to_string();
    let mut values = vec![];
    let mut params = vec![];
    let mut n = 1;
    while n <= MAX_PARAMS_SQLITE {
        values.push(format!(
            "(?{}, ?{}, ?{}, ?{}, ?{}, ?{})",
            n,
            n + 1,
            n + 2,
            n + 3,
            n + 4,
            n + 5
        ));
        params.push(1);
        params.push(1);
        params.push(1);
        params.push(1);
        params.push(1);
        params.push(1);
        n += 6;
    }
    sql.push_str(&values.join(", "));
    pool.execute(&sql, params).await.unwrap();
    pool.drop_table("text_max_params").await.unwrap();
}

#[cfg(feature = "rusqlite")]
#[tokio::test]
async fn test_rusqlite_match() {
    let conn = AnyPool::connect("test_match_columns.db").await.unwrap();
    conn.execute_batch(
        "DROP TABLE IF EXISTS test_table_match;\
         CREATE TABLE test_table_match (\
         text_value TEXT,\
         alt_text_value TEXT\
         )",
    )
    .await
    .unwrap();
    conn.execute(
        r#"INSERT INTO test_table_match
               (text_value, alt_text_value)
               VALUES ($1, $2)"#,
        &["foo", "123"],
    )
    .await
    .unwrap();

    let value: String = conn
        .query(
            "SELECT text_value from test_table_match
                 WHERE regexp_match(text_value, $1) = 1",
            values!["foo"],
        )
        .await
        .unwrap()
        .try_into_value()
        .unwrap();

    assert_eq!(value, "foo");

    let value: String = conn
        .query(
            r#"SELECT alt_text_value from test_table_match
                   WHERE regexp_match(alt_text_value, '\d+') = 1"#,
            (),
        )
        .await
        .unwrap()
        .try_into_value()
        .unwrap();

    assert_eq!(value, "123");
}

#[cfg(feature = "rusqlite")]
#[tokio::test]
async fn test_rusqlite_anypool() -> Result<(), Error> {
    let url = ":memory:";
    let pool = RusqlitePool::connect(url).await?;
    let pool: Box<dyn Pool> = Box::new(pool);
    let pool = AnyPool::from(pool);

    let sql = "SELECT $1, $2";
    // let values = [1, 2];
    // let values = vec![1, 2];
    let values = vec![Value::from(1), Value::from("foo")];
    let _values = values![1, "foo"];
    let _rows = pool.query(sql, &values).await?;

    Ok(())
}

// Libsql:

#[cfg(feature = "libsql")]
#[tokio::test]
async fn test_libsql_anypool() -> Result<(), Error> {
    let url = ":memory:";
    let pool = LibSQLPool::connect(url).await?;
    let pool: Box<dyn Pool> = Box::new(pool);
    let pool = AnyPool::from(pool);

    let sql = "SELECT $1, $2";
    // let values = [1, 2];
    // let values = vec![1, 2];
    let values = vec![Value::from(1), Value::from("foo")];
    let _values = values![1, "foo"];
    let _rows = pool.query(sql, &values).await?;

    Ok(())
}

#[cfg(feature = "libsql")]
#[tokio::test]
async fn test_aliases_and_builtin_functions() -> Result<(), Error> {
    let pool = LibSQLPool::connect(":memory:").await.unwrap();
    pool.execute_batch(
        "DROP TABLE IF EXISTS test_table_indirect;\
         CREATE TABLE test_table_indirect (\
         text_value TEXT,\
         alt_text_value TEXT,\
         float_value FLOAT8,\
         int_value INT8,\
         bool_value BOOL\
         )",
    )
    .await
    .unwrap();
    pool.execute(
        r#"INSERT INTO test_table_indirect
               (text_value, alt_text_value, float_value, int_value, bool_value)
               VALUES (?1, ?2, ?3, ?4, ?5)"#,
        &values!["foo", (), 1.05_f64, 1_i64, true],
    )
    .await
    .unwrap();

    // Test aggregate:
    let rows = pool
        .query("SELECT MAX(int_value) FROM test_table_indirect", &[])
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "MAX(int_value)" => 1_i64,
        }]
    );

    // Test alias:
    let rows = pool
        .query(
            "SELECT bool_value AS bool_value_alias FROM test_table_indirect",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.rows,
        [row! {
            "bool_value_alias" => 1_i64,
        }]
    );

    // Test aggregate with alias:
    let rows = pool
        .query(
            "SELECT MAX(int_value) AS max_int_value FROM test_table_indirect",
            &[],
        )
        .await
        .unwrap();
    // Note that the alias is not shown in the results:
    assert_eq!(
        rows.rows,
        [row! {
            "max_int_value" => 1_i64,
        }]
    );

    // Test non-aggregate function:
    let rows = pool
        .query(
            "SELECT CAST(int_value AS TEXT) FROM test_table_indirect",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.rows, [row! {"CAST(int_value AS TEXT)" => "1",}]);

    // Test non-aggregate function with alias:
    let rows = pool
        .query(
            "SELECT CAST(int_value AS TEXT) AS int_value_cast FROM test_table_indirect",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.rows, [row! {"int_value_cast" => "1",}]);

    // Test functions over booleans:
    let rows = pool
        .query("SELECT MAX(bool_value) FROM test_table_indirect", &[])
        .await
        .unwrap();
    // It is not possible to represent the boolean result of an aggregate function as a
    // boolean, since internally to sqlite it is stored as an integer, and we can't query
    // the metadata to get the datatype of an expression. If we want to represent it as a
    // boolean, we will need to parse the expression. Note that PostgreSQL does not support
    // MAX(bool_value) - it gives the error:
    //   ERROR: function max(boolean) does not exist\nHINT: No function matches the given
    //          name and argument types. You might need to add explicit type casts.
    // So, perhaps, this is tu quoque an argument that the behaviour below is acceptable for
    // sqlite.
    assert_eq!(rows.rows, [row! {"MAX(bool_value)" => 1_i64,}]);

    Ok(())
}

/// This test verifies that
/// using [MAX_PARAMS_SQLITE] parameters in a query is indeed supported.
#[cfg(feature = "libsql")]
#[tokio::test]
async fn test_libsql_max_params() -> Result<(), Error> {
    let pool = LibSQLPool::connect(":memory:").await.unwrap();
    pool.execute_batch(
        "DROP TABLE IF EXISTS test_max_params;\
         CREATE TABLE test_max_params (\
         column1 INT,\
         column2 INT,\
         column3 INT,\
         column4 INT,\
         column5 INT,\
         column6 INT\
         )",
    )
    .await
    .unwrap();

    let mut sql = "INSERT INTO test_max_params VALUES ".to_string();
    let mut values = vec![];
    let mut params = vec![];
    let mut n = 1;
    while n <= MAX_PARAMS_SQLITE {
        values.push(format!(
            "(?{}, ?{}, ?{}, ?{}, ?{}, ?{})",
            n,
            n + 1,
            n + 2,
            n + 3,
            n + 4,
            n + 5
        ));
        params.push(Value::from(1));
        params.push(Value::from(1));
        params.push(Value::from(1));
        params.push(Value::from(1));
        params.push(Value::from(1));
        params.push(Value::from(1));
        n += 6;
    }
    sql.push_str(&values.join(", "));
    pool.execute(&sql, &params).await.unwrap();
    pool.drop_table("text_max_params").await.unwrap();

    Ok(())
}

// Duckdb:

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn test_duckdb_anypool() -> Result<(), Error> {
    let url = ":memory:";
    let pool = DuckdbPool::connect(url).await?;
    let pool: Box<dyn Pool> = Box::new(pool);
    let pool = AnyPool::from(pool);

    let sql = "SELECT $1, $2";
    // let values = [1, 2];
    // let values = vec![1, 2];
    let values = vec![Value::from(1), Value::from("foo")];
    let _values = values![1, "foo"];
    let _rows = pool.query(sql, &values).await?;

    Ok(())
}

// TODO: We should refactor the max_params tests, since there is a lot of common code.
/// This test verifies that
/// using [MAX_PARAMS_DUCKDB] parameters in a query is indeed supported.
#[cfg(feature = "duckdb")]
#[tokio::test]
async fn test_duckdb_max_params() {
    let pool = AnyPool::connect(":memory:").await.unwrap();

    pool.execute_batch(
        "DROP TABLE IF EXISTS test_max_params CASCADE;\
         CREATE TABLE test_max_params (\
             column1 INT,\
             column2 INT,\
             column3 INT,\
             column4 INT,\
             column5 INT\
         )",
    )
    .await
    .unwrap();

    let mut sql = "INSERT INTO test_max_params VALUES ".to_string();
    let mut values = vec![];
    let mut params = vec![];
    let mut n = 1;
    while n <= MAX_PARAMS_DUCKDB {
        values.push(format!(
            "(${}, ${}, ${}, ${}, ${})",
            n,
            n + 1,
            n + 2,
            n + 3,
            n + 4
        ));
        params.push(1);
        params.push(1);
        params.push(1);
        params.push(1);
        params.push(1);
        n += 5;
    }
    sql.push_str(&values.join(", "));
    pool.execute(&sql, params).await.unwrap();
    pool.drop_table("text_max_params").await.unwrap();
}
