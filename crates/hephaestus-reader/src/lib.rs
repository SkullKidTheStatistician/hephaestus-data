mod reader;
mod raw_reader;

pub use reader::read_table_parquet;
pub use raw_reader::aggregate_csv_with_timestamp;