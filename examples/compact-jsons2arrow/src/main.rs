use std::io;
use std::process::ExitCode;

use rs_compact_jsons2arrow::arrow;

use arrow::record_batch::RecordBatch;

use rs_compact_jsons2arrow::stdin2batch_default;

fn env2field_def() -> Result<String, io::Error> {
    std::env::var("ENV_FIELD_DEF").map_err(io::Error::other)
}

fn sub() -> Result<(), io::Error> {
    let fdef: String = env2field_def()?;
    let batch: RecordBatch = stdin2batch_default(&fdef)?;
    println!("{batch:?}");
    Ok(())
}

fn main() -> ExitCode {
    match sub() {
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
