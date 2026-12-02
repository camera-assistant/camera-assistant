//! Prints the JSON Schema bundle, for committing it:
//! `cargo run -p ca-api-types --features schema --example schema > crates/ca-api-types/schema/api.json`.

use std::io::Write as _;

fn main() -> std::io::Result<()> {
    std::io::stdout().write_all(ca_api_types::schema::bundle_text().as_bytes())
}
