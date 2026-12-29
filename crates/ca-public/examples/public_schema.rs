//! Export the wire contract consumed by scripts/public-schema.py.
fn main() -> serde_json::Result<()> {
    serde_json::to_writer_pretty(std::io::stdout(), &schemars::schema_for!(ca_public::Bundle))
}
