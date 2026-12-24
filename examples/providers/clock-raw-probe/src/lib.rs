mod bindings {
    wit_bindgen::generate!({
        path: "../../../crates/dekopon-provider-sdk/wit",
        inline: r#"
            package dekopon:clock-raw-probe@0.1.0;

            world provider {
                include dekopon:provider/provider-cli@0.4.0;
                import dekopon:clock/wall@1.1.0;
            }
        "#,
        world: "dekopon:clock-raw-probe/provider",
        generate_all,
        pub_export_macro: true,
    });
}

const HELP: &str =
    "Usage: date [--help]\n\nProposes `clock.now`, which prints the broker host's wall clock.\n";

struct RawClock;
impl bindings::Guest for RawClock {
    fn describe() -> String {
        serde_json::json!({
            "apiVersion": "dekopon.dev/provider/v1alpha1",
            "id": "clock-probe",
            "description": "Clock provider fixture: the date word and the host wall clock",
            "commandWords": ["date"],
            "capabilities": [{
                "id": "clock.now",
                "description": "Reads the broker host's wall clock in UTC",
                "effect": "read-only",
                "risk": "Low",
                "inputSchema": {"type":"object","additionalProperties":false}
            }]
        })
        .to_string()
    }

    fn invoke(_: String, _: String) -> Result<(), u8> {
        let now = bindings::dekopon::clock::wall::now_unix_millis();
        let out = bindings::dekopon::stdio::streams::stdout();
        out.write(format!("{{\"unixMillis\":{now}}}\n").as_bytes())
            .map_err(|_| 141)
    }

    fn run_command(argv: Vec<String>, _: bool) -> String {
        if argv.iter().any(|arg| arg == "--help") {
            return serde_json::json!({"outcome":"rendered","stdout":HELP,"stderr":"","status":0})
                .to_string();
        }
        if argv.iter().any(|arg| arg == "--clock-in-run-command") {
            let _ = bindings::dekopon::clock::wall::now_unix_millis();
        }
        serde_json::json!({"outcome":"proposed","capability":"clock.now","input":{}}).to_string()
    }
}

bindings::export!(RawClock with_types_in bindings);
