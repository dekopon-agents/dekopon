#[must_use]
pub const fn is_event_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_lowercase() || bytes[bytes.len() - 1] == b'_' {
        return false;
    }
    let mut index = 1;
    while index < bytes.len() {
        let byte = bytes[index];
        let word = byte.is_ascii_lowercase() || byte.is_ascii_digit();
        if !word && (byte != b'_' || bytes[index - 1] == b'_') {
            return false;
        }
        index += 1;
    }
    true
}

#[macro_export]
macro_rules! info_event {
    ($($event:tt)+) => { $crate::__event!(INFO, $($event)+) };
}

#[macro_export]
macro_rules! warn_event {
    ($($event:tt)+) => { $crate::__event!(WARN, $($event)+) };
}

#[macro_export]
macro_rules! error_event {
    ($($event:tt)+) => { $crate::__event!(ERROR, $($event)+) };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __event {
    (
        $level:ident,
        $(target: $target:expr,)?
        event: $event:literal,
        class: $class:expr,
        error: $error:expr
        $(, $($field:tt)*)?
    ) => {
        $crate::__event!(@emit $level, $(target: $target,)? $event, $class, {
            error = %$crate::cause_chain($error),
            $($($field)*)?
        })
    };
    (
        $level:ident,
        $(target: $target:expr,)?
        event: $event:literal,
        class: $class:expr
        $(, $($field:tt)*)?
    ) => {
        $crate::__event!(@emit $level, $(target: $target,)? $event, $class, {
            $($($field)*)?
        })
    };
    // Audit records keep their own vocabulary.
    ($level:ident, target: $target:expr, { audit.event = $($record:tt)+ }, $message:literal $(,)?) => {
        ::tracing::event!(name: $message, target: $target, ::tracing::Level::$level, { audit.event = $($record)+ }, $message)
    };
    ($level:ident, audit.event = $name:literal, $($record:tt)+) => {
        ::tracing::event!(name: $name, ::tracing::Level::$level, audit.event = $name, $($record)+)
    };
    (@emit $level:ident, $(target: $target:expr,)? $event:literal, $class:expr, { $($field:tt)* }) => {{
        const BYTES: [u8; $event.len()] = {
            assert!(
                $crate::is_event_name($event),
                "an event name is lower snake_case",
            );
            let mut bytes = [0; $event.len()];
            let mut i = 0;
            while i < bytes.len() {
                let byte = $event.as_bytes()[i];
                bytes[i] = if byte == b'_' { b'.' } else { byte };
                i += 1;
            }
            bytes
        };
        const NAME: &str = match ::std::str::from_utf8(&BYTES) {
            Ok(name) => name,
            Err(_) => unreachable!(),
        };
        ::tracing::event!(
            name: NAME,
            $(target: $target,)?
            ::tracing::Level::$level,
            {
                error.type = %$class,
                $($field)*
            },
            "{}",
            NAME
        )
    }};
}

#[cfg(test)]
mod tests {
    use super::is_event_name;

    #[test]
    fn an_event_name_is_lower_snake_case() {
        for name in ["gateway_exit", "storage_fs_v2_failed", "exit"] {
            assert!(is_event_name(name), "{name}");
        }
        for name in [
            "",
            "proxy.upstream_failed",
            "gateway__exit",
            "_exit",
            "exit_",
            "Exit",
            "2fs",
            "gateway-exit",
        ] {
            assert!(!is_event_name(name), "{name}");
        }
    }

    #[test]
    fn each_level_uses_the_dotted_name_for_metadata_and_message() {
        use tracing::Level;
        use tracing_subscriber::{Layer, layer::Context, prelude::*};

        struct Capture(std::sync::mpsc::SyncSender<Level>);

        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                assert_eq!(event.metadata().name(), "gateway.exit");
                assert!(event.metadata().fields().field("event").is_none());
                let mut message = None;
                event.record(
                    &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                        if field.name() == "message" {
                            message = Some(format!("{value:?}"));
                        }
                    },
                );
                assert_eq!(message.as_deref(), Some("gateway.exit"));
                self.0.try_send(*event.metadata().level()).unwrap();
            }
        }

        let (send, levels) = std::sync::mpsc::sync_channel(3);
        tracing::subscriber::with_default(
            tracing_subscriber::registry().with(Capture(send)),
            || {
                info_event!(event: "gateway_exit", class: "stop");
                warn_event!(event: "gateway_exit", class: "stop");
                error_event!(event: "gateway_exit", class: "stop");
            },
        );
        assert_eq!(
            levels.try_iter().collect::<Vec<_>>(),
            [Level::INFO, Level::WARN, Level::ERROR]
        );
    }
}
