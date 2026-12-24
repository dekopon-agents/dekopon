use std::fmt::{self, Write as _};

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

pub struct EventMessage(pub &'static str);

impl fmt::Display for EventMessage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.chars().try_for_each(|character| {
            formatter.write_char(if character == '_' { '.' } else { character })
        })
    }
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
    ($level:ident, target: $target:expr, { audit.event = $($record:tt)+ }, $($message:tt)+) => {
        ::tracing::event!(target: $target, ::tracing::Level::$level, { audit.event = $($record)+ }, $($message)+)
    };
    ($level:ident, audit.event = $($record:tt)+) => {
        ::tracing::event!(::tracing::Level::$level, audit.event = $($record)+)
    };
    (@emit $level:ident, $(target: $target:expr,)? $event:literal, $class:expr, { $($field:tt)* }) => {{
        const {
            assert!(
                $crate::is_event_name($event),
                "an event name is lower snake_case",
            )
        };
        ::tracing::event!(
            $(target: $target,)?
            ::tracing::Level::$level,
            {
                event = $event,
                error.type = %$class,
                $($field)*
            },
            "{}",
            $crate::EventMessage($event)
        )
    }};
}

#[cfg(test)]
mod tests {
    use super::{EventMessage, is_event_name};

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
    fn the_message_is_the_event_name_with_dots() {
        assert_eq!(
            EventMessage("gateway_asset_reclaim_failed").to_string(),
            "gateway.asset.reclaim.failed"
        );
    }
}
