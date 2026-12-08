#[doc(hidden)]
#[macro_export]
macro_rules! wit_codes {
    ($from:ty => $to:ty { $($variant:ident),+ $(,)? }) => {
        impl ::core::convert::From<$from> for $to {
            fn from(code: $from) -> Self {
                type S = $from;
                type D = $to;
                match code { $(S::$variant => D::$variant),+ }
            }
        }
        const _: fn($to) -> $from = |code| {
            type S = $to;
            type D = $from;
            match code { $(S::$variant => D::$variant),+ }
        };
    };
}
