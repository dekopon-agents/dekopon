use dekopon_broker_protocol::EffectKind;
use ratatui::style::Color;

#[derive(Clone, Copy, Debug)]
pub struct Theme;

impl Theme {
    pub const EXTERNAL_WRITE: Color = Color::LightRed;
    pub const LOCAL_WRITE: Color = Color::LightYellow;
    pub const READ_ONLY: Color = Color::LightGreen;
    pub const DENIED: Color = Color::Red;
    pub const FORGOTTEN: Color = Color::DarkGray;

    #[must_use]
    pub const fn effect(effect: EffectKind) -> Color {
        match effect {
            EffectKind::ExternalWrite => Self::EXTERNAL_WRITE,
            EffectKind::LocalWrite => Self::LOCAL_WRITE,
            EffectKind::ReadOnly => Self::READ_ONLY,
        }
    }
}
