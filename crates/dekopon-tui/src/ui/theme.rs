use ratatui::style::Color;

#[derive(Clone, Copy, Debug)]
pub struct Theme;

impl Theme {
    pub const PENDING: Color = Color::LightYellow;
    pub const SUCCESS: Color = Color::LightGreen;
    pub const DENIED: Color = Color::Red;
    pub const FORGOTTEN: Color = Color::DarkGray;
}
