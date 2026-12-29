use super::*;

enum Query {
    Names,
    Descriptions,
    Kinds,
}

enum Kind {
    Function,
    Builtin,
    Keyword,
    Provider,
}

impl Kind {
    fn labels(self) -> (&'static str, &'static str) {
        match self {
            Self::Function => ("function", "a function"),
            Self::Builtin => ("builtin", "a shell builtin"),
            Self::Keyword => ("keyword", "a shell keyword"),
            Self::Provider => ("file", "a command granted here"),
        }
    }
}

impl Evaluator<'_> {
    fn kind(&self, name: &str) -> Option<Kind> {
        if crate::parser::is_keyword(name) {
            return Some(Kind::Keyword);
        }
        if ControlWord::lookup(name).is_some() {
            return Some(Kind::Builtin);
        }
        match builtins::resolve(name, &self.function_names, self.invoker) {
            Resolution::Function => Some(Kind::Function),
            Resolution::Builtin(_) => Some(Kind::Builtin),
            Resolution::ProviderCommand => Some(Kind::Provider),
            Resolution::Rejected(_) | Resolution::NotFound => None,
        }
    }

    pub(super) fn command_query(&mut self, arguments: &[String]) -> Result<Executed, FatalError> {
        match arguments {
            [flag, names @ ..] if flag == "-v" => self.query(Query::Names, names),
            [flag, ..] => self.failed(builtins::unsupported_flag("command", flag, "-v")),
            [] => Ok(Executed::Result(CommandResult::status(ExitCode::SUCCESS))),
        }
    }

    pub(super) fn type_query(&mut self, arguments: &[String]) -> Result<Executed, FatalError> {
        match arguments {
            [flag, names @ ..] if flag == "-t" => self.query(Query::Kinds, names),
            _ => self.query(Query::Descriptions, arguments),
        }
    }

    fn query(&mut self, query: Query, arguments: &[String]) -> Result<Executed, FatalError> {
        let names = match arguments {
            [end, rest @ ..] if end == "--" => rest,
            [flag, ..] if flag.starts_with('-') && flag != "-" => {
                let (name, option) = match query {
                    Query::Names => ("command", "-v"),
                    Query::Descriptions | Query::Kinds => ("type", "-t"),
                };
                return self.failed(builtins::unsupported_flag(name, flag, option));
            }
            names => names,
        };
        let mut lines = Vec::new();
        let mut missing = false;
        for name in names {
            let Some(kind) = self.kind(name) else {
                missing = true;
                if let Query::Descriptions = query {
                    self.write_line(&format!("type: {name}: not found"));
                }
                continue;
            };
            lines.push(match query {
                Query::Names => name.to_owned(),
                Query::Descriptions => format!("{name} is {}", kind.labels().1),
                Query::Kinds => kind.labels().0.to_owned(),
            });
        }
        let failed = match query {
            Query::Names => lines.is_empty(),
            Query::Descriptions | Query::Kinds => missing,
        };
        let mut result = CommandResult::lines(lines);
        if failed {
            result.status = ExitCode::FAILURE;
        }
        Ok(Executed::Result(result))
    }
}
