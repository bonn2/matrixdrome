#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Play(String),
    Pick(usize),
    Next(String),
    Disco(String),
    Queue,
    Clear,
    Shuffle,
    Skip,
    Stop,
    ToggleAutoplay,
    Playlists,
    Playlist(String),
    Help,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    Unknown(String),
    MissingArgument(&'static str),
    InvalidArgument(&'static str),
}

impl Command {
    pub fn parse(message: &str, prefix: &str) -> Result<Option<Self>, ParseError> {
        let message = message.trim();
        let Some(command_text) = message.strip_prefix(prefix) else {
            return Ok(None);
        };

        let mut parts = command_text.splitn(2, char::is_whitespace);
        let name = parts.next().unwrap_or_default().to_ascii_lowercase();
        let argument = parts.next().unwrap_or_default().trim();

        if name.is_empty() {
            return Err(ParseError::Empty);
        }

        let required_argument = |command: &'static str, argument: &str| {
            if argument.is_empty() {
                Err(ParseError::MissingArgument(command))
            } else {
                Ok(argument.to_owned())
            }
        };

        match name.as_str() {
            "play" | "p" => required_argument("play", argument)
                .map(Self::Play)
                .map(Some),
            "pick" => {
                let selection = required_argument("pick", argument)?;
                let selection = selection
                    .parse::<usize>()
                    .ok()
                    .filter(|selection| *selection > 0)
                    .ok_or(ParseError::InvalidArgument("pick"))?;
                Ok(Some(Self::Pick(selection)))
            }
            "next" | "n" => required_argument("next", argument)
                .map(Self::Next)
                .map(Some),
            "disco" => required_argument("disco", argument)
                .map(Self::Disco)
                .map(Some),
            "queue" | "q" => Ok(Some(Self::Queue)),
            "clear" => Ok(Some(Self::Clear)),
            "shuffle" => Ok(Some(Self::Shuffle)),
            "skip" | "s" => Ok(Some(Self::Skip)),
            "stop" => Ok(Some(Self::Stop)),
            "autoplay" => Ok(Some(Self::ToggleAutoplay)),
            "playlists" => Ok(Some(Self::Playlists)),
            "playlist" => required_argument("playlist", argument)
                .map(Self::Playlist)
                .map(Some),
            "help" | "h" => Ok(Some(Self::Help)),
            _ => Err(ParseError::Unknown(name)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Command, ParseError};

    #[test]
    fn parses_play_query_without_losing_spaces() {
        assert_eq!(
            Command::parse("!play  Miles Davis Kind of Blue ", "!").unwrap(),
            Some(Command::Play("Miles Davis Kind of Blue".to_owned()))
        );
    }

    #[test]
    fn accepts_reference_prefix_aliases() {
        assert_eq!(
            Command::parse("!p blue train", "!").unwrap(),
            Some(Command::Play("blue train".to_owned()))
        );
        assert_eq!(
            Command::parse("!n blue train", "!").unwrap(),
            Some(Command::Next("blue train".to_owned()))
        );
        assert_eq!(Command::parse("!q", "!").unwrap(), Some(Command::Queue));
        assert_eq!(Command::parse("!s", "!").unwrap(), Some(Command::Skip));
    }

    #[test]
    fn ignores_messages_without_the_prefix() {
        assert_eq!(Command::parse("hello", "!").unwrap(), None);
    }

    #[test]
    fn reports_missing_required_arguments() {
        assert_eq!(
            Command::parse("!play", "!"),
            Err(ParseError::MissingArgument("play"))
        );
    }

    #[test]
    fn parses_positive_search_result_selection() {
        assert_eq!(
            Command::parse("!pick 5", "!").unwrap(),
            Some(Command::Pick(5))
        );
        assert_eq!(
            Command::parse("!pick 0", "!"),
            Err(ParseError::InvalidArgument("pick"))
        );
    }

    #[test]
    fn disconnect_is_not_a_supported_command() {
        assert_eq!(Command::parse("/disconnect", "!").unwrap(), None);
        assert_eq!(
            Command::parse("!disconnect", "!"),
            Err(ParseError::Unknown("disconnect".to_owned()))
        );
    }
}
