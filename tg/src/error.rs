use std::error::Error as StdError;
use std::fmt;
use std::io;

/// Broad category of a [`Error`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorKind {
    Io,
    InvalidInput,
    Telegram,
}

/// Errors returned by Telegram client operations.
#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    InvalidInput(String),
    Telegram {
        message: String,
        source: Option<Box<dyn StdError + Send + Sync + 'static>>,
    },
}

impl Error {
    pub fn kind(&self) -> ErrorKind {
        match self {
            Self::Io(_) => ErrorKind::Io,
            Self::InvalidInput(_) => ErrorKind::InvalidInput,
            Self::Telegram { .. } => ErrorKind::Telegram,
        }
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::InvalidInput(message.into())
    }

    pub fn telegram(message: impl Into<String>) -> Self {
        Self::Telegram {
            message: message.into(),
            source: None,
        }
    }

    pub(crate) fn request<E>(source: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self::Telegram {
            message: source.to_string(),
            source: Some(Box::new(source)),
        }
    }

    pub(crate) fn request_with<E>(message: impl Into<String>, source: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self::Telegram {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::InvalidInput(message) | Self::Telegram { message, .. } => f.write_str(message),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::InvalidInput(_) => None,
            Self::Telegram { source, .. } => source
                .as_deref()
                .map(|source| source as &(dyn StdError + 'static)),
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub(crate) trait Context<T> {
    fn context(self, message: impl Into<String>) -> Result<T>;
    fn with_context(self, message: impl FnOnce() -> String) -> Result<T>;
}

impl<T, E> Context<T> for std::result::Result<T, E>
where
    E: StdError + Send + Sync + 'static,
{
    fn context(self, message: impl Into<String>) -> Result<T> {
        self.map_err(|error| Error::request_with(message, error))
    }

    fn with_context(self, message: impl FnOnce() -> String) -> Result<T> {
        self.map_err(|error| Error::request_with(message(), error))
    }
}

impl<T> Context<T> for Option<T> {
    fn context(self, message: impl Into<String>) -> Result<T> {
        self.ok_or_else(|| Error::invalid_input(message))
    }

    fn with_context(self, message: impl FnOnce() -> String) -> Result<T> {
        self.ok_or_else(|| Error::invalid_input(message()))
    }
}

pub(crate) trait Request<T> {
    fn request(self) -> Result<T>;
}

impl<T, E> Request<T> for std::result::Result<T, E>
where
    E: StdError + Send + Sync + 'static,
{
    fn request(self) -> Result<T> {
        self.map_err(Error::request)
    }
}
