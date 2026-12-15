//! The WebSocket frame and subprotocol rules shared by every transport (native and browser), so that a close code
//! or a missing subprotocol reaches the caller as the same typed error whichever transport carried it.

use crate::ClientError;

pub(crate) const SUBPROTOCOL: &str = "tickbrew.v1";

/// The subprotocols to offer: `tickbrew.v1` and `bearer.<token>` (browsers cannot set headers on a WebSocket).
#[cfg_attr(not(any(test, target_arch = "wasm32")), allow(dead_code))]
pub(crate) fn subprotocols(token: &str) -> [String; 2] {
    [SUBPROTOCOL.to_owned(), format!("bearer.{token}")]
}

/// The `Sec-WebSocket-Protocol` request header value for the same offer.
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
pub(crate) fn subprotocol_header(token: &str) -> String {
    format!("{SUBPROTOCOL}, bearer.{token}")
}

/// The server must have selected `tickbrew.v1`.
pub(crate) fn check_selected(selected: Option<&str>) -> Result<(), ClientError> {
    if selected == Some(SUBPROTOCOL) {
        Ok(())
    } else {
        Err(ClientError::SubprotocolNotSelected)
    }
}

/// One WebSocket event, in a transport-independent shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Frame {
    Text(String),
    /// A close with a status code.
    Close {
        code: u16,
        reason: String,
    },
    /// A close frame with no status.
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    CloseWithoutStatus,
    /// A frame the client ignores (binary, ping, pong).
    Skip,
    /// The stream ended without a close frame.
    Ended,
}

/// Turns [`Frame`]s into `MessageStream::next_text` results: the typed close, and the fuse (after a close every
/// later call is `Ok(None)`).
#[derive(Debug, Default)]
pub(crate) struct Decoder {
    done: bool,
}

impl Decoder {
    pub(crate) fn is_done(&self) -> bool {
        self.done
    }

    /// `None`: nothing to return yet, read the next frame.
    pub(crate) fn accept(&mut self, frame: Frame) -> Option<Result<Option<String>, ClientError>> {
        if self.done {
            return Some(Ok(None));
        }
        match frame {
            Frame::Text(text) => Some(Ok(Some(text))),
            Frame::Skip => None,
            Frame::CloseWithoutStatus => {
                self.done = true;
                Some(Ok(None))
            }
            Frame::Close { code, reason } => {
                self.done = true;
                Some(match ClientError::from_close(code, &reason) {
                    None => Ok(None),
                    Some(error) => Err(error),
                })
            }
            Frame::Ended => Some(Err(ClientError::Transport(
                "the stream ended without a close frame".into(),
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Frame {
        Frame::Text(s.to_owned())
    }

    #[test]
    fn text_frames_pass_through_and_others_are_skipped() {
        let mut d = Decoder::default();
        assert_eq!(d.accept(text("a")), Some(Ok(Some("a".to_owned()))));
        assert_eq!(d.accept(Frame::Skip), None);
    }

    #[test]
    fn a_normal_close_ends_the_stream_and_fuses_it() {
        for code in [1000, 1001, 1005] {
            let mut d = Decoder::default();
            assert_eq!(
                d.accept(Frame::Close {
                    code,
                    reason: String::new()
                }),
                Some(Ok(None))
            );
            assert_eq!(d.accept(text("late")), Some(Ok(None)));
        }
        let mut d = Decoder::default();
        assert_eq!(d.accept(Frame::CloseWithoutStatus), Some(Ok(None)));
        assert_eq!(d.accept(Frame::Ended), Some(Ok(None)));
    }

    #[test]
    fn abnormal_closes_are_typed_once_and_then_fused() {
        let close = |code| Frame::Close {
            code,
            reason: "r".to_owned(),
        };
        let cases = [
            (4403, ClientError::GrantRevoked),
            (4410, ClientError::Renamed { path: None }),
            (1013, ClientError::Lagged),
            (
                1011,
                ClientError::Closed {
                    code: 1011,
                    reason: "r".to_owned(),
                },
            ),
        ];
        for (code, expected) in cases {
            let mut d = Decoder::default();
            assert_eq!(d.accept(close(code)), Some(Err(expected)));
            assert_eq!(d.accept(text("late")), Some(Ok(None)));
        }
    }

    #[test]
    fn a_stream_that_ends_without_a_close_is_a_transport_error() {
        let mut d = Decoder::default();
        assert!(matches!(
            d.accept(Frame::Ended),
            Some(Err(ClientError::Transport(_)))
        ));
    }

    #[test]
    fn only_tickbrew_v1_counts_as_selected() {
        assert_eq!(check_selected(Some("tickbrew.v1")), Ok(()));
        assert_eq!(
            check_selected(Some("bearer.x")),
            Err(ClientError::SubprotocolNotSelected)
        );
        assert_eq!(
            check_selected(None),
            Err(ClientError::SubprotocolNotSelected)
        );
        assert_eq!(
            check_selected(Some("")),
            Err(ClientError::SubprotocolNotSelected)
        );
    }

    #[test]
    fn the_subprotocol_offer_carries_the_token() {
        assert_eq!(
            subprotocols("abc"),
            ["tickbrew.v1".to_owned(), "bearer.abc".to_owned()]
        );
        assert_eq!(subprotocol_header("abc"), "tickbrew.v1, bearer.abc");
    }
}
