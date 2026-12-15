//! `EditionsEcho`, which `interop/proto/editions.proto` defines in an edition 2024 file, and the
//! `editions` scenario; see `interop/README.md`. Its messages are `buffa`'s, as `prost` does not
//! read editions.

use buffa::{EnumValue, MessageField};
use trevrpc::Status;
use trevrpc::client::Channel;
use trevrpc::server::RequestContext;

use crate::client;
use crate::proto::editions::{
    ClosedLevel, EditionsEcho, EditionsEchoClient, EditionsPoint, EditionsRequest,
    EditionsResponse, OpenLevel,
};

pub(crate) struct EditionsEchoService;

#[trevrpc::async_trait]
impl EditionsEcho for EditionsEchoService {
    async fn unary(
        &self,
        _context: RequestContext,
        request: EditionsRequest,
    ) -> Result<EditionsResponse, Status> {
        Ok(answer(&request))
    }
}

/// The response to `EditionsEcho.Unary`: what the request held, changed so that a field the
/// server failed to read, such as a delimited one kept as an unknown field, cannot come back
/// unchanged. Fields keep their presence: those that were absent stay absent.
fn answer(request: &EditionsRequest) -> EditionsResponse {
    EditionsResponse {
        text_present: request.text.is_some(),
        text: request.text.clone(),
        count: request.count.wrapping_add(1),
        point: request
            .point
            .as_option()
            .map(|point| EditionsPoint {
                x: point.y,
                y: point.x,
                ..EditionsPoint::default()
            })
            .into(),
        packed: request.expanded.clone(),
        expanded: request.packed.clone(),
        open_level: request.open_level,
        closed_level: request.closed_level,
        points: request
            .points
            .iter()
            .rev()
            .map(|point| EditionsPoint {
                x: point.x,
                y: point.y,
                ..EditionsPoint::default()
            })
            .collect(),
        ..EditionsResponse::default()
    }
}

fn point(x: i32, y: i32) -> EditionsPoint {
    EditionsPoint {
        x: Some(x),
        y: Some(y),
        ..EditionsPoint::default()
    }
}

/// The request of the `editions` scenario's first call, which sets every field, `text` to the
/// empty string.
fn full_request() -> EditionsRequest {
    EditionsRequest {
        text: Some(String::new()),
        count: 41,
        point: MessageField::some(point(-1, 2)),
        packed: vec![1, 2, 300],
        expanded: vec![4, 5, 70000],
        open_level: Some(EnumValue::Known(OpenLevel::OPEN_LEVEL_HIGH)),
        closed_level: Some(ClosedLevel::CLOSED_LEVEL_HIGH),
        points: vec![point(1, 2), point(3, 4)],
        ..EditionsRequest::default()
    }
}

/// What the server answers [`full_request`], every field of it, `text` present and empty.
fn full_response() -> EditionsResponse {
    EditionsResponse {
        text_present: true,
        text: Some(String::new()),
        count: 42,
        point: MessageField::some(point(2, -1)),
        packed: vec![4, 5, 70000],
        expanded: vec![1, 2, 300],
        open_level: Some(EnumValue::Known(OpenLevel::OPEN_LEVEL_HIGH)),
        closed_level: Some(ClosedLevel::CLOSED_LEVEL_HIGH),
        points: vec![point(3, 4), point(1, 2)],
        ..EditionsResponse::default()
    }
}

/// What the server answers an empty request: only `count` is set, and by the increment.
fn empty_response() -> EditionsResponse {
    EditionsResponse {
        count: 1,
        ..EditionsResponse::default()
    }
}

/// The `editions` scenario: a request that sets every field, then an empty one. The responses
/// must hold exactly what `interop/README.md` lists, field by field, and the fields of the
/// second that the server must leave absent are absent, not default: `text`, `point`,
/// `open_level` and `closed_level`.
pub(crate) async fn scenario(client: &EditionsEchoClient<Channel>) -> Result<(), String> {
    for (name, request, expected) in [
        ("full request", full_request(), full_response()),
        (
            "empty request",
            EditionsRequest::default(),
            empty_response(),
        ),
    ] {
        let response = client
            .unary(&request)
            .options(|_| client::options())
            .await
            .map_err(|error| format!("{name}: {}", client::rpc(error)))?;
        expect_response(&response, &expected).map_err(|error| format!("{name}: {error}"))?;
    }
    Ok(())
}

/// Compares `actual` with `expected` field by field, so that the error names the first field
/// that differs, presence included.
fn expect_response(actual: &EditionsResponse, expected: &EditionsResponse) -> Result<(), String> {
    macro_rules! fields {
        ($($field:ident),+) => {
            $(
                if actual.$field != expected.$field {
                    return Err(format!(
                        "{}: expected {:?}, got {:?}",
                        stringify!($field),
                        expected.$field,
                        actual.$field
                    ));
                }
            )+
        };
    }
    // `==` on message fields does not tell a set one that is empty from an absent one.
    if actual.point.is_set() != expected.point.is_set() {
        return Err(format!(
            "point: expected {:?}, got {:?}",
            expected.point.as_option(),
            actual.point.as_option()
        ));
    }
    fields!(
        text_present,
        text,
        count,
        point,
        packed,
        expanded,
        open_level,
        closed_level,
        points
    );
    // Fields of the file the client did not read, which a server must not add.
    if actual != expected {
        return Err(format!("expected {expected:?}, got {actual:?}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_answer_to_the_full_request_is_the_full_response() {
        expect_response(&answer(&full_request()), &full_response()).unwrap();
    }

    #[test]
    fn the_answer_to_an_empty_request_sets_only_the_count() {
        let response = answer(&EditionsRequest::default());

        expect_response(&response, &empty_response()).unwrap();
        assert!(response.text.is_none());
        assert!(response.point.is_unset());
        assert!(response.open_level.is_none());
        assert!(response.closed_level.is_none());
    }

    /// The scenario checks presence: a field the server left absent differs from one it set to
    /// its default, and a message field set empty from an absent one.
    #[test]
    fn the_check_tells_absent_fields_from_default_ones() {
        let absent = empty_response();
        let present = |change: fn(&mut EditionsResponse)| {
            let mut response = empty_response();
            change(&mut response);
            response
        };

        for (field, response) in [
            ("text", present(|r| r.text = Some(String::new()))),
            (
                "point",
                present(|r| r.point = MessageField::some(EditionsPoint::default())),
            ),
            (
                "open_level",
                present(|r| {
                    r.open_level = Some(EnumValue::Known(OpenLevel::OPEN_LEVEL_UNSPECIFIED));
                }),
            ),
            (
                "closed_level",
                present(|r| r.closed_level = Some(ClosedLevel::CLOSED_LEVEL_LOW)),
            ),
        ] {
            let error = expect_response(&response, &absent).unwrap_err();
            assert!(error.starts_with(&format!("{field}: ")), "{field}: {error}");
        }
        assert!(expect_response(&absent, &absent).is_ok());
    }

    #[test]
    fn the_check_names_the_first_field_that_differs() {
        let mut response = full_response();
        response.points.reverse();

        let error = expect_response(&response, &full_response()).unwrap_err();

        assert!(error.starts_with("points: "), "{error}");
    }
}
