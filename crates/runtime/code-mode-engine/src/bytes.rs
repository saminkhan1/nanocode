use std::borrow::Cow;

use djs_embed::{HostCall, Throw};
use nanocode_sys::base64::{Alphabet, DecodePadding, Engine};

use crate::cell::{ExecutionState, Reply};

const BASE64_ERROR: &str = "Base64Error";
const FORGIVING: Engine = Engine::new(Alphabet::Standard, true, DecodePadding::Indifferent, true);

use crate::setup::{
    BYTES_DECODE as DECODE, BYTES_DIGEST as DIGEST, BYTES_ENCODE as ENCODE,
    BYTES_FROM_BASE64 as FROM_BASE64, BYTES_RANDOM as RANDOM, BYTES_TO_BASE64 as TO_BASE64,
};

fn index(call: &HostCall<'_>, at: usize) -> Option<usize> {
    call.arg(at).as_number().map(|number| number as usize)
}

fn view<'a>(
    call: &'a HostCall<'_>,
    buffer: usize,
    offset: usize,
    length: usize,
) -> Result<&'a [u8], Throw> {
    let bytes = call
        .arg(buffer)
        .as_bytes()
        .ok_or_else(|| Throw::type_error("expected an ArrayBuffer"))?;
    let start = index(call, offset).unwrap_or(0);
    let end = index(call, length)
        .map_or(Some(bytes.len()), |length| start.checked_add(length))
        .filter(|end| *end <= bytes.len() && start <= *end)
        .ok_or_else(|| Throw::range_error("byte range is outside the ArrayBuffer"))?;
    Ok(&bytes[start..end])
}

fn source<'a>(
    call: &'a HostCall<'_>,
    value: usize,
    offset: usize,
    length: usize,
) -> Result<Cow<'a, [u8]>, Throw> {
    let argument = call.arg(value);
    if let Some(text) = argument.as_str() {
        return Ok(Cow::Owned(text.into_owned().into_bytes()));
    }
    if argument.as_bytes().is_none() {
        return Err(Throw::type_error("expected a string or an ArrayBuffer"));
    }
    view(call, value, offset, length).map(Cow::Borrowed)
}

fn text(bytes: Vec<u8>, fatal: bool) -> Result<Reply<'static>, Throw> {
    match String::from_utf8(bytes) {
        Ok(text) => Ok(Reply::Text(Cow::Owned(text))),
        Err(_) if fatal => Err(Throw::type_error("The encoded data was not valid utf-8")),
        Err(error) => Ok(Reply::Lossy(error.into_bytes())),
    }
}

pub(crate) fn host_call(
    state: &mut ExecutionState,
    call: &HostCall<'_>,
) -> Result<Reply<'static>, Throw> {
    match call.fn_id() {
        DECODE => text(
            view(call, 0, 1, 2)?.to_vec(),
            call.arg(3).as_bool().unwrap_or(false),
        ),
        ENCODE => Ok(Reply::Bytes(source(call, 0, 1, 2)?.into_owned())),
        TO_BASE64 => Ok(Reply::Text(Cow::Owned(
            nanocode_sys::base64::STANDARD.encode(view(call, 0, 1, 2)?),
        ))),
        FROM_BASE64 => {
            let mut clean = crate::cell::text(call, 0)?
                .bytes()
                .filter_map(|byte| match byte {
                    b'-' => Some(b'+'),
                    b'_' => Some(b'/'),
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/' => Some(byte),
                    _ => None,
                })
                .collect::<Vec<_>>();
            if clean.len() % 4 == 1 {
                clean.pop();
            }
            FORGIVING
                .decode(&clean)
                .map(Reply::Bytes)
                .map_err(|_| Throw::type_error(format!("invalid base64: {BASE64_ERROR}")))
        }
        DIGEST => {
            let bytes = view(call, 1, 2, 3)?;
            let digest = match crate::cell::text(call, 0)?.as_str() {
                "SHA-1" => nanocode_digest::Sha1::digest(bytes).to_vec(),
                "SHA-256" => nanocode_digest::Sha256::digest(bytes).to_vec(),
                "SHA-384" => nanocode_digest::Sha384::digest(bytes).to_vec(),
                "SHA-512" => nanocode_digest::Sha512::digest(bytes).to_vec(),
                other => return Err(Throw::type_error(format!("unsupported digest {other}"))),
            };
            Ok(Reply::Bytes(digest))
        }
        RANDOM => {
            let mut bytes = vec![0; index(call, 0).unwrap_or(0)];
            nanocode_platform::fill_random(&mut bytes)
                .map_err(|error| Throw::error(format!("no randomness: {error}")))?;
            Ok(Reply::Bytes(state.random_bytes(bytes)))
        }
        other => Err(Throw::error(format!("unknown host function {other}"))),
    }
}
