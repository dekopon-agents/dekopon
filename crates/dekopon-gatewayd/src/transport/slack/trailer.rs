use serde_json::Value;

use super::{FOOTER_MARKER, is_uuid_v4};

const MAX_BLOCKS: usize = 3;
const MAX_FIELDS: usize = 4;
pub(super) const MAX_BYTES: usize = 1024;

const VERSION: &str = "v2:";

pub(super) fn single_id(uuid: &str) -> String {
    format!("{FOOTER_MARKER}{VERSION}{uuid}:1/1")
}

pub(super) fn group_size(last: &Value) -> Option<usize> {
    let (_, position, count) = marker(last)?;
    (position == count).then_some(count)
}

pub(super) fn flattened_tail(blocks: &[Value]) -> Option<String> {
    let count = group_size(blocks.last()?)?;
    let start = blocks.len().checked_sub(count)?;
    let (group_id, _, _) = marker(blocks.last()?)?;
    let mut text = String::new();
    for (index, block) in blocks[start..].iter().enumerate() {
        if marker(block) != Some((group_id, index + 1, count)) {
            return None;
        }
        for element in elements(block)? {
            let part = element["text"].as_str()?;
            if element["type"] != "plain_text"
                || part.is_empty()
                || part.trim() != part
                || part.contains(['\r', '\n'])
            {
                return None;
            }
            let has_prefix = !text.is_empty();
            if text.len() + usize::from(has_prefix) + part.len() > MAX_BYTES {
                return None;
            }
            if has_prefix {
                text.push(' ');
            }
            text.push_str(part);
        }
    }
    Some(text)
}

fn marker(block: &Value) -> Option<(&str, usize, usize)> {
    let id = block
        .get("block_id")?
        .as_str()?
        .strip_prefix(FOOTER_MARKER)?;
    let (uuid, order) = id.strip_prefix(VERSION)?.split_once(':')?;
    if !is_uuid_v4(uuid) || uuid.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return None;
    }
    let (position, count) = order.split_once('/')?;
    let position = ordinal(position)?;
    let count = ordinal(count)?;
    (position <= count).then_some((uuid, position, count))
}

fn ordinal(text: &str) -> Option<usize> {
    let [byte] = text.as_bytes() else { return None };
    let number = usize::from(byte.checked_sub(b'0')?);
    (1..=MAX_BLOCKS).contains(&number).then_some(number)
}

fn elements(block: &Value) -> Option<&[Value]> {
    let fields = block.as_object()?;
    let (key, max) = match block.get("type")?.as_str()? {
        "context" => ("elements", 1),
        "section" => ("fields", MAX_FIELDS),
        _ => return None,
    };
    if fields
        .keys()
        .any(|field| !["type", "block_id", key].contains(&field.as_str()))
    {
        return None;
    }
    let elements = fields.get(key)?.as_array()?;
    (1..=max)
        .contains(&elements.len())
        .then_some(elements.as_slice())
}
