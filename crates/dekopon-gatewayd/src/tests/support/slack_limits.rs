use serde_json::{Value, json};

pub(crate) fn slack_size_error(method: &str, body: &Value) -> Option<&'static str> {
    if !matches!(method, "chat.update" | "chat.postMessage") {
        return None;
    }
    // Four refused edits at 4,003–4,017 suggest this count after expansion, with the error code inferred.
    if method == "chat.update"
        && length_as_slack_counts(body["text"].as_str().unwrap_or_default()) > 4_000
    {
        return Some("msg_too_long");
    }
    let blocks = body["blocks"].as_array()?;
    if blocks
        .iter()
        .filter(|block| block["type"] == "section")
        .filter_map(|block| block["text"]["text"].as_str())
        .any(|text| text.chars().count() > 3_000)
    {
        return Some("invalid_blocks");
    }
    let markdown = blocks
        .iter()
        .filter(|block| block["type"] == "markdown")
        .filter_map(|block| block["text"].as_str());
    // Slack documents the combined limit but not the code at https://docs.slack.dev/reference/block-kit/blocks/markdown-block/
    if markdown
        .clone()
        .map(|text| text.chars().count())
        .sum::<usize>()
        > 12_000
    {
        return Some("msg_blocks_too_long");
    }
    let tables = blocks
        .iter()
        .filter(|block| block["type"] == "table")
        .map(block_table)
        .chain(markdown.flat_map(markdown_tables));
    let mut chars = 0;
    // We infer the error code and extend Slack's table limits to Markdown (https://docs.slack.dev/reference/block-kit/blocks/table-block/).
    for table in tables {
        chars += table.chars;
        if table.rows > 100 || table.columns > 20 || chars > 10_000 {
            return Some("invalid_blocks");
        }
    }
    None
}

fn length_as_slack_counts(text: &str) -> usize {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('✅', ":white_check_mark:")
        .replace(
            '🤭',
            ":smiling_face_with_smiling_eyes_and_hand_covering_mouth:",
        )
        .chars()
        .count()
}

struct TableSize {
    rows: usize,
    columns: usize,
    chars: usize,
}

fn block_table(block: &Value) -> TableSize {
    fn cell_chars(cell: &Value) -> usize {
        cell["text"].as_str().unwrap_or_default().chars().count()
            + cell["elements"]
                .as_array()
                .into_iter()
                .flatten()
                .map(cell_chars)
                .sum::<usize>()
    }

    let rows = block["rows"].as_array().expect("table rows");
    let cells = rows.iter().map(|row| row.as_array().expect("table cells"));
    TableSize {
        rows: rows.len(),
        columns: cells.clone().map(Vec::len).max().unwrap_or_default(),
        chars: cells.flatten().map(cell_chars).sum(),
    }
}

fn markdown_tables(text: &str) -> Vec<TableSize> {
    let mut tables = Vec::new();
    // A quoted pipe occupies one character inside a cell.
    let text = text.replace(r"\|", "│");
    let mut lines = text.lines().map(str::trim).peekable();
    while let Some(line) = lines.next() {
        if let Some(mark) = line.chars().next().filter(|c| matches!(c, '`' | '~')) {
            let width = line.len() - line.trim_start_matches(mark).len();
            if width >= 3 {
                for inside in lines.by_ref() {
                    if inside.len() >= width && inside.trim_matches(mark).is_empty() {
                        break;
                    }
                }
                continue;
            }
        }
        if !line.contains('|') {
            continue;
        }
        let header = markdown_cells(line);
        if lines
            .next_if(|line| is_divider(line, header.len()))
            .is_none()
        {
            continue;
        }
        let mut table = TableSize {
            rows: 0,
            columns: 0,
            chars: 0,
        };
        let mut row = header;
        loop {
            table.rows += 1;
            table.columns = table.columns.max(row.len());
            table.chars += row.iter().map(|cell| cell.chars().count()).sum::<usize>();
            let Some(next) = lines.next_if(|row| row.contains('|')) else {
                break;
            };
            row = markdown_cells(next);
        }
        tables.push(table);
    }
    tables
}

fn is_divider(line: &str, columns: usize) -> bool {
    let cells = markdown_cells(line);
    cells.len() == columns
        && cells.iter().all(|cell| {
            let dashes = cell.trim_matches(':');
            !dashes.is_empty() && dashes.trim_matches('-').is_empty()
        })
}

fn markdown_cells(line: &str) -> Vec<&str> {
    let line = line.strip_prefix('|').unwrap_or(line);
    line.strip_suffix('|')
        .unwrap_or(line)
        .split('|')
        .map(str::trim)
        .collect()
}

#[test]
fn posts_and_edits_limit_each_section_to_3000_characters() {
    let handler = super::slack_handler(Vec::new());
    for path in ["/api/chat.postMessage", "/api/chat.update"] {
        for kind in ["plain_text", "mrkdwn"] {
            let section =
                |text: &str| json!({"type": "section", "text": {"type": kind, "text": text}});
            for (length, error) in [(3_000, None), (3_001, Some("invalid_blocks"))] {
                let blocks = [section("first"), section(&"🔎".repeat(length))];
                for sections in [&blocks[..], &blocks[1..]] {
                    let body = json!({"text": "short", "blocks": sections});
                    let reply = handler(path, &body.to_string());
                    let case = format!("{path} {kind} {length} in {} sections", sections.len());
                    assert_eq!(reply["ok"], error.is_none(), "{case}");
                    assert_eq!(reply["error"], json!(error), "{case}");
                }
            }
        }
    }
}

#[test]
fn the_markdown_limit_counts_all_markdown_blocks_but_not_post_text() {
    let handler = super::slack_handler(Vec::new());
    for (extra, error) in [(0, None), (1, Some("msg_blocks_too_long"))] {
        let body = json!({"text": "x".repeat(12_001), "blocks": [
            {"type": "markdown", "text": "é".repeat(6_000)},
            {"type": "markdown", "text": "x".repeat(6_000 + extra)},
            {"type": "context", "elements": [{"type": "plain_text", "text": "footer"}]}
        ]});
        let reply = handler("/api/chat.postMessage", &body.to_string());
        assert_eq!(reply["ok"], error.is_none());
        assert_eq!(reply["error"], json!(error));
    }
}

#[test]
fn table_cells_add_up_across_blocks_and_outside_code_fences() {
    let handler = super::slack_handler(Vec::new());
    for (extra, error) in [(0, None), (1, Some("invalid_blocks"))] {
        let body = json!({"blocks": [
            {"type": "table", "rows": [
                [{"type": "raw_text", "text": "A"}],
                [{"type": "rich_text", "elements": [{"type": "rich_text_section", "elements": [
                    {"type": "text", "text": "é".repeat(4_999)}
                ]}]}]
            ]},
            {"type": "markdown", "text": format!(
                "```md\n|ignored|\n|---|\n```\n\n| B |\n| :---: |\n| x\\|{} |", "x".repeat(4_997 + extra)
            )}
        ]});
        let reply = handler("/api/chat.update", &body.to_string());
        assert_eq!(reply["ok"], error.is_none());
        assert_eq!(reply["error"], json!(error));
    }
}
